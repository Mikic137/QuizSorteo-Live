"""StreamVoz Beta — Blueprint ligero Multi-Stream TTS en la nube (1 sola página /voz)."""
import asyncio
import hashlib
import hmac
import json
import os
import queue
import re
import secrets
import sqlite3
import threading
import time
import unicodedata
import urllib.request
from pathlib import Path

import edge_tts
import websockets
from flask import Blueprint, Response, jsonify, redirect, render_template, request, send_file, session

try:
    from TikTokLive import TikTokLiveClient
    from TikTokLive.events import CommentEvent, ConnectEvent, FollowEvent, GiftEvent, ShareEvent, SocialEvent
    try:
        from TikTokLive.events import EmoteChatEvent
    except Exception:
        EmoteChatEvent = None
    TIKTOK_OK = True
except Exception:
    TIKTOK_OK = False

bp = Blueprint("voz_beta", __name__)

_VOZ_DB_PATH = Path(os.environ.get("QUIZ_DB_PATH", str(Path(__file__).parent / "quiz_sorteo.db")))
_auth_lock = threading.Lock()
_auth_fails = {}  # ip -> {"fails": int, "until": float}
MAX_SESSIONS = max(1, int(os.environ.get("STREAMVOZ_MAX_SESSIONS", "15")))


def _auth_conn():
    c = sqlite3.connect(str(_VOZ_DB_PATH), timeout=15, check_same_thread=False)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL;")
    c.execute("PRAGMA synchronous=NORMAL;")
    return c


def _hash_pass(password):
    salt = secrets.token_hex(16)
    dk = hashlib.pbkdf2_hmac("sha256", str(password).encode("utf-8"), salt.encode("utf-8"), 100000).hex()
    return f"{salt}:{dk}"


def _verify_pass(password, stored):
    try:
        salt, dk_hex = str(stored).split(":", 1)
        calc = hashlib.pbkdf2_hmac("sha256", str(password).encode("utf-8"), salt.encode("utf-8"), 100000).hex()
        return hmac.compare_digest(calc, dk_hex)
    except Exception:
        return False


def _init_auth_db():
    with _auth_conn() as c:
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS voz_users (
                username TEXT PRIMARY KEY,
                pass_hash TEXT NOT NULL,
                activo INTEGER NOT NULL DEFAULT 1,
                allow_ia INTEGER NOT NULL DEFAULT 1,
                allow_dbl_beta INTEGER NOT NULL DEFAULT 0,
                plan TEXT NOT NULL DEFAULT 'free',
                expires_at REAL NOT NULL DEFAULT 0,
                notas TEXT NOT NULL DEFAULT '',
                music_used INTEGER NOT NULL DEFAULT 0,
                app_version TEXT NOT NULL DEFAULT '',
                recovery_hash TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL
            )
            """
        )
        cols = {r[1] for r in c.execute("PRAGMA table_info(voz_users)").fetchall()}
        if "plan" not in cols:
            c.execute("ALTER TABLE voz_users ADD COLUMN plan TEXT NOT NULL DEFAULT 'free'")
        if "expires_at" not in cols:
            c.execute("ALTER TABLE voz_users ADD COLUMN expires_at REAL NOT NULL DEFAULT 0")
        if "notas" not in cols:
            c.execute("ALTER TABLE voz_users ADD COLUMN notas TEXT NOT NULL DEFAULT ''")
        if "music_used" not in cols:
            c.execute("ALTER TABLE voz_users ADD COLUMN music_used INTEGER NOT NULL DEFAULT 0")
        if "app_version" not in cols:
            c.execute("ALTER TABLE voz_users ADD COLUMN app_version TEXT NOT NULL DEFAULT ''")
        if "recovery_hash" not in cols:
            c.execute("ALTER TABLE voz_users ADD COLUMN recovery_hash TEXT NOT NULL DEFAULT ''")
        if "allow_dbl_beta" not in cols:
            c.execute("ALTER TABLE voz_users ADD COLUMN allow_dbl_beta INTEGER NOT NULL DEFAULT 0")
            c.execute("UPDATE voz_users SET allow_dbl_beta = 1 WHERE lower(username) IN ('dygetto', 'tioguzz', 'tioguz')")
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS voz_tokens (
                token TEXT PRIMARY KEY,
                username TEXT NOT NULL,
                created_at REAL NOT NULL
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS voz_errors (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT NOT NULL DEFAULT '',
                app_version TEXT NOT NULL DEFAULT '',
                source TEXT NOT NULL DEFAULT '',
                error_msg TEXT NOT NULL DEFAULT '',
                details TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL
            )
            """
        )
        seed_raw = os.environ.get("STREAMVOZ_SEED_USERS", "").strip()
        if seed_raw:
            for pair in seed_raw.split(","):
                if ":" not in pair:
                    continue
                u, p = pair.split(":", 1)
                u = u.strip().lower()
                if u and p:
                    row = c.execute("SELECT 1 FROM voz_users WHERE username = ?", (u,)).fetchone()
                    if not row:
                        c.execute(
                            "INSERT INTO voz_users (username, pass_hash, activo, allow_ia, created_at) VALUES (?, ?, 1, 1, ?)",
                            (u, _hash_pass(p), time.time()),
                        )


_init_auth_db()


def _extraer_token(d=None):
    auth = request.headers.get("Authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    if isinstance(d, dict) and d.get("token"):
        return str(d.get("token")).strip()
    if request.args.get("token"):
        return str(request.args.get("token")).strip()
    return ""


def _plan_efectivo(plan_raw, expires_at):
    p = str(plan_raw or "free").lower().strip()
    try:
        exp = float(expires_at or 0)
    except (TypeError, ValueError):
        exp = 0.0
    ahora = time.time()
    if p == "plus" and (exp <= 0 or exp > ahora):
        days_left = -1 if exp <= 0 else max(1, int((exp - ahora + 86399) // 86400))
        return "plus", exp, days_left
    return "free", exp, 0


FREE_MUSIC_LIMIT = 10


def _tiene_cuota_musica(username, es_plus):
    if es_plus:
        return True, 0, -1
    u = str(username or "").strip().lower()
    if not u:
        return False, FREE_MUSIC_LIMIT, FREE_MUSIC_LIMIT
    with _auth_conn() as c:
        row = c.execute("SELECT music_used FROM voz_users WHERE username = ?", (u,)).fetchone()
        used = int(row["music_used"]) if row else FREE_MUSIC_LIMIT
        return used < FREE_MUSIC_LIMIT, used, FREE_MUSIC_LIMIT


def _consumir_cuota_musica(username, es_plus):
    if es_plus:
        return True, 0, -1
    u = str(username or "").strip().lower()
    if not u:
        return False, FREE_MUSIC_LIMIT, FREE_MUSIC_LIMIT
    with _auth_conn() as c:
        cur = c.execute(
            "UPDATE voz_users SET music_used = music_used + 1 WHERE username = ? AND music_used < ?",
            (u, FREE_MUSIC_LIMIT),
        )
        row = c.execute("SELECT music_used FROM voz_users WHERE username = ?", (u,)).fetchone()
        used = int(row["music_used"]) if row else FREE_MUSIC_LIMIT
        return cur.rowcount > 0, used, FREE_MUSIC_LIMIT


_music_lock = threading.Lock()
_music_files = {}  # mid -> (path, mime, ts)


def _cache_music_ytdlp(ydl_opts_base, url_or_id, title_fallback):
    try:
        import tempfile
        import yt_dlp
        mid = uuid.uuid4().hex[:14]
        out_dir = Path(tempfile.gettempdir()) / "sv_music"
        out_dir.mkdir(parents=True, exist_ok=True)
        out_tmpl = str(out_dir / f"{mid}.%(ext)s")
        dl_opts = dict(ydl_opts_base)
        dl_opts["outtmpl"] = out_tmpl
        with yt_dlp.YoutubeDL(dl_opts) as ydl_dl:
            ydl_dl.download([url_or_id])
        matches = list(out_dir.glob(f"{mid}.*"))
        if matches and matches[0].stat().st_size > 8192:
            fpath = matches[0]
            ext = fpath.suffix.lower()
            mime = (
                "audio/mp4" if ext == ".m4a"
                else ("audio/webm" if ext == ".webm"
                else ("audio/ogg" if ext in (".ogg", ".opus")
                else "audio/mpeg"))
            )
            ahora = time.time()
            with _music_lock:
                _music_files[mid] = (str(fpath), mime, ahora)
                for k in [k for k, (_, _, ts) in _music_files.items() if ahora - ts > 900]:
                    old_p, _, _ = _music_files.pop(k)
                    try:
                        Path(old_p).unlink(missing_ok=True)
                    except OSError:
                        pass
                while len(_music_files) > 10:
                    oldest_k = min(_music_files.items(), key=lambda x: x[1][2])[0]
                    old_p, _, _ = _music_files.pop(oldest_k)
                    try:
                        Path(old_p).unlink(missing_ok=True)
                    except OSError:
                        pass
            return f"/api/voz/music_stream/{mid}"
    except Exception:
        pass
    return ""


def _buscar_audio_stream(query):
    q = str(query or "").strip()[:100]
    if not q:
        return "", ""
    proxy_url = os.environ.get("YTDLP_PROXY", "").strip()

    def _try_soundcloud():
        try:
            import yt_dlp
            sc_opts = {
                "format": "bestaudio[ext=mp3]/bestaudio[ext=m4a]/bestaudio/best",
                "quiet": True,
                "no_warnings": True,
                "noplaylist": True,
                "ignoreerrors": True,
                "default_search": "scsearch3",
                "socket_timeout": 8,
            }
            with yt_dlp.YoutubeDL(sc_opts) as ydl:
                info = ydl.extract_info(f"scsearch3:{q}", download=False)
                entries = (info.get("entries") if isinstance(info, dict) else None) or []
                for item in entries:
                    if not isinstance(item, dict) or not item.get("url"):
                        continue
                    dur = item.get("duration") or 0
                    if dur and (dur < 30 or dur > 600):
                        continue
                    tit = str(item.get("title") or q)[:80]
                    page_u = str(item.get("webpage_url") or item.get("url"))
                    cached_u = _cache_music_ytdlp(sc_opts, page_u, tit)
                    if cached_u:
                        return cached_u, tit
                    raw_u = str(item.get("url") or "")
                    if raw_u and ".m3u8" not in raw_u and "playlist" not in raw_u:
                        return raw_u, tit
        except Exception:
            pass
        return "", ""

    def _try_youtube():
        try:
            import yt_dlp
            ydl_opts = {
                "format": "bestaudio[ext=m4a]/bestaudio/best",
                "quiet": True,
                "no_warnings": True,
                "noplaylist": True,
                "ignoreerrors": True,
                "default_search": "ytsearch3",
                "socket_timeout": 8,
                "extractor_args": {"youtube": {"hl": ["es"], "gl": ["MX"], "player_client": ["android_vr", "tv", "web"]}},
            }
            if proxy_url:
                ydl_opts["proxy"] = proxy_url
            with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                info = ydl.extract_info(f"ytsearch3:{q}", download=False)
                entries = (info.get("entries") if isinstance(info, dict) else None) or []
                if not entries and isinstance(info, dict) and info.get("url"):
                    entries = [info]
                for item in entries:
                    if not isinstance(item, dict) or not item.get("url"):
                        continue
                    dur = item.get("duration") or 0
                    if item.get("is_live") or (dur and (dur < 35 or dur > 600)):
                        continue
                    tit = str(item.get("title") or q)[:80]
                    page_u = str(item.get("webpage_url") or item.get("url"))
                    cached_u = _cache_music_ytdlp(ydl_opts, page_u, tit)
                    if cached_u:
                        return cached_u, tit
        except Exception:
            pass
        return "", ""

    if proxy_url:
        u_yt, t_yt = _try_youtube()
        if u_yt:
            return u_yt, t_yt
        u_sc, t_sc = _try_soundcloud()
        if u_sc:
            return u_sc, t_sc
    else:
        u_sc, t_sc = _try_soundcloud()
        if u_sc:
            return u_sc, t_sc
        u_yt, t_yt = _try_youtube()
        if u_yt:
            return u_yt, t_yt
    try:
        import urllib.parse
        import urllib.request
        api_u = "https://discoveryprovider.audius.co/v1/tracks/search?query=" + urllib.parse.quote(q)
        req = urllib.request.Request(api_u, headers={"User-Agent": "StreamVoz/2.5"})
        with urllib.request.urlopen(req, timeout=6) as resp:
            data = json.loads(resp.read().decode("utf-8", "replace"))
            tracks = data.get("data") or []
            if tracks:
                tid = tracks[0].get("id")
                title = str(tracks[0].get("title") or q)[:80]
                if tid:
                    return f"https://discoveryprovider.audius.co/v1/tracks/{tid}/stream", title
    except Exception:
        pass
    return "", ""


def _autenticar_voz(d=None):
    if session.get("es_admin"):
        return {"username": "__admin__", "allow_ia": False, "allow_dbl_beta": True, "plan": "plus", "expires_at": 0.0, "days_left": -1, "music_used": 0, "music_limit": -1}
    tok = _extraer_token(d)
    if not tok:
        return None
    with _auth_conn() as c:
        row = c.execute(
            """
            SELECT u.username, u.activo, u.allow_ia, u.allow_dbl_beta, u.plan, u.expires_at, u.music_used
            FROM voz_tokens t
            JOIN voz_users u ON u.username = t.username
            WHERE t.token = ?
            """,
            (tok,),
        ).fetchone()
    if not row or not row["activo"]:
        return None
    plan_eff, exp, days_left = _plan_efectivo(row["plan"], row["expires_at"])
    m_used = int(row["music_used"] or 0) if "music_used" in row.keys() else 0
    u_low = str(row["username"]).strip().lower()
    dbl_b = bool(row["allow_dbl_beta"]) if "allow_dbl_beta" in row.keys() else False
    if u_low == "dygetto":
        dbl_b = True
    return {
        "username": row["username"],
        "allow_ia": (u_low == "tioguz"),
        "allow_dbl_beta": dbl_b,
        "plan": plan_eff,
        "expires_at": exp,
        "days_left": days_left,
        "music_used": m_used,
        "music_limit": -1 if plan_eff == "plus" else FREE_MUSIC_LIMIT,
    }

_EMOJI_RE = re.compile(
    "["
    "\U0001F000-\U0010FFFF"
    "\U00002300-\U000027BF"
    "\U00002B00-\U00002BFF"
    "\U0000E000-\U0000F8FF"
    "\U0000FE00-\U0000FE0F"
    "\U0000200B-\U0000200F"
    "]+",
    flags=re.UNICODE,
)
_KICK_EMOTE_RE = re.compile(r"\[(?:emote|emoji):[^\]]+\]", re.IGNORECASE)
_SHORTCODE_RE = re.compile(r":[a-zA-Z0-9_\-]{2,32}:")
_URL_RE = re.compile(r"https?://\S+|www\.\S+", re.IGNORECASE)
_MENTION_RE = re.compile(r"@\S+")
_ALLOWED_TXT_RE = re.compile(r"[^0-9A-Za-zÁÉÍÓÚÜÑáéíóúüñ¿?¡!.,;:'\"()\-+/% ]+")

_GROSERIAS = (
    "kulo", "culo", "cul0", "pito", "pene", "verga", "berg", "puto", "puta",
    "mierda", "panocha", "cuca", "pija", "chota", "cono", "cabron", "pendejo",
    "maricon", "marica", "joto", "zorra", "mamalo", "chupalo", "porno", "sexo",
    "nazi", "hitler", "teta", "tetas", "ano", "vagina", "follar", "pinche", "ojete",
)
_LEET = str.maketrans({"0": "o", "1": "i", "3": "e", "4": "a", "5": "s", "7": "t", "@": "a", "$": "s"})

FISH_VOICES = {
    "fish:goku": {
        "label": "🥋 Goku (Voz IA - Fish Audio)",
        "model_id": os.environ.get("FISH_GOKU_MODEL_ID", "9f850ee9ada24b20a6866825eaefd3f8").strip(),
        "fallback": "es-MX-JorgeNeural",
        "pitch": "+2Hz",
        "rate": "0%",
    },
    "fish:bulma": {
        "label": "🌸 Bulma (Voz IA - Fish Audio)",
        "model_id": os.environ.get("FISH_BULMA_MODEL_ID", "392155b6ab2a47c483b0f463f0b8e0d9").strip(),
        "fallback": "es-MX-DaliaNeural",
        "pitch": "+14Hz",
        "rate": "+8%",
    },
}

def _tt_img_url(img):
    urls = getattr(img, "url_list", None) or []
    return str(urls[0]) if urls and str(urls[0]).startswith("https://") else None


def _tt_emotes(ev):
    r = []
    for ei in getattr(ev, "emotes", None) or []:
        u = _tt_img_url(getattr(getattr(ei, "emote", None), "image", None))
        if u and u not in r:
            r.append(u)
    return r[:4]


def _tt_stickers(ev):
    r = []
    for em in getattr(ev, "emote_list", None) or []:
        u = _tt_img_url(getattr(em, "image", None))
        if u and u not in r:
            r.append(u)
    return r[:4]


_CMD_IA_RE = re.compile(r"^!(b|bulma|g|goku)\s+(.+)$", re.IGNORECASE)


def _extraer_comando_ia(texto):
    m = _CMD_IA_RE.match(str(texto or "").strip())
    if not m:
        return None, str(texto or "")
    cmd = m.group(1).lower()
    msg = m.group(2).strip()
    if cmd in ("b", "bulma"):
        return "fish:bulma", msg
    return "fish:goku", msg


def _expresar_para_ia(texto, voz="fish:goku"):
    t = " ".join(str(texto or "").split()).strip()
    if not t:
        return t
    # Risas tipo jajaja / hahaha -> pausas graciosas
    t = re.sub(r"\b(ja){2,}j?\b", "¡Ja, ja, ja!", t, flags=re.IGNORECASE)
    t = re.sub(r"\b(je){2,}j?\b", "¡Je, je, je!", t, flags=re.IGNORECASE)
    t = re.sub(r"\b(ha){2,}h?\b", "¡Ha, ha, ha!", t, flags=re.IGNORECASE)
    # Alargamientos expresivos (HAAAA, NOOOO, SIIII) -> ¡Haaaa...!
    def _estirar(m):
        w = m.group(0)
        base = re.sub(r"([aeiouáéíóúAEIOUÁÉÍÓÚ])\1{2,}", lambda x: x.group(1) * 3, w)
        return f"¡{base}...!"
    t = re.sub(r"\b[a-zA-ZáéíóúÁÉÍÓÚñÑ]*([aeiouáéíóúAEIOUÁÉÍÓÚ])\1{2,}[a-zA-ZáéíóúÁÉÍÓÚñÑ]*\b", _estirar, t)
    # Comas naturales antes de conectores si no hay pausa previa
    t = re.sub(r"(?<![,;:.!?])\s+\b(pero|porque|aunque|entonces|además|ademas|o sea)\b", r", \1", t, flags=re.IGNORECASE)
    # Preguntas sin signos
    if "?" in t and "¿" not in t:
        t = "¿" + t
    elif re.match(r"^(qué|que|cómo|como|cuándo|cuando|dónde|donde|por qué|quién|quien)\b", t, re.IGNORECASE) and "?" not in t:
        t = f"¿{t}?"
    # Si todo viene en MAYÚSCULAS o es grito corto, darle énfasis
    letras = [c for c in t if c.isalpha()]
    es_grito = bool(letras) and sum(1 for c in letras if c.isupper()) >= max(3, int(len(letras) * 0.7))
    if es_grito and "!" not in t and "?" not in t:
        t = f"¡{t.capitalize()}...!"
    elif t[-1] not in ".!?…":
        t = f"¡{t}!" if len(t) <= 32 else f"{t}..."
    return t

VOCES = {
    "es-MX-JorgeNeural": "Jorge (México - Masculina)",
    "es-MX-DaliaNeural": "Dalia (México - Femenina)",
    "es-ES-AlvaroNeural": "Álvaro (España - Masculina)",
    "es-ES-ElviraNeural": "Elvira (España - Femenina)",
    "es-CO-GonzaloNeural": "Gonzalo (Colombia - Masculina)",
    "es-AR-TomasNeural": "Tomás (Argentina - Masculina)",
}


def limpiar_texto(texto):
    t = _URL_RE.sub("", str(texto or ""))
    t = _KICK_EMOTE_RE.sub(" ", t)
    t = _SHORTCODE_RE.sub(" ", t)
    t = _MENTION_RE.sub(" ", t)
    t = _EMOJI_RE.sub(" ", t)
    t = _ALLOWED_TXT_RE.sub(" ", t)
    return " ".join(t.split()).strip()


def es_groseria(texto):
    if not texto:
        return False
    norm = unicodedata.normalize("NFKD", str(texto).lower())
    norm = "".join(c for c in norm if not unicodedata.combining(c)).translate(_LEET)
    tokens = re.findall(r"[a-z0-9]+", norm)
    compacto = "".join(tokens)
    for m in _GROSERIAS:
        if len(m) <= 5:
            if any(tok == m or tok == m + "s" for tok in tokens):
                return True
        elif m in compacto or any(m in tok for tok in tokens):
            return True
    return False


_audio_lock = threading.Lock()
_audios = {}  # aid -> (bytes, ts)


def guardar_audio(mp3_bytes):
    aid = secrets.token_hex(8)
    ahora = time.time()
    with _audio_lock:
        _audios[aid] = (mp3_bytes, ahora)
        viejos = [k for k, (_, ts) in _audios.items() if ahora - ts > 180]
        for k in viejos:
            _audios.pop(k, None)
        while len(_audios) > 120:
            oldest = min(_audios.items(), key=lambda x: x[1][1])[0]
            _audios.pop(oldest, None)
    return aid


def _get_fish_api_key():
    return (os.environ.get("FISH_AUDIO_API_KEY") or os.environ.get("FISH_API_KEY") or "").strip()


def _fish_audio_tts(texto, model_id, api_key):
    payload = json.dumps({
        "text": texto,
        "reference_id": model_id,
        "format": "mp3",
        "latency": "normal",
    }).encode("utf-8")
    req = urllib.request.Request(
        "https://api.fish.audio/v1/tts",
        data=payload,
        headers={
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
            "model": os.environ.get("FISH_AUDIO_MODEL_NAME", "s2.1-pro-free").strip(),
            "User-Agent": "StreamVoz/1.0",
        },
    )
    with urllib.request.urlopen(req, timeout=18) as resp:
        if resp.status == 200:
            data = resp.read()
            if data and len(data) > 500:
                return data
    raise RuntimeError("Respuesta vacía de Fish Audio")


async def _tts_bytes(texto, voz, pitch="+0Hz", rate="+0%", volume="+90%"):
    comm = edge_tts.Communicate(texto, voz, pitch=pitch, rate=rate, volume=volume)
    chunks = []
    async for chunk in comm.stream():
        if chunk["type"] == "audio":
            chunks.append(chunk["data"])
    return b"".join(chunks)


_sess_lock = threading.Lock()
_sesiones = {}
IDLE_TIMEOUT_SEC = 180


def _norm_txt(texto):
    norm = unicodedata.normalize("NFKD", str(texto or "").lower())
    return "".join(c for c in norm if not unicodedata.combining(c)).translate(_LEET)


def contiene_palabra_bloqueada(texto, lista_palabras):
    if not texto or not lista_palabras:
        return False
    norm = _norm_txt(texto)
    tokens = re.findall(r"[a-z0-9]+", norm)
    compacto = "".join(tokens)
    for raw in lista_palabras:
        p = _norm_txt(raw).strip()
        if not p:
            continue
        p_comp = "".join(re.findall(r"[a-z0-9]+", p))
        if p in norm or (p_comp and (p_comp in tokens or (len(p_comp) >= 3 and p_comp in compacto))):
            return True
    return False


def enmascarar_usuario(sid, usuario):
    u = str(usuario or "").strip()
    if not u:
        return "***", ""
    h = hashlib.sha256(f"{sid}:{u.lower()}".encode("utf-8")).hexdigest()
    if len(u) <= 2:
        vis = "***"
    else:
        vis = f"{u[0]}{'*' * min(5, len(u) - 2)}{u[-1]}"
    return f"{vis} #{h[:4]}", h[:12]


class StreamSession:
    def __init__(self, sid, cfg):
        self.sid = sid
        self.cfg = cfg
        self.running = True
        self.last_ping = time.time()
        self.events = queue.Queue(maxsize=40)
        self.tts_q = queue.PriorityQueue(maxsize=40)
        self._tts_seq = 0
        self._tts_seq_lock = threading.Lock()
        self.recent_msgs = {}
        self.recent_alerts = {}
        self.user_cd = {}
        self._ia_lock = threading.Lock()
        self.ia_global_cd = 0.0
        self.token_to_user = {}
        self.muted_users = set()
        self.vip_users = set()
        self.only_users = set()
        self.blocked_words = []
        self._warned_no_fish_key = False
        self.actualizar_filtros(
            cfg.get("palabras_bloqueadas", ""),
            cfg.get("usuarios_silenciados", ""),
            cfg.get("usuarios_vip", ""),
            cfg.get("solo_usuarios", ""),
        )

    def actualizar_filtros(self, palabras_str=None, silenciados_str=None, vips_str=None, solo_usuarios_str=None):
        if palabras_str is not None:
            self.blocked_words = [w.strip() for w in str(palabras_str).split(",") if w.strip()]
        if silenciados_str is not None:
            self.muted_users = {u.strip().lstrip("@").lower() for u in str(silenciados_str).split(",") if u.strip()}
        if vips_str is not None:
            self.vip_users = {u.strip().lstrip("@").lower() for u in str(vips_str).split(",") if u.strip()}
        if solo_usuarios_str is not None:
            self.only_users = {u.strip().lstrip("@").lower() for u in str(solo_usuarios_str).split(",") if u.strip()}

    def agregar_vip(self, usuario_o_token):
        key = str(usuario_o_token or "").strip().lstrip("@")
        real = self.token_to_user.get(key, key.lower())
        if real:
            self.vip_users.add(real)
            vis, _ = enmascarar_usuario(self.sid, real)
            self.push_event({"type": "log", "msg": f"👑 VIP agregado: {vis}"})
            return True
        return False

    def quitar_vip(self, usuario_o_token):
        key = str(usuario_o_token or "").strip().lstrip("@")
        real = self.token_to_user.get(key, key.lower())
        if real and real in self.vip_users:
            self.vip_users.discard(real)
            vis, _ = enmascarar_usuario(self.sid, real)
            self.push_event({"type": "log", "msg": f"VIP quitado: {vis}"})
            return True
        return False

    def silenciar(self, usuario_o_token):
        key = str(usuario_o_token or "").strip().lstrip("@")
        real = self.token_to_user.get(key, key.lower())
        if real:
            self.muted_users.add(real)
            vis, _ = enmascarar_usuario(self.sid, real)
            self.push_event({"type": "log", "msg": f"🔇 Usuario silenciado: {vis}"})
            return True
        return False

    def desilenciar(self, usuario_o_token):
        key = str(usuario_o_token or "").strip().lstrip("@")
        real = self.token_to_user.get(key, key.lower())
        if real and real in self.muted_users:
            self.muted_users.discard(real)
            vis, _ = enmascarar_usuario(self.sid, real)
            self.push_event({"type": "log", "msg": f"🔊 Usuario desbloqueado: {vis}"})
            return True
        return False

    def push_event(self, ev):
        try:
            if self.events.full():
                self.events.get_nowait()
            self.events.put_nowait(ev)
        except Exception:
            pass

    def encolar_tts(self, tipo, usuario, texto_hablar, texto_log, voz_override=None):
        if not self.running:
            return
        u_clean = str(usuario or "").strip()
        u_key = u_clean.lstrip("@").lower()
        if u_key in self.muted_users:
            return
        masked, tok = enmascarar_usuario(self.sid, u_clean)
        if tok:
            self.token_to_user[tok] = u_key
        if (
            es_groseria(u_clean)
            or es_groseria(texto_hablar)
            or contiene_palabra_bloqueada(texto_hablar, self.blocked_words)
            or contiene_palabra_bloqueada(u_clean, self.blocked_words)
        ):
            self.push_event({"type": "log", "msg": f"🛡️ Omitido por filtro: {masked}"})
            return
        texto_log_oculto = str(texto_log).replace(u_clean, masked, 1) if u_clean else str(texto_log)
        ahora = time.time()
        if voz_override:
            ia_cd = max(0, int(self.cfg.get("ia_cooldown", 20)))
            if ia_cd > 0:
                with self._ia_lock:
                    ahora_ia = time.time()
                    if ahora_ia - self.ia_global_cd < ia_cd:
                        return
                    self.ia_global_cd = ahora_ia
        cd = int(self.cfg.get("cooldown", 5))
        if tipo == "comentario" and cd > 0:
            if ahora - self.user_cd.get(u_key, 0) < cd:
                return
            self.user_cd[u_key] = ahora
        try:
            with self._tts_seq_lock:
                self._tts_seq += 1
                seq = self._tts_seq
            prio = 0 if (tipo == "regalo" and self.cfg.get("plan") == "plus") else 1
            if not self.tts_q.full():
                self.tts_q.put_nowait((prio, seq, (tipo, masked, tok, texto_hablar, texto_log_oculto, voz_override)))
        except Exception:
            pass

    def start(self):
        threading.Thread(target=self._tts_worker, daemon=True).start()
        if self.cfg.get("tiktok") and TIKTOK_OK:
            threading.Thread(target=self._run_tiktok, daemon=True).start()
        if self.cfg.get("kick"):
            threading.Thread(target=self._run_kick, daemon=True).start()
        if self.cfg.get("twitch"):
            threading.Thread(target=self._run_twitch, daemon=True).start()

    def stop(self):
        self.running = False
        self.push_event({"type": "status", "msg": "Desconectado"})

    def _tts_worker(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        while self.running:
            if time.time() - self.last_ping > IDLE_TIMEOUT_SEC:
                self.stop()
                break
            try:
                _, _, (tipo, masked_u, uid_tok, texto_hablar, texto_log, voz_override) = self.tts_q.get(timeout=1.5)
            except queue.Empty:
                continue
            try:
                if voz_override in FISH_VOICES:
                    voz = voz_override
                else:
                    voz = self.cfg.get("voz", "es-MX-JorgeNeural")
                    if voz not in VOCES:
                        voz = "es-MX-JorgeNeural"
                if voz in FISH_VOICES and not self.cfg.get("allow_ia", True):
                    voz = self.cfg.get("voz", "es-MX-JorgeNeural")
                    if voz not in VOCES:
                        voz = "es-MX-JorgeNeural"
                mp3 = None
                if voz in FISH_VOICES:
                    fcfg = FISH_VOICES[voz]
                    texto_ia = _expresar_para_ia(texto_hablar, voz)
                    api_key = _get_fish_api_key()
                    if api_key and fcfg["model_id"]:
                        try:
                            mp3 = _fish_audio_tts(texto_ia, fcfg["model_id"], api_key)
                        except Exception as ferr:
                            code = getattr(ferr, "code", None)
                            detalle = f"HTTP {code}" if code else type(ferr).__name__
                            self.push_event({"type": "log", "msg": f"⚠️ Fish Audio ({detalle}) falló, usando voz de respaldo."})
                    elif not self._warned_no_fish_key:
                        self._warned_no_fish_key = True
                        self.push_event({"type": "log", "msg": "⚠️ Falta FISH_AUDIO_API_KEY en el servidor; usando voz de respaldo."})
                    if not mp3:
                        mp3 = loop.run_until_complete(asyncio.wait_for(_tts_bytes(texto_ia, fcfg["fallback"], fcfg["pitch"], fcfg["rate"]), timeout=15))
                else:
                    mp3 = loop.run_until_complete(asyncio.wait_for(_tts_bytes(texto_hablar, voz), timeout=15))
                if mp3:
                    aid = guardar_audio(mp3)
                    self.push_event({
                        "type": "audio",
                        "url": f"/api/voz/audio/{aid}.mp3",
                        "kind": tipo,
                        "user": masked_u,
                        "uid_tok": uid_tok,
                        "text": texto_log,
                    })
            except Exception as e:
                self.push_event({"type": "log", "msg": f"Error TTS: {e}"})
        try:
            loop.close()
        except Exception:
            pass

    def _frase_comentario(self, u, txt):
        return f"{u} dice: {txt}" if self.cfg.get("leer_nombre", True) else txt

    @staticmethod
    def _es_club_fans_tiktok(ev):
        if getattr(ev, "user_is_super_fan", False):
            return True
        ui = getattr(ev, "user_identity", None)
        if ui and (
            getattr(ui, "is_subscriber_of_anchor", False)
            or getattr(ui, "is_moderator_of_anchor", False)
            or getattr(ui, "is_anchor", False)
        ):
            return True
        u = getattr(ev, "user", None)
        if not u:
            return False
        if getattr(u, "is_subscribe", False):
            return True
        fc = getattr(u, "fans_club", None)
        if fc:
            data = getattr(fc, "data", None) or getattr(fc, "prefer_data", None)
            if data and (getattr(data, "level", 0) or 0) > 0:
                return True
        fci = getattr(u, "fans_club_info", None)
        if fci and ((getattr(fci, "fans_level", 0) or 0) > 0 or (getattr(fci, "fans_score", 0) or 0) > 0):
            return True
        for b in (getattr(u, "badge_list", None) or []):
            scene = getattr(b, "badge_scene", None)
            scene_val = getattr(scene, "value", scene)
            if scene_val in (4, 8, 10):
                return True
            txt = f"{getattr(b, 'text', '')} {b}".lower()
            if "fan" in txt or "club" in txt or "equipo" in txt or "sub" in txt:
                return True
        sub = getattr(u, "subscribe_info", None)
        if sub and getattr(sub, "is_member", False):
            return True
        return False

    def _procesar_comentario_chat(self, plat_icon, u, nick_alt, raw_txt, es_miembro, stickers=None):
        txt_raw = str(raw_txt or "").strip()
        stickers_list = [s for s in (stickers or []) if isinstance(s, str) and s.startswith("https://")][:4]
        u_key = str(u or "").strip().lstrip("@").lower()
        alt_key = str(nick_alt or "").strip().lstrip("@").lower()
        if self.only_users and (u_key not in self.only_users) and not (alt_key and alt_key in self.only_users):
            return
        es_vip_lista = (u_key in self.vip_users) or bool(alt_key and alt_key in self.vip_users)
        if self.cfg.get("solo_fans", False) and not (es_miembro or es_vip_lista):
            return
        elif self.cfg.get("solo_vips", False) and not es_vip_lista:
            return
        low_raw = txt_raw.lower()
        if low_raw.startswith("!play ") or low_raw.startswith("!cancion "):
            return
        ia_voz, msg_sin_cmd = _extraer_comando_ia(txt_raw)
        if ia_voz:
            if not self.cfg.get("allow_ia", False) or ia_voz != "fish:bulma":
                ia_voz = None
        txt = limpiar_texto(msg_sin_cmd if ia_voz else txt_raw)[:120]
        if not txt and not stickers_list:
            return
        dedup_key = (alt_key or u_key, txt.lower() if txt else "|".join(stickers_list))
        ahora_dedup = time.time()
        with self._ia_lock:
            prev_t = self.recent_msgs.get(dedup_key, 0.0)
            if ahora_dedup - prev_t < 10.0:
                return
            self.recent_msgs[dedup_key] = ahora_dedup
            if len(self.recent_msgs) > 200:
                cutoff = ahora_dedup - 15.0
                self.recent_msgs = {k: v for k, v in self.recent_msgs.items() if v >= cutoff}
        tag_ia = "🥋 " if ia_voz == "fish:goku" else ("🌸 " if ia_voz == "fish:bulma" else "")
        self.push_event({
            "type": "chat",
            "user": str(u or "Espectador")[:24],
            "msg": txt,
            "stickers": stickers_list,
            "vip": bool(es_vip_lista),
            "fan": bool(es_miembro),
        })
        if txt:
            self.encolar_tts("comentario", u, self._frase_comentario(u, txt), f"{plat_icon} {tag_ia}{u}: {txt}", voz_override=ia_voz)

    def _resolver_musica(self, usuario, query):
        es_plus = (self.cfg.get("plan") == "plus")
        owner = self.cfg.get("username", "")
        hay_cuota, used, limit = _tiene_cuota_musica(owner, es_plus)
        if not hay_cuota:
            self.push_event({"type": "music_quota", "music_used": used, "music_limit": limit})
            if not getattr(self, "_warned_music_limit", False):
                self._warned_music_limit = True
                self.push_event({"type": "log", "msg": "🔒 Límite de 10 canciones gratis alcanzado. Obtén StreamVoz Plus para música ilimitada."})
            return
        stream_url, title = _buscar_audio_stream(query)
        if not stream_url:
            self.push_event({"type": "log", "msg": f"🎵 No se pudo obtener audio para: {query[:40]} (no gastó tu prueba)."})
            return
        ok_quota, used, limit = _consumir_cuota_musica(owner, es_plus)
        if not ok_quota:
            self.push_event({"type": "music_quota", "music_used": used, "music_limit": limit})
            return
        masked, _ = enmascarar_usuario(self.sid, usuario)
        self.push_event({"type": "music_quota", "music_used": used, "music_limit": limit})
        self.push_event({
            "type": "music",
            "url": stream_url,
            "title": title,
            "user": masked,
            "music_used": used,
            "music_limit": limit,
        })
        self.push_event({"type": "log", "msg": f"🎵 {masked} pidió: {title}"})

    def _emitir_alerta_visual(self, kind, usuario, detalle="", cant=1, coins=1, avatar=""):
        if not self.running:
            return
        if kind != "regalo" and not self.cfg.get("alertas_visuales", True):
            return
        u_clean = limpiar_texto(usuario)[:30].strip() or "Espectador"
        if es_groseria(u_clean) or contiene_palabra_bloqueada(u_clean, self.blocked_words):
            return
        ahora = time.time()
        key = (kind, u_clean.lower())
        if kind in ("follow", "share"):
            if ahora - self.recent_alerts.get(key, 0.0) < 15.0:
                return
            self.recent_alerts[key] = ahora
        if kind == "regalo":
            titulo = "¡NUEVO REGALO!"
            msg = f"{u_clean} envió {cant}x {detalle}" if detalle else f"¡Gracias {u_clean}!"
            color = "#ffd45e"
        elif kind == "share":
            titulo = "¡GRACIAS POR COMPARTIR!"
            msg = f"{u_clean} compartió el directo"
            color = "#54dbed"
        else:
            titulo = "¡NUEVO SEGUIDOR!"
            msg = f"¡{u_clean} te acaba de seguir!"
            color = "#ffd500"
        self.push_event({
            "type": "alert",
            "kind": kind,
            "gift_name": detalle if kind == "regalo" else "",
            "sender": u_clean,
            "avatar": str(avatar or "")[:400],
            "count": int(cant),
            "coins": int(coins) if kind == "regalo" else 0,
            "title": titulo,
            "msg": msg,
            "color": color,
        })

    def _run_tiktok(self):
        user = self.cfg["tiktok"].lstrip("@").strip()
        self.push_event({"type": "log", "msg": f"🎵 Conectando a TikTok @{user}..."})
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        was_offline_logged = False
        try:
            streak_counts = {}
            while self.running:
                try:
                    client = TikTokLiveClient(unique_id=f"@{user}")

                    @client.on(ConnectEvent)
                    async def _on_conn(ev):
                        nonlocal was_offline_logged
                        was_offline_logged = False
                        self.push_event({"type": "log", "msg": f"🟢 Conectado al directo de TikTok @{user}"})

                    @client.on(CommentEvent)
                    async def _on_c(ev):
                        if not self.running or not self.cfg.get("leer_comentarios", True):
                            return
                        u = getattr(ev.user, "nickname", None) or getattr(ev.user, "unique_id", "Alguien")
                        uid = getattr(ev.user, "unique_id", "")
                        self._procesar_comentario_chat("🎵", u, uid, getattr(ev, "comment", ""), self._es_club_fans_tiktok(ev), stickers=_tt_emotes(ev))

                    if EmoteChatEvent is not None:
                        @client.on(EmoteChatEvent)
                        async def _on_em(ev):
                            if not self.running or not self.cfg.get("leer_comentarios", True):
                                return
                            u = getattr(ev.user, "nickname", None) or getattr(ev.user, "unique_id", "Alguien")
                            uid = getattr(ev.user, "unique_id", "")
                            st = _tt_stickers(ev)
                            if st:
                                self._procesar_comentario_chat("🎵", u, uid, "", self._es_club_fans_tiktok(ev), stickers=st)

                    @client.on(GiftEvent)
                    async def _on_g(ev):
                        if not self.running:
                            return
                        g = getattr(ev, "gift", None)
                        streakable = bool(getattr(g, "streakable", False))
                        repeat_end = bool(getattr(ev, "repeat_end", True))
                        u = getattr(ev.user, "nickname", None) or getattr(ev.user, "unique_id", "Alguien")
                        u_clean = limpiar_texto(u)[:30]
                        av_url = ""
                        try:
                            av_obj = getattr(ev.user, "avatar_thumb", None) or getattr(ev.user, "avatar_medium", None)
                            urls = getattr(av_obj, "url_list", None) or []
                            if urls:
                                av_url = str(urls[0] or "").strip()
                        except Exception:
                            av_url = ""
                        nom_g = limpiar_texto(getattr(g, "name", None) or getattr(g, "describe", None) or "regalo") or "regalo"
                        cant = max(1, int(getattr(ev, "repeat_count", 1) or 1))
                        coins = max(1, int(getattr(g, "diamond_count", 1) or 1))
                        if not u_clean:
                            return
                        sk = (u_clean.lower(), nom_g.lower())
                        if streakable:
                            prev = streak_counts.get(sk, 0)
                            if cant > prev:
                                streak_counts[sk] = cant
                                self._emitir_alerta_visual("regalo", u_clean, nom_g, cant, coins, av_url)
                            if repeat_end:
                                if prev == 0 and cant <= prev:
                                    self._emitir_alerta_visual("regalo", u_clean, nom_g, cant, coins, av_url)
                                streak_counts.pop(sk, None)
                                if self.cfg.get("leer_regalos", False):
                                    self.encolar_tts("regalo", u_clean, f"Gracias por ese regalo, {u_clean}!", f"🎁 {u_clean} envió {nom_g}")
                        else:
                            self._emitir_alerta_visual("regalo", u_clean, nom_g, cant, coins, av_url)
                            if self.cfg.get("leer_regalos", False):
                                self.encolar_tts("regalo", u_clean, f"Gracias por ese regalo, {u_clean}!", f"🎁 {u_clean} envió {nom_g}")

                    @client.on(FollowEvent)
                    async def _on_f(ev):
                        u = getattr(ev.user, "nickname", None) or getattr(ev.user, "unique_id", "Alguien")
                        self._emitir_alerta_visual("follow", u)

                    @client.on(ShareEvent)
                    async def _on_s(ev):
                        u = getattr(ev.user, "nickname", None) or getattr(ev.user, "unique_id", "Alguien")
                        self._emitir_alerta_visual("share", u)

                    @client.on(SocialEvent)
                    async def _on_soc(ev):
                        action = getattr(ev, "action", 0)
                        follow_type = getattr(ev, "follow_type", 0)
                        key = ""
                        try:
                            c = getattr(ev, "common", None)
                            if c and getattr(c, "display_text", None):
                                key = (getattr(c.display_text, "key", "") or "").lower()
                        except Exception:
                            pass
                        u = getattr(ev.user, "nickname", None) or getattr(ev.user, "unique_id", "Alguien")
                        share_type = getattr(ev, "share_type", 0) or 0
                        if "share" in key or "compart" in key or share_type > 0:
                            self._emitir_alerta_visual("share", u)
                        elif "follow" in key or "segu" in key or follow_type > 0 or action == 1:
                            self._emitir_alerta_visual("follow", u)
                        elif action == 3:
                            self._emitir_alerta_visual("share", u)

                    async def _watch():
                        task = asyncio.create_task(client.connect())
                        while self.running and not task.done():
                            await asyncio.sleep(1)
                        if not task.done():
                            task.cancel()
                        elif task.exception():
                            raise task.exception()

                    loop.run_until_complete(_watch())
                except Exception as e:
                    if self.running:
                        ename = type(e).__name__
                        if "UserNotFound" in ename or "Offline" in ename or "NotLive" in ename:
                            if not was_offline_logged:
                                was_offline_logged = True
                                self.push_event({"type": "log", "msg": f"⏳ Esperando a que @{user} inicie directo en TikTok..."})
                            for _ in range(12):
                                if not self.running:
                                    break
                                time.sleep(1)
                            continue
                        else:
                            self.push_event({"type": "log", "msg": f"🔄 TikTok reconectando ({ename})..."})
                if self.running:
                    time.sleep(4)
        finally:
            try:
                loop.close()
            except Exception:
                pass

    def _run_kick(self):
        canal = self.cfg["kick"].lstrip("@").strip().lower()
        self.push_event({"type": "log", "msg": f"🟢 Conectando a Kick @{canal}..."})
        try:
            req = urllib.request.Request(f"https://kick.com/api/v1/channels/{canal}", headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(req, timeout=8) as r:
                chat_id = json.loads(r.read().decode()).get("chatroom", {}).get("id")
            if not chat_id:
                self.push_event({"type": "log", "msg": f"🟢 No se encontró chatroom de Kick @{canal}"})
                return
            t_req = urllib.request.Request(
                "https://web.kick.com/api/v1/realtime/auth/connection",
                data=json.dumps({"client_id": f"sv-{int(time.time())}"}).encode(),
                headers={"Content-Type": "application/json", "User-Agent": "Mozilla/5.0"},
            )
            with urllib.request.urlopen(t_req, timeout=8) as r:
                token = json.loads(r.read().decode()).get("data", {}).get("token")
        except Exception as e:
            self.push_event({"type": "log", "msg": f"🟢 Error Kick: {e}"})
            return

        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        async def _ws():
            async with websockets.connect("wss://realtime.us-west-2.platform.kick.com/connection/websocket") as ws:
                await ws.send(json.dumps({"connect": {"token": token}, "id": 1}))
                await ws.recv()
                await ws.send(json.dumps({"subscribe": {"channel": f"chatrooms.{chat_id}.v2"}, "id": 2}))
                self.push_event({"type": "log", "msg": f"🟢 Conectado a Kick @{canal}"})
                while self.running:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=20)
                    except asyncio.TimeoutError:
                        await ws.send("{}")
                        continue
                    if raw.strip() == "{}":
                        await ws.send("{}")
                        continue
                    try:
                        msg = json.loads(raw)
                        pub = msg.get("push", {}).get("pub", {}).get("data", {})
                        ev_name = pub.get("event", "")
                        ev_data = json.loads(pub.get("data")) if isinstance(pub.get("data"), str) else (pub.get("data") or {})
                        if "ChatMessage" in str(ev_name) and self.cfg.get("leer_comentarios", True):
                            sender = ev_data.get("sender", {}) or {}
                            badges = sender.get("identity", {}).get("badges", []) if isinstance(sender.get("identity"), dict) else []
                            es_miembro = any(str(b.get("type", "")).lower() in ("subscriber", "founder", "vip", "moderator", "broadcaster") for b in badges if isinstance(b, dict))
                            u = sender.get("username", "Alguien")
                            self._procesar_comentario_chat("🟢", u, "", ev_data.get("content", ""), es_miembro)
                    except Exception:
                        pass

        try:
            loop.run_until_complete(_ws())
        except Exception as e:
            self.push_event({"type": "log", "msg": f"🟢 Kick cerrado: {e}"})
        finally:
            try:
                loop.close()
            except Exception:
                pass

    def _run_twitch(self):
        canal = self.cfg["twitch"].lstrip("@").strip().lower()
        self.push_event({"type": "log", "msg": f"🟣 Conectando a Twitch @{canal}..."})
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

        async def _ws():
            async with websockets.connect("wss://irc-ws.chat.twitch.tv:443") as ws:
                await ws.send("CAP REQ :twitch.tv/tags")
                await ws.send("NICK justinfan" + str(int(time.time()) % 90000 + 10000))
                await ws.send(f"JOIN #{canal}")
                self.push_event({"type": "log", "msg": f"🟣 Conectado a Twitch #{canal}"})
                while self.running:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=25)
                    except asyncio.TimeoutError:
                        await ws.send("PING :tmi.twitch.tv")
                        continue
                    for line in str(raw).splitlines():
                        if line.startswith("PING"):
                            await ws.send("PONG :tmi.twitch.tv")
                        elif " PRIVMSG " in line and self.cfg.get("leer_comentarios", True):
                            mb = re.search(r"badges=([^;]*)", line)
                            bstr = (mb.group(1) if mb else "").lower()
                            es_miembro = any(k in bstr for k in ("subscriber", "founder", "vip", "moderator", "broadcaster"))
                            m = re.search(r"display-name=([^;]*)", line)
                            u = (m.group(1) if m and m.group(1) else line.split("!", 1)[0].lstrip(":@"))
                            raw_msg = line.split(" PRIVMSG ", 1)[1].split(" :", 1)[-1]
                            self._procesar_comentario_chat("🟣", u, "", raw_msg, es_miembro)

        try:
            loop.run_until_complete(_ws())
        except Exception as e:
            self.push_event({"type": "log", "msg": f"🟣 Twitch cerrado: {e}"})
        finally:
            try:
                loop.close()
            except Exception:
                pass


@bp.route("/voz")
@bp.route("/voz/<tester>")
def voz_index(tester=None):
    return render_template("voz.html", voces=VOCES, tester=tester or "default", es_admin=bool(session.get("es_admin")))


@bp.route("/api/voz/auth/login", methods=["POST"])
def api_voz_login():
    ip = (request.headers.get("X-Forwarded-For") or request.remote_addr or "0.0.0.0").split(",")[0].strip()
    ahora = time.time()
    with _auth_lock:
        reg = _auth_fails.get(ip)
        if reg and reg["until"] > ahora:
            rest_seg = max(1, int(reg["until"] - ahora))
            return jsonify({"ok": False, "error": f"Demasiados intentos. Espera {rest_seg}s."}), 429

    d = request.get_json(silent=True) or {}
    u = str(d.get("username") or "").strip().lower()
    p = str(d.get("password") or "")
    if not u or not p:
        return jsonify({"ok": False, "error": "Ingresa usuario y contraseña."}), 400

    with _auth_conn() as c:
        row = c.execute("SELECT username, pass_hash, activo, allow_ia, allow_dbl_beta, plan, expires_at, music_used FROM voz_users WHERE username = ?", (u,)).fetchone()
        if not row or not _verify_pass(p, row["pass_hash"]):
            with _auth_lock:
                reg = _auth_fails.setdefault(ip, {"fails": 0, "until": 0.0})
                reg["fails"] += 1
                if reg["fails"] >= 5:
                    reg["until"] = ahora + 60
                    reg["fails"] = 0
            return jsonify({"ok": False, "error": "Usuario o contraseña incorrectos."}), 401
        if not row["activo"]:
            return jsonify({"ok": False, "error": "Cuenta desactivada por el administrador."}), 403
        tok = secrets.token_hex(24)
        c.execute("INSERT INTO voz_tokens (token, username, created_at) VALUES (?, ?, ?)", (tok, u, ahora))
        with _auth_lock:
            _auth_fails.pop(ip, None)
    plan_eff, exp, days_left = _plan_efectivo(row["plan"], row["expires_at"])
    m_used = int(row["music_used"] or 0) if "music_used" in row.keys() else 0
    dbl_b = bool(row["allow_dbl_beta"]) if "allow_dbl_beta" in row.keys() else False
    if str(row["username"]).strip().lower() == "dygetto":
        dbl_b = True
    return jsonify({
        "ok": True,
        "token": tok,
        "username": row["username"],
        "allow_ia": (str(row["username"]).strip().lower() == "tioguz"),
        "allow_dbl_beta": dbl_b,
        "plan": plan_eff,
        "expires_at": exp,
        "days_left": days_left,
        "music_used": m_used,
        "music_limit": -1 if plan_eff == "plus" else FREE_MUSIC_LIMIT,
    })


@bp.route("/api/voz/auth/logout", methods=["POST"])
def api_voz_logout():
    d = request.get_json(silent=True) or {}
    tok = _extraer_token(d)
    if tok:
        with _auth_conn() as c:
            c.execute("DELETE FROM voz_tokens WHERE token = ?", (tok,))
    return jsonify({"ok": True})


@bp.route("/api/voz/auth/change-username", methods=["POST"])
def api_voz_change_username():
    user = _autenticar_voz()
    if not user:
        return jsonify({"ok": False, "error": "Inicia sesión primero."}), 401
    d = request.get_json(silent=True) or {}
    new_u = str(d.get("new_username") or "").strip().lower()
    if not re.fullmatch(r"[a-z0-9_.-]{3,30}", new_u):
        return jsonify({"ok": False, "error": "El usuario debe tener 3-30 caracteres (solo letras, números, . _ -)."}), 400
    old_u = user["username"]
    if new_u == old_u:
        return jsonify({"ok": False, "error": "Ese ya es tu nombre de usuario actual."}), 400
    with _auth_conn() as c:
        existe = c.execute("SELECT 1 FROM voz_users WHERE username = ?", (new_u,)).fetchone()
        if existe:
            return jsonify({"ok": False, "error": "Ese nombre de usuario ya está en uso."}), 409
        c.execute("UPDATE voz_users SET username = ? WHERE username = ?", (new_u, old_u))
        c.execute("UPDATE voz_tokens SET username = ? WHERE username = ?", (new_u, old_u))
    return jsonify({"ok": True, "username": new_u, "message": f"Usuario actualizado a {new_u}."})


@bp.route("/api/voz/auth/change-password", methods=["POST"])
def api_voz_change_password():
    user = _autenticar_voz()
    if not user:
        return jsonify({"ok": False, "error": "Inicia sesión primero."}), 401
    d = request.get_json(silent=True) or {}
    cur_p = str(d.get("current_password") or "")
    new_p = str(d.get("new_password") or "")
    if len(new_p) < 4:
        return jsonify({"ok": False, "error": "La nueva contraseña debe tener al menos 4 caracteres."}), 400
    with _auth_conn() as c:
        row = c.execute("SELECT pass_hash FROM voz_users WHERE username = ?", (user["username"],)).fetchone()
        if not row or not _verify_pass(cur_p, row["pass_hash"]):
            return jsonify({"ok": False, "error": "La contraseña actual es incorrecta."}), 401
        c.execute("UPDATE voz_users SET pass_hash = ? WHERE username = ?", (_hash_pass(new_p), user["username"]))
    return jsonify({"ok": True, "message": "Contraseña actualizada correctamente."})


@bp.route("/api/voz/auth/set-recovery", methods=["POST"])
def api_voz_set_recovery():
    user = _autenticar_voz()
    if not user:
        return jsonify({"ok": False, "error": "Inicia sesión primero."}), 401
    d = request.get_json(silent=True) or {}
    code = str(d.get("recovery_code") or "").strip().lower()
    if len(code) < 4:
        return jsonify({"ok": False, "error": "El código o palabra de recuperación debe tener al menos 4 caracteres."}), 400
    with _auth_conn() as c:
        c.execute("UPDATE voz_users SET recovery_hash = ? WHERE username = ?", (_hash_pass(code), user["username"]))
    return jsonify({"ok": True, "message": "Código de recuperación guardado."})


@bp.route("/api/voz/auth/recover", methods=["POST"])
def api_voz_recover():
    ip = (request.headers.get("X-Forwarded-For") or request.remote_addr or "0.0.0.0").split(",")[0].strip()
    d = request.get_json(silent=True) or {}
    u = str(d.get("username") or "").strip().lower()
    code = str(d.get("recovery_code") or "").strip().lower()
    new_p = str(d.get("new_password") or "")
    if not u or not code or len(new_p) < 4:
        return jsonify({"ok": False, "error": "Completa usuario, código de recuperación y nueva contraseña (mín. 4 caracteres)."}), 400
    with _auth_conn() as c:
        row = c.execute("SELECT username, recovery_hash, activo FROM voz_users WHERE username = ?", (u,)).fetchone()
        if not row:
            return jsonify({"ok": False, "error": "Usuario no encontrado."}), 404
        if not row["activo"]:
            return jsonify({"ok": False, "error": "Cuenta desactivada por el administrador."}), 403
        rec_h = row["recovery_hash"] or ""
        if not rec_h:
            return jsonify({"ok": False, "error": "Esta cuenta no tiene código de recuperación configurado. Pídele ayuda al administrador."}), 400
        if not _verify_pass(code, rec_h):
            return jsonify({"ok": False, "error": "Código de recuperación incorrecto."}), 401
        c.execute("UPDATE voz_users SET pass_hash = ? WHERE username = ?", (_hash_pass(new_p), u))
    with _auth_lock:
        _auth_fails.pop(ip, None)
    return jsonify({"ok": True, "message": "Contraseña restablecida. Ya puedes iniciar sesión."})


@bp.route("/api/voz/auth/me")
def api_voz_me():
    user = _autenticar_voz()
    if not user:
        return jsonify({"ok": False}), 401
    ver = str(request.headers.get("X-App-Version") or request.args.get("v") or "").strip()[:30]
    if ver and user.get("username") != "__admin__":
        try:
            with _auth_conn() as c:
                c.execute("UPDATE voz_users SET app_version = ? WHERE username = ?", (ver, user["username"]))
        except Exception:
            pass
    return jsonify({
        "ok": True,
        "username": user["username"],
        "allow_ia": (str(user["username"]).strip().lower() == "tioguz"),
        "allow_dbl_beta": bool(user.get("allow_dbl_beta", False)),
        "plan": user["plan"],
        "expires_at": user["expires_at"],
        "days_left": user["days_left"],
        "music_used": user.get("music_used", 0),
        "music_limit": user.get("music_limit", FREE_MUSIC_LIMIT),
    })


@bp.route("/api/voz/admin/users", methods=["GET", "POST"])
def api_voz_admin_users():
    if not session.get("es_admin"):
        return jsonify({"ok": False, "error": "No autorizado"}), 403
    if request.method == "GET":
        with _auth_conn() as c:
            rows = c.execute(
                "SELECT username, activo, allow_ia, allow_dbl_beta, plan, expires_at, notas, app_version, created_at FROM voz_users ORDER BY created_at DESC"
            ).fetchall()
        out = []
        for r in rows:
            item = dict(r)
            plan_eff, exp, days_left = _plan_efectivo(item.get("plan"), item.get("expires_at"))
            item["plan_efectivo"] = plan_eff
            item["days_left"] = days_left
            out.append(item)
        return jsonify({"ok": True, "users": out})

    d = request.get_json(silent=True) or {}
    u = re.sub(r"[^a-zA-Z0-9_.\-]", "", str(d.get("username") or "").strip()).lower()
    p = str(d.get("password") or "").strip()
    plan_req = str(d.get("plan") or "free").lower().strip()
    if plan_req not in ("free", "plus"):
        plan_req = "free"
    dias = int(d.get("dias") or 0)
    exp = (time.time() + dias * 86400) if (plan_req == "plus" and dias > 0) else 0.0
    notas = str(d.get("notas") or "").strip()[:120]
    if len(u) < 3 or len(p) < 4:
        return jsonify({"ok": False, "error": "Usuario (mín 3) y contraseña (mín 4) requeridos."}), 400
    with _auth_conn() as c:
        ex = c.execute("SELECT 1 FROM voz_users WHERE username = ?", (u,)).fetchone()
        if ex:
            c.execute(
                "UPDATE voz_users SET pass_hash = ?, allow_ia = 0, plan = ?, expires_at = ?, notas = ?, activo = 1 WHERE username = ?",
                (_hash_pass(p), plan_req, exp, notas, u),
            )
            c.execute("DELETE FROM voz_tokens WHERE username = ?", (u,))
        else:
            c.execute(
                "INSERT INTO voz_users (username, pass_hash, activo, allow_ia, plan, expires_at, notas, created_at) VALUES (?, ?, 1, 0, ?, ?, ?, ?)",
                (u, _hash_pass(p), plan_req, exp, notas, time.time()),
            )
    return jsonify({"ok": True})


@bp.route("/api/voz/admin/users/plan", methods=["POST"])
def api_voz_admin_plan():
    if not session.get("es_admin"):
        return jsonify({"ok": False, "error": "No autorizado"}), 403
    d = request.get_json(silent=True) or {}
    u = str(d.get("username") or "").strip().lower()
    plan = str(d.get("plan") or "free").lower().strip()
    if plan not in ("free", "plus"):
        plan = "free"
    dias = int(d.get("dias") or 0)
    with _auth_conn() as c:
        row = c.execute("SELECT expires_at FROM voz_users WHERE username = ?", (u,)).fetchone()
        if not row:
            return jsonify({"ok": False, "error": "Usuario no encontrado"}), 404
        ahora = time.time()
        if plan == "free":
            exp = 0.0
        elif dias > 0:
            base = max(ahora, float(row["expires_at"] or 0))
            exp = base + dias * 86400
        else:
            exp = 0.0
        c.execute("UPDATE voz_users SET plan = ?, expires_at = ? WHERE username = ?", (plan, exp, u))
    return jsonify({"ok": True, "plan": plan, "expires_at": exp})


@bp.route("/api/voz/admin/users/toggle", methods=["POST"])
def api_voz_admin_toggle():
    if not session.get("es_admin"):
        return jsonify({"ok": False, "error": "No autorizado"}), 403
    d = request.get_json(silent=True) or {}
    u = str(d.get("username") or "").strip().lower()
    activo = 1 if d.get("activo") else 0
    with _auth_conn() as c:
        c.execute("UPDATE voz_users SET activo = ? WHERE username = ?", (activo, u))
        if not activo:
            c.execute("DELETE FROM voz_tokens WHERE username = ?", (u,))
    if not activo:
        with _sess_lock:
            for k in [k for k, s in _sesiones.items() if s.cfg.get("owner") == u]:
                sess = _sesiones.pop(k, None)
                if sess:
                    sess.stop()
    return jsonify({"ok": True})


@bp.route("/api/voz/admin/users/dbl_beta", methods=["POST"])
def api_voz_admin_dbl_beta():
    if not session.get("es_admin"):
        return jsonify({"ok": False, "error": "No autorizado"}), 403
    d = request.get_json(silent=True) or {}
    u = str(d.get("username") or "").strip().lower()
    if not u:
        return jsonify({"ok": False, "error": "Usuario requerido"}), 400
    allow = 1 if d.get("allow_dbl_beta") else 0
    with _auth_conn() as c:
        c.execute("UPDATE voz_users SET allow_dbl_beta = ? WHERE username = ?", (allow, u))
    return jsonify({"ok": True, "allow_dbl_beta": bool(allow)})
def api_voz_admin_delete():
    if not session.get("es_admin"):
        return jsonify({"ok": False, "error": "No autorizado"}), 403
    d = request.get_json(silent=True) or {}
    u = str(d.get("username") or "").strip().lower()
    with _auth_conn() as c:
        c.execute("DELETE FROM voz_tokens WHERE username = ?", (u,))
        c.execute("DELETE FROM voz_users WHERE username = ?", (u,))
    with _sess_lock:
        for k in [k for k, s in _sesiones.items() if s.cfg.get("owner") == u]:
            sess = _sesiones.pop(k, None)
            if sess:
                sess.stop()
    return jsonify({"ok": True})


@bp.route("/api/voz/session/start", methods=["POST"])
def api_voz_start():
    d = request.get_json(silent=True) or {}
    user = _autenticar_voz(d)
    if not user:
        return jsonify({"ok": False, "error": "🔐 Inicia sesión con tu usuario y contraseña."}), 401
    tt = str(d.get("tiktok") or "").strip().lstrip("@")
    if not tt:
        return jsonify({"ok": False, "error": "Escribe tu usuario de TikTok."}), 400
    plan_activo = user.get("plan", "free")
    es_plus = (plan_activo == "plus")

    with _sess_lock:
        if user["username"] != "__admin__":
            for k in [k for k, s in _sesiones.items() if s.cfg.get("owner") == user["username"]]:
                old = _sesiones.pop(k, None)
                if old:
                    old.stop()
        if len(_sesiones) >= MAX_SESSIONS:
            return jsonify({"ok": False, "error": "Servidor lleno en este momento. Intenta en unos minutos."}), 429

    sid = secrets.token_hex(8)
    es_tioguz = (str(user["username"]).strip().lower() == "tioguz")
    cfg = {
        "owner": user["username"],
        "username": user["username"],
        "plan": plan_activo,
        "allow_ia": es_tioguz,
        "allow_music": bool(d.get("allow_music", True)),
        "tiktok": tt,
        "kick": "",
        "twitch": "",
        "voz": str(d.get("voz") or "es-MX-JorgeNeural"),
        "leer_comentarios": bool(d.get("leer_comentarios", True)),
        "leer_regalos": bool(d.get("leer_regalos", False)),
        "alertas_visuales": bool(d.get("alertas_visuales", True)),
        "leer_nombre": bool(d.get("leer_nombre", True)),
        "solo_fans": bool(d.get("solo_fans", False)) if es_plus else False,
        "solo_vips": bool(d.get("solo_vips", False)) if es_plus else False,
        "palabras_bloqueadas": str(d.get("palabras_bloqueadas") or ""),
        "usuarios_silenciados": str(d.get("usuarios_silenciados") or ""),
        "usuarios_vip": str(d.get("usuarios_vip") or "") if es_plus else "",
        "solo_usuarios": str(d.get("solo_usuarios") or "") if es_plus else "",
        "cooldown": max(0, min(60, int(d.get("cooldown", 5)))),
        "ia_cooldown": max(20, min(120, int(d.get("ia_cooldown") or 20))) if es_tioguz else 0,
    }
    sess = StreamSession(sid, cfg)
    prev_sessions = []
    with _sess_lock:
        for old_sid, old_sess in list(_sesiones.items()):
            if old_sess.cfg.get("username") == user["username"]:
                prev_sessions.append(_sesiones.pop(old_sid))
        _sesiones[sid] = sess
    for old_sess in prev_sessions:
        try:
            old_sess.stop()
        except Exception:
            pass
    sess.start()
    return jsonify({"ok": True, "sid": sid})


@bp.route("/api/voz/session/stop", methods=["POST"])
def api_voz_stop():
    d = request.get_json(silent=True) or {}
    if not _autenticar_voz(d):
        return jsonify({"ok": False, "error": "No autorizado"}), 401
    sid = str(d.get("sid") or "")
    with _sess_lock:
        sess = _sesiones.pop(sid, None)
    if sess:
        sess.stop()
    return jsonify({"ok": True})


@bp.route("/api/voz/session/mute", methods=["POST"])
def api_voz_mute():
    d = request.get_json(silent=True) or {}
    if not _autenticar_voz(d):
        return jsonify({"ok": False, "error": "No autorizado"}), 401
    sid = str(d.get("sid") or "")
    tok = str(d.get("token") or d.get("usuario") or "").strip()
    action = str(d.get("action") or "mute").strip().lower()
    with _sess_lock:
        sess = _sesiones.get(sid)
    if not sess:
        return jsonify({"ok": False, "error": "Sesión no activa"}), 404
    ok = sess.desilenciar(tok) if action == "unmute" else sess.silenciar(tok)
    return jsonify({"ok": ok})


@bp.route("/api/voz/session/filter", methods=["POST"])
def api_voz_filter():
    d = request.get_json(silent=True) or {}
    if not _autenticar_voz(d):
        return jsonify({"ok": False, "error": "No autorizado"}), 401
    sid = str(d.get("sid") or "")
    with _sess_lock:
        sess = _sesiones.get(sid)
    if not sess:
        return jsonify({"ok": False, "error": "Sesión no activa"}), 404
    es_plus = (sess.cfg.get("plan") == "plus")
    if es_plus:
        if "solo_fans" in d:
            sess.cfg["solo_fans"] = bool(d.get("solo_fans"))
        if "solo_vips" in d:
            sess.cfg["solo_vips"] = bool(d.get("solo_vips"))
        sess.actualizar_filtros(d.get("palabras_bloqueadas"), d.get("usuarios_silenciados"), d.get("usuarios_vip"), d.get("solo_usuarios"))
    else:
        sess.cfg["solo_fans"] = False
        sess.cfg["solo_vips"] = False
        sess.actualizar_filtros(d.get("palabras_bloqueadas"), d.get("usuarios_silenciados"), "", "")
    sess.push_event({"type": "log", "msg": "🛡️ Filtros y VIPs actualizados"})
    return jsonify({"ok": True})


@bp.route("/api/voz/session/live_cfg", methods=["POST"])
def api_voz_live_cfg():
    d = request.get_json(silent=True) or {}
    if not _autenticar_voz(d):
        return jsonify({"ok": False, "error": "No autorizado"}), 401
    sid = str(d.get("sid") or "")
    with _sess_lock:
        sess = _sesiones.get(sid)
    if not sess:
        return jsonify({"ok": False, "error": "Sesión no activa"}), 404
    if "comentarios" in d:
        sess.cfg["comentarios"] = bool(d.get("comentarios"))
    if "leer_regalos" in d:
        sess.cfg["leer_regalos"] = bool(d.get("leer_regalos"))
    if "alertas_visuales" in d:
        sess.cfg["alertas_visuales"] = bool(d.get("alertas_visuales"))
    if "allow_music" in d:
        sess.cfg["allow_music"] = bool(d.get("allow_music"))
    return jsonify({"ok": True})


@bp.route("/api/voz/session/vip", methods=["POST"])
def api_voz_vip():
    d = request.get_json(silent=True) or {}
    if not _autenticar_voz(d):
        return jsonify({"ok": False, "error": "No autorizado"}), 401
    sid = str(d.get("sid") or "")
    tok = str(d.get("token") or d.get("usuario") or "").strip()
    action = str(d.get("action") or "add").strip().lower()
    with _sess_lock:
        sess = _sesiones.get(sid)
    if not sess:
        return jsonify({"ok": False, "error": "Sesión no activa"}), 404
    ok = sess.quitar_vip(tok) if action == "remove" else sess.agregar_vip(tok)
    return jsonify({"ok": ok})


@bp.route("/api/voz/session/events/<sid>")
def api_voz_events(sid):
    if not _autenticar_voz():
        return jsonify({"ok": False, "error": "No autorizado"}), 401
    with _sess_lock:
        sess = _sesiones.get(sid)
    if not sess:
        return jsonify({"ok": False, "error": "Sesión terminada"}), 404
    sess.last_ping = time.time()
    out = []
    while not sess.events.empty():
        try:
            out.append(sess.events.get_nowait())
        except queue.Empty:
            break
    return jsonify({"ok": True, "running": sess.running, "events": out})


@bp.route("/api/voz/audio/<aid>.mp3")
def api_voz_audio(aid):
    with _audio_lock:
        item = _audios.get(aid)
    if not item:
        return ("", 404)
    return Response(item[0], mimetype="audio/mpeg")


@bp.route("/api/voz/music_stream/<mid>")
def api_voz_music_stream(mid):
    with _music_lock:
        item = _music_files.get(mid)
    if not item:
        return ("", 404)
    fpath, mime, _ = item
    if not Path(fpath).is_file():
        return ("", 404)
    return send_file(fpath, mimetype=mime, conditional=True)


@bp.route("/api/voz/music/test", methods=["POST"])
def api_voz_music_test():
    d = request.get_json(silent=True) or {}
    user = _autenticar_voz(d)
    if not user:
        return jsonify({"ok": False, "error": "No autorizado"}), 401
    query = str(d.get("query") or "").strip()[:100]
    if not query:
        return jsonify({"ok": False, "error": "Escribe el nombre de una canción."}), 400
    url, title = _buscar_audio_stream(query)
    if not url:
        return jsonify({"ok": False, "error": f"No se encontró audio para: {query}"}), 404
    fuente = "Servidor (caché)" if "/api/voz/music_stream/" in url else ("Audius" if "audius" in url else "Stream directo")
    return jsonify({"ok": True, "url": url, "title": title, "fuente": fuente})


@bp.route("/api/voz/tts/test", methods=["POST"])
def api_voz_tts_test():
    d = request.get_json(silent=True) or {}
    user = _autenticar_voz(d)
    if not user:
        return jsonify({"ok": False, "error": "No autorizado"}), 401
    texto = limpiar_texto(str(d.get("texto") or "Hola, así suena mi voz en tu directo"))[:120]
    if not texto:
        texto = "Hola, así suena mi voz en tu directo"
    voz = str(d.get("voz") or "es-MX-JorgeNeural").strip()
    if voz not in VOCES:
        voz = "es-MX-JorgeNeural"
    try:
        loop = asyncio.new_event_loop()
        try:
            mp3 = loop.run_until_complete(_tts_bytes(texto, voz))
        finally:
            loop.close()
        if not mp3 or len(mp3) < 100:
            return jsonify({"ok": False, "error": "No se pudo generar el audio."}), 500
        aid = guardar_audio(mp3)
        return jsonify({"ok": True, "url": f"/api/voz/audio/{aid}.mp3"})
    except Exception as ex:
        return jsonify({"ok": False, "error": str(ex)}), 500


@bp.route("/api/voz/app/error-report", methods=["POST"])
def api_voz_error_report():
    d = request.get_json(silent=True) or {}
    u = str(d.get("username") or "").strip()[:40]
    ver = str(d.get("app_version") or request.headers.get("X-App-Version") or "").strip()[:30]
    src = str(d.get("source") or "app").strip()[:40]
    msg = str(d.get("error_msg") or "").strip()[:240]
    det = str(d.get("details") or "").strip()[:400]
    if not msg:
        return jsonify({"ok": False}), 400
    ahora = time.time()
    with _auth_conn() as c:
        c.execute(
            "INSERT INTO voz_errors (username, app_version, source, error_msg, details, created_at) VALUES (?, ?, ?, ?, ?, ?)",
            (u, ver, src, msg, det, ahora),
        )
        c.execute("DELETE FROM voz_errors WHERE id NOT IN (SELECT id FROM voz_errors ORDER BY id DESC LIMIT 100)")

    wh = os.environ.get("ERROR_WEBHOOK_URL", "").strip()
    if wh.startswith("http"):
        def _send_wh():
            try:
                payload = json.dumps({
                    "content": f"🚨 **StreamVoz Error** | Usuario: `{u or 'sin_login'}` | v`{ver or '?'}` | `{src}`\n```{msg}```"
                }).encode("utf-8")
                req = urllib.request.Request(wh, data=payload, headers={"Content-Type": "application/json", "User-Agent": "StreamVoz/1.0"})
                urllib.request.urlopen(req, timeout=5).read()
            except Exception:
                pass
        threading.Thread(target=_send_wh, daemon=True).start()
    return jsonify({"ok": True})


@bp.route("/api/voz/admin/errors", methods=["GET", "DELETE"])
def api_voz_admin_errors():
    if not session.get("es_admin"):
        return jsonify({"ok": False, "error": "No autorizado"}), 403
    with _auth_conn() as c:
        if request.method == "DELETE":
            c.execute("DELETE FROM voz_errors")
            return jsonify({"ok": True})
        rows = c.execute(
            "SELECT id, username, app_version, source, error_msg, details, created_at FROM voz_errors ORDER BY id DESC LIMIT 80"
        ).fetchall()
    return jsonify({"ok": True, "errors": [dict(r) for r in rows]})


@bp.route("/api/voz/gifts/catalog")
def api_voz_gifts_catalog():
    p = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static", "tiktok_gifts.json")
    try:
        with open(p, "r", encoding="utf-8") as f:
            gifts = json.load(f)
        return jsonify({"ok": True, "gifts": gifts})
    except Exception:
        return jsonify({"ok": True, "gifts": []})


@bp.route("/streamvoz")
@bp.route("/descargar")
def streamvoz_promo_page():
    return render_template(
        "streamvoz_promo.html",
        version_code=int(os.environ.get("STREAMVOZ_APK_VERSION_CODE", "92")),
        version_name=os.environ.get("STREAMVOZ_APK_VERSION_NAME", "2.9.59"),
        notes=os.environ.get(
            "STREAMVOZ_APK_NOTES",
            "StreamVoz 2.9.59: Historial de novedades actualizado (Intro/Outro tactil, Boton Flotante Inteligente, Extensible) + seccion de Terminos y Privacidad.",
        ),
        apk_url=os.environ.get("STREAMVOZ_APK_URL", "/api/voz/app/download"),
    )


@bp.route("/api/voz/app/version")
def api_voz_app_version():
    return jsonify({
        "ok": True,
        "versionCode": int(os.environ.get("STREAMVOZ_APK_VERSION_CODE", "92")),
        "versionName": os.environ.get("STREAMVOZ_APK_VERSION_NAME", "2.9.59"),
        "force": os.environ.get("STREAMVOZ_APK_FORCE", "0") == "1",
        "notes": os.environ.get(
            "STREAMVOZ_APK_NOTES",
            "StreamVoz 2.9.59: Novedades actualizadas (Intro/Outro tactil, Boton Flotante Inteligente, Extensible) + Terminos y Privacidad para usuarios nuevos.",
        ),
        "apk_url": os.environ.get("STREAMVOZ_APK_URL", "/api/voz/app/download"),
    })


@bp.route("/api/voz/app/download")
def api_voz_app_download():
    ext_url = os.environ.get("STREAMVOZ_APK_URL", "").strip()
    if ext_url.startswith("http"):
        return redirect(ext_url)
    apk_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static", "StreamVoz-Beta.apk")
    if os.path.isfile(apk_path):
        return send_file(
            apk_path,
            mimetype="application/vnd.android.package-archive",
            as_attachment=True,
            download_name="StreamVoz-Beta.apk",
        )
    return jsonify({"ok": False, "error": "APK no disponible aún en el servidor."}), 404


_PRO_TUNNEL_SECRET = os.environ.get("PRO_TUNNEL_SECRET", "dygetto-pro-137")
_pro_tunnel_cache = {"url": "", "ts": 0.0}


@bp.route("/api/pro/tunnel", methods=["GET", "POST"])
def api_pro_tunnel():
    d = request.get_json(silent=True) or {}
    sec = str(request.headers.get("X-Pro-Secret") or request.args.get("secret") or d.get("secret") or "").strip()
    if not hmac.compare_digest(sec, _PRO_TUNNEL_SECRET):
        return jsonify({"ok": False, "error": "No autorizado"}), 403
    if request.method == "POST":
        url = str(d.get("url") or "").strip().rstrip("/")
        if not url.startswith("https://"):
            return jsonify({"ok": False, "error": "URL inválida"}), 400
        _pro_tunnel_cache["url"] = url
        _pro_tunnel_cache["ts"] = time.time()
        with _auth_conn() as c:
            c.execute(
                "CREATE TABLE IF NOT EXISTS pro_kv (k TEXT PRIMARY KEY, v TEXT NOT NULL, ts REAL NOT NULL)"
            )
            c.execute(
                "INSERT OR REPLACE INTO pro_kv (k, v, ts) VALUES ('tunnel_url', ?, ?)",
                (url, _pro_tunnel_cache["ts"]),
            )
        return jsonify({"ok": True, "url": url})

    url = _pro_tunnel_cache["url"]
    ts = _pro_tunnel_cache["ts"]
    if not url:
        try:
            with _auth_conn() as c:
                c.execute(
                    "CREATE TABLE IF NOT EXISTS pro_kv (k TEXT PRIMARY KEY, v TEXT NOT NULL, ts REAL NOT NULL)"
                )
                row = c.execute("SELECT v, ts FROM pro_kv WHERE k = 'tunnel_url'").fetchone()
                if row:
                    url, ts = row["v"], row["ts"]
                    _pro_tunnel_cache["url"] = url
                    _pro_tunnel_cache["ts"] = ts
        except Exception:
            pass
    return jsonify({
        "ok": bool(url),
        "url": url,
        "chat_url": (url + "/chat") if url else "",
        "prism_url": (url + "/prism") if url else "",
        "ts": ts,
    })
