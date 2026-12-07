"""StreamVoz Beta — Blueprint ligero Multi-Stream TTS en la nube (1 sola página /voz)."""
import asyncio
import json
import os
import queue
import re
import secrets
import threading
import time
import unicodedata
import urllib.request

import edge_tts
import websockets
from flask import Blueprint, Response, jsonify, render_template, request

try:
    from TikTokLive import TikTokLiveClient
    from TikTokLive.events import CommentEvent, GiftEvent
    TIKTOK_OK = True
except Exception:
    TIKTOK_OK = False

bp = Blueprint("voz_beta", __name__)

_EMOJI_RE = re.compile(
    "["
    "\U0001F300-\U0001F9FF"
    "\U0001FA00-\U0001FAFF"
    "\U00002600-\U000027BF"
    "\U0000FE00-\U0000FE0F"
    "\U0000200D"
    "]+",
    flags=re.UNICODE,
)
_KICK_EMOTE_RE = re.compile(r"\[(?:emote|emoji):[^\]]+\]", re.IGNORECASE)
_SHORTCODE_RE = re.compile(r":[a-zA-Z0-9_\-]{2,32}:")
_URL_RE = re.compile(r"https?://\S+|www\.\S+", re.IGNORECASE)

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
}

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
    t = _EMOJI_RE.sub(" ", t)
    return " ".join(t.split()).strip()


def es_groseria(texto):
    if not texto:
        return False
    norm = unicodedata.normalize("NFKD", str(texto).lower())
    norm = "".join(c for c in norm if not unicodedata.combining(c)).translate(_LEET)
    tokens = re.findall(r"[a-z0-9]+", norm)
    compacto = "".join(tokens)
    for m in _GROSERIAS:
        if len(m) <= 3:
            if m in tokens:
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


async def _tts_bytes(texto, voz, pitch="+0Hz", rate="+0%"):
    comm = edge_tts.Communicate(texto, voz, pitch=pitch, rate=rate)
    chunks = []
    async for chunk in comm.stream():
        if chunk["type"] == "audio":
            chunks.append(chunk["data"])
    return b"".join(chunks)


_sess_lock = threading.Lock()
_sesiones = {}
IDLE_TIMEOUT_SEC = 180


class StreamSession:
    def __init__(self, sid, cfg):
        self.sid = sid
        self.cfg = cfg
        self.running = True
        self.last_ping = time.time()
        self.events = queue.Queue(maxsize=40)
        self.tts_q = queue.Queue(maxsize=25)
        self.user_cd = {}
        self._warned_no_fish_key = False

    def push_event(self, ev):
        try:
            if self.events.full():
                self.events.get_nowait()
            self.events.put_nowait(ev)
        except Exception:
            pass

    def encolar_tts(self, tipo, usuario, texto_hablar, texto_log):
        if not self.running:
            return
        if es_groseria(usuario) or es_groseria(texto_hablar):
            self.push_event({"type": "log", "msg": f"🛡️ Omitido por filtro: {usuario}"})
            return
        ahora = time.time()
        cd = int(self.cfg.get("cooldown", 5))
        if tipo == "comentario" and cd > 0:
            if ahora - self.user_cd.get(usuario.lower(), 0) < cd:
                return
            self.user_cd[usuario.lower()] = ahora
        try:
            if not self.tts_q.full():
                self.tts_q.put_nowait((tipo, usuario, texto_hablar, texto_log))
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
                tipo, usuario, texto_hablar, texto_log = self.tts_q.get(timeout=1.5)
            except queue.Empty:
                continue
            try:
                if tipo == "regalo":
                    voz = "fish:goku"
                else:
                    voz = self.cfg.get("voz", "es-MX-JorgeNeural")
                    if voz not in VOCES:
                        voz = "es-MX-JorgeNeural"
                mp3 = None
                if voz in FISH_VOICES:
                    fcfg = FISH_VOICES[voz]
                    api_key = _get_fish_api_key()
                    if api_key and fcfg["model_id"]:
                        try:
                            mp3 = _fish_audio_tts(texto_hablar, fcfg["model_id"], api_key)
                        except Exception as ferr:
                            code = getattr(ferr, "code", None)
                            detalle = f"HTTP {code}" if code else type(ferr).__name__
                            self.push_event({"type": "log", "msg": f"⚠️ Fish Audio ({detalle}) falló, usando voz de respaldo."})
                    elif not self._warned_no_fish_key:
                        self._warned_no_fish_key = True
                        self.push_event({"type": "log", "msg": "⚠️ Falta FISH_AUDIO_API_KEY en el servidor; usando voz de respaldo."})
                    if not mp3:
                        mp3 = loop.run_until_complete(asyncio.wait_for(_tts_bytes(texto_hablar, fcfg["fallback"], fcfg["pitch"], fcfg["rate"]), timeout=15))
                else:
                    mp3 = loop.run_until_complete(asyncio.wait_for(_tts_bytes(texto_hablar, voz), timeout=15))
                if mp3:
                    aid = guardar_audio(mp3)
                    self.push_event({
                        "type": "audio",
                        "url": f"/api/voz/audio/{aid}.mp3",
                        "kind": tipo,
                        "user": usuario,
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
        u = getattr(ev, "user", None)
        if not u:
            return False
        fc = getattr(u, "fans_club", None)
        if fc and getattr(fc, "data", None) and (getattr(fc.data, "level", 0) or 0) > 0:
            return True
        for b in (getattr(u, "badge_list", None) or []):
            txt = str(getattr(b, "text", "") or "").lower()
            if "fan" in txt or "club" in txt or "equipo" in txt:
                return True
        sub = getattr(u, "subscribe_info", None)
        if sub and getattr(sub, "is_member", False):
            return True
        return False

    def _run_tiktok(self):
        user = self.cfg["tiktok"].lstrip("@").strip()
        self.push_event({"type": "log", "msg": f"🎵 Conectando a TikTok @{user}..."})
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        try:
            while self.running:
                try:
                    client = TikTokLiveClient(unique_id=f"@{user}")

                    @client.on(CommentEvent)
                    async def _on_c(ev):
                        if not self.running or not self.cfg.get("leer_comentarios", True):
                            return
                        if self.cfg.get("solo_fans", False) and not self._es_club_fans_tiktok(ev):
                            return
                        u = getattr(ev.user, "nickname", None) or getattr(ev.user, "unique_id", "Alguien")
                        txt = limpiar_texto(getattr(ev, "comment", ""))[:120]
                        if txt:
                            self.encolar_tts("comentario", u, self._frase_comentario(u, txt), f"🎵 {u}: {txt}")

                    @client.on(GiftEvent)
                    async def _on_g(ev):
                        if not self.running or not self.cfg.get("leer_regalos", True):
                            return
                        g = getattr(ev, "gift", None)
                        streakable = bool(getattr(g, "streakable", False))
                        repeat_end = bool(getattr(ev, "repeat_end", True))
                        if streakable and not repeat_end:
                            return
                        u = getattr(ev.user, "nickname", None) or getattr(ev.user, "unique_id", "Alguien")
                        u_clean = limpiar_texto(u)[:30]
                        nom_g = limpiar_texto(getattr(g, "name", "regalo"))
                        if u_clean:
                            self.encolar_tts("regalo", u_clean, f"Gracias por ese regalo, {u_clean}!", f"🎁 {u_clean} envió {nom_g}")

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
                        self.push_event({"type": "log", "msg": f"🔄 TikTok reconectando ({type(e).__name__})..."})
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
                            if self.cfg.get("solo_fans", False):
                                badges = sender.get("identity", {}).get("badges", []) if isinstance(sender.get("identity"), dict) else []
                                es_miembro = any(str(b.get("type", "")).lower() in ("subscriber", "founder", "vip", "moderator", "broadcaster") for b in badges if isinstance(b, dict))
                                if not es_miembro:
                                    continue
                            u = sender.get("username", "Alguien")
                            txt = limpiar_texto(ev_data.get("content", ""))[:120]
                            if txt:
                                self.encolar_tts("comentario", u, self._frase_comentario(u, txt), f"🟢 {u}: {txt}")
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
                            if self.cfg.get("solo_fans", False):
                                mb = re.search(r"badges=([^;]*)", line)
                                bstr = (mb.group(1) if mb else "").lower()
                                if not any(k in bstr for k in ("subscriber", "founder", "vip", "moderator", "broadcaster")):
                                    continue
                            m = re.search(r"display-name=([^;]*)", line)
                            u = (m.group(1) if m and m.group(1) else line.split("!", 1)[0].lstrip(":@"))
                            txt = limpiar_texto(line.split(" PRIVMSG ", 1)[1].split(" :", 1)[-1])[:120]
                            if txt:
                                self.encolar_tts("comentario", u, self._frase_comentario(u, txt), f"🟣 {u}: {txt}")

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
    return render_template("voz.html", voces=VOCES, tester=tester or "default")


@bp.route("/api/voz/session/start", methods=["POST"])
def api_voz_start():
    d = request.get_json(silent=True) or {}
    tt = str(d.get("tiktok") or "").strip().lstrip("@")
    kk = str(d.get("kick") or "").strip().lstrip("@")
    tw = str(d.get("twitch") or "").strip().lstrip("@")
    if not (tt or kk or tw):
        return jsonify({"ok": False, "error": "Escribe al menos un canal (TikTok, Kick o Twitch)."}), 400

    sid = secrets.token_hex(8)
    cfg = {
        "tiktok": tt,
        "kick": kk,
        "twitch": tw,
        "voz": str(d.get("voz") or "es-MX-JorgeNeural"),
        "leer_comentarios": bool(d.get("leer_comentarios", True)),
        "leer_regalos": bool(d.get("leer_regalos", True)),
        "leer_nombre": bool(d.get("leer_nombre", True)),
        "solo_fans": bool(d.get("solo_fans", False)),
        "cooldown": max(0, min(60, int(d.get("cooldown", 5)))),
    }
    sess = StreamSession(sid, cfg)
    with _sess_lock:
        _sesiones[sid] = sess
    sess.start()
    return jsonify({"ok": True, "sid": sid})


@bp.route("/api/voz/session/stop", methods=["POST"])
def api_voz_stop():
    d = request.get_json(silent=True) or {}
    sid = str(d.get("sid") or "")
    with _sess_lock:
        sess = _sesiones.pop(sid, None)
    if sess:
        sess.stop()
    return jsonify({"ok": True})


@bp.route("/api/voz/session/events/<sid>")
def api_voz_events(sid):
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
