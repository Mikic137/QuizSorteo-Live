"""Prototipo de Quiz en Vivo para Sorteo (ej. Cuenta Dragon Ball Legends).

- Vista pública (/): el participante escribe su @usuario de TikTok (se recuerda),
  responde las preguntas en vivo y el servidor mide el tiempo exacto en ms.
- Panel privado (/admin): protegido con PIN. Permite crear/editar el quiz y preguntas,
  controlar qué pregunta está abierta y ver en privado al ganador y tiempos exactos.
- Diseñado para 70+ participantes simultáneos (SQLite WAL + caché en memoria para lectura).
"""
import hmac
import json
import os
import sqlite3
import threading
import time
from pathlib import Path

from flask import Flask, abort, jsonify, redirect, render_template, request, session, url_for

BASE_DIR = Path(__file__).parent
DB_PATH = Path(os.environ.get("QUIZ_DB_PATH", str(BASE_DIR / "quiz_sorteo.db")))
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD") or os.environ.get("ADMIN_PIN") or "DygettoQuiz#2026!"
ADMIN_SLUG = os.environ.get("ADMIN_PATH", "acceso-anfitrion-9x4k").strip().strip("/")
if not ADMIN_SLUG or ADMIN_SLUG == "admin":
    ADMIN_SLUG = "acceso-anfitrion-9x4k"

app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY", "dbl-quiz-sorteo-secret-2026")
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"

import voz_beta
app.register_blueprint(voz_beta.bp)

_lock = threading.Lock()
_intentos_login = {}  # ip -> {"fails": int, "until": float}
MAX_INTENTOS_LOGIN = 5
BLOQUEO_SEG = 900  # 15 minutos


def _conn():
    c = sqlite3.connect(str(DB_PATH), timeout=15, check_same_thread=False)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL;")
    c.execute("PRAGMA synchronous=NORMAL;")
    return c


def init_db():
    with _conn() as c:
        c.executescript(
            """
            CREATE TABLE IF NOT EXISTS quiz_config (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                titulo TEXT NOT NULL,
                premio TEXT NOT NULL,
                estado TEXT NOT NULL DEFAULT 'esperando',
                pregunta_actual INTEGER NOT NULL DEFAULT 0,
                pregunta_abierta INTEGER NOT NULL DEFAULT 0,
                abierta_ts REAL NOT NULL DEFAULT 0,
                preguntas_json TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS respuestas (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                tiktok_user TEXT NOT NULL,
                pregunta_idx INTEGER NOT NULL,
                opcion_idx INTEGER NOT NULL,
                es_correcta INTEGER NOT NULL,
                tiempo_ms INTEGER NOT NULL,
                creado_ts REAL NOT NULL,
                UNIQUE(tiktok_user, pregunta_idx)
            );

            CREATE INDEX IF NOT EXISTS idx_resp_preg ON respuestas(pregunta_idx, es_correcta, tiempo_ms);
            """
        )
        row = c.execute("SELECT id FROM quiz_config WHERE id = 1").fetchone()
        if not row:
            preguntas_demo = [
                {
                    "texto": "¿Qué personaje protagonizó el primer Ultra Summon gratuito en Dragon Ball Legends?",
                    "opciones": [
                        "Goku Super Saiyajin (Namek)",
                        "Vegeta Scouter",
                        "Gohan SSJ2",
                        "Vegito Blue",
                    ],
                    "correcta": 0,
                },
                {
                    "texto": "¿Cuál es la rareza más alta de personajes en Dragon Ball Legends?",
                    "opciones": ["Sparking", "Legends Limited", "Ultra", "Hero"],
                    "correcta": 2,
                },
                {
                    "texto": "¿Qué elemento tiene ventaja sobre el color MORADO (PUR)?",
                    "opciones": ["Rojo (RED)", "Amarillo (YEL)", "Azul (BLU)", "Verde (GRN)"],
                    "correcta": 1,
                },
            ]
            c.execute(
                """
                INSERT INTO quiz_config
                    (id, titulo, premio, estado, pregunta_actual, pregunta_abierta, abierta_ts, preguntas_json)
                VALUES (1, ?, ?, 'esperando', 0, 0, 0, ?)
                """,
                (
                    "Sorteo Cuenta Dragon Ball Legends",
                    "Cuenta DBL con Ultras & LFs",
                    json.dumps(preguntas_demo, ensure_ascii=False),
                ),
            )
        c.commit()


init_db()


def _cargar_quiz():
    with _conn() as c:
        row = c.execute("SELECT * FROM quiz_config WHERE id = 1").fetchone()
        preguntas = json.loads(row["preguntas_json"])
        return {
            "titulo": row["titulo"],
            "premio": row["premio"],
            "estado": row["estado"],
            "pregunta_actual": int(row["pregunta_actual"]),
            "pregunta_abierta": bool(row["pregunta_abierta"]),
            "abierta_ts": float(row["abierta_ts"]),
            "preguntas": preguntas,
        }


# Caché ligero en memoria para soportar 70+ usuarios haciendo polling sin tocar disco
_cache_quiz = _cargar_quiz()


def _refrescar_cache():
    global _cache_quiz
    q = _cargar_quiz()
    with _lock:
        _cache_quiz = q
    return q


def _obtener_cache():
    with _lock:
        return dict(_cache_quiz)


def _normalizar_tiktok(u):
    u = str(u or "").strip().lower()
    if u.startswith("@"):
        u = u[1:]
    u = "".join(ch for ch in u if ch.isalnum() or ch in "._")
    return u[:32]


def _es_admin():
    return bool(session.get("es_admin"))


# ---------------- RUTAS PÚBLICAS ----------------
@app.route("/")
def index():
    return render_template("public.html")


@app.route("/qr")
def qr_page():
    q = _obtener_cache()
    return render_template("qr.html", titulo=q["titulo"], premio=q["premio"])


@app.route("/api/quiz/estado")
def api_estado_publico():
    q = _obtener_cache()
    tiktok = _normalizar_tiktok(request.args.get("tiktok", ""))
    preguntas = q["preguntas"]
    idx = q["pregunta_actual"]
    preg_actual = None
    ya_respondio = False
    mi_respuesta = None

    if q["estado"] == "activo" and 0 <= idx < len(preguntas):
        p = preguntas[idx]
        preg_actual = {
            "idx": idx,
            "total": len(preguntas),
            "texto": p["texto"],
            "opciones": p["opciones"],
            "abierta": q["pregunta_abierta"],
        }
        if tiktok:
            with _conn() as c:
                r = c.execute(
                    "SELECT opcion_idx, es_correcta, tiempo_ms FROM respuestas WHERE tiktok_user = ? AND pregunta_idx = ?",
                    (tiktok, idx),
                ).fetchone()
                if r:
                    ya_respondio = True
                    mi_respuesta = {
                        "opcion_idx": r["opcion_idx"],
                        "es_correcta": bool(r["es_correcta"]),
                        "tiempo_ms": r["tiempo_ms"],
                    }

    return jsonify(
        {
            "titulo": q["titulo"],
            "premio": q["premio"],
            "estado": q["estado"],
            "total_preguntas": len(preguntas),
            "pregunta": preg_actual,
            "ya_respondio": ya_respondio,
            "mi_respuesta": mi_respuesta,
        }
    )


@app.route("/api/quiz/responder", methods=["POST"])
def api_responder():
    ahora = time.time()
    data = request.get_json(silent=True) or {}
    tiktok = _normalizar_tiktok(data.get("tiktok"))
    if not tiktok or len(tiktok) < 2:
        return jsonify({"ok": False, "error": "Escribe tu usuario válido de TikTok."}), 400

    try:
        preg_idx = int(data.get("pregunta_idx"))
        opcion_idx = int(data.get("opcion_idx"))
    except (TypeError, ValueError):
        return jsonify({"ok": False, "error": "Datos de respuesta inválidos."}), 400

    q = _obtener_cache()
    if q["estado"] != "activo" or not q["pregunta_abierta"]:
        return jsonify({"ok": False, "error": "La pregunta ya está cerrada."}), 400
    if preg_idx != q["pregunta_actual"]:
        return jsonify({"ok": False, "error": "Esta pregunta ya cambió."}), 400
    if not (0 <= preg_idx < len(q["preguntas"])):
        return jsonify({"ok": False, "error": "Pregunta no encontrada."}), 400

    preg = q["preguntas"][preg_idx]
    if not (0 <= opcion_idx < len(preg["opciones"])):
        return jsonify({"ok": False, "error": "Opción inválida."}), 400

    tiempo_ms = max(50, int(round((ahora - q["abierta_ts"]) * 1000)))
    es_correcta = 1 if opcion_idx == int(preg["correcta"]) else 0

    try:
        with _conn() as c:
            c.execute(
                """
                INSERT INTO respuestas (tiktok_user, pregunta_idx, opcion_idx, es_correcta, tiempo_ms, creado_ts)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (tiktok, preg_idx, opcion_idx, es_correcta, tiempo_ms, ahora),
            )
            c.commit()
    except sqlite3.IntegrityError:
        return jsonify({"ok": False, "error": "Ya respondiste esta pregunta."}), 409

    return jsonify(
        {
            "ok": True,
            "es_correcta": bool(es_correcta),
            "tiempo_ms": tiempo_ms,
        }
    )


# ---------------- PANEL PRIVADO ADMIN (RUTA SECRETA + CONTRASEÑA + ANTI FUERZA BRUTA) ----------------
@app.route("/admin", methods=["GET", "POST"])
def admin_bloqueado():
    abort(404)


@app.route(f"/{ADMIN_SLUG}", methods=["GET", "POST"])
def admin_panel():
    ip = (request.headers.get("X-Forwarded-For") or request.remote_addr or "0.0.0.0").split(",")[0].strip()
    ahora = time.time()
    error = ""

    with _lock:
        reg = _intentos_login.get(ip)
        if reg and reg["until"] > ahora:
            rest = int((reg["until"] - ahora) / 60) + 1
            return render_template(
                "admin.html",
                autenticado=False,
                error=f"Demasiados intentos fallidos. Espera {rest} min.",
                admin_path=f"/{ADMIN_SLUG}",
            ), 429

    if request.method == "POST":
        pwd = str(request.form.get("password", ""))
        if hmac.compare_digest(pwd.encode("utf-8"), ADMIN_PASSWORD.encode("utf-8")):
            with _lock:
                _intentos_login.pop(ip, None)
            session["es_admin"] = True
            return redirect(url_for("admin_panel"))
        with _lock:
            reg = _intentos_login.setdefault(ip, {"fails": 0, "until": 0.0})
            reg["fails"] += 1
            if reg["fails"] >= MAX_INTENTOS_LOGIN:
                reg["until"] = ahora + BLOQUEO_SEG
                reg["fails"] = 0
        error = "Contraseña incorrecta."

    if not _es_admin():
        return render_template("admin.html", autenticado=False, error=error, admin_path=f"/{ADMIN_SLUG}", voces={})
    return render_template("admin.html", autenticado=True, error="", admin_path=f"/{ADMIN_SLUG}", voces=voz_beta.VOCES)


@app.route(f"/{ADMIN_SLUG}/logout")
def admin_logout():
    session.pop("es_admin", None)
    return redirect(url_for("admin_panel"))


@app.route("/api/admin/datos")
def api_admin_datos():
    if not _es_admin():
        return jsonify({"ok": False, "error": "No autorizado"}), 403

    q = _cargar_quiz()
    with _conn() as c:
        rows = c.execute(
            "SELECT tiktok_user, pregunta_idx, opcion_idx, es_correcta, tiempo_ms FROM respuestas ORDER BY creado_ts ASC"
        ).fetchall()

    # Calcular ranking global: más aciertos primero; en empate, menor tiempo total en aciertos (o total)
    acum = {}
    resp_actual = []
    idx_actual = q["pregunta_actual"]
    participantes_set = set()

    for r in rows:
        u = r["tiktok_user"]
        participantes_set.add(u)
        if u not in acum:
            acum[u] = {"tiktok": u, "aciertos": 0, "respondidas": 0, "tiempo_aciertos_ms": 0}
        acum[u]["respondidas"] += 1
        if r["es_correcta"]:
            acum[u]["aciertos"] += 1
            acum[u]["tiempo_aciertos_ms"] += int(r["tiempo_ms"])
        if int(r["pregunta_idx"]) == idx_actual:
            resp_actual.append(
                {
                    "tiktok": u,
                    "opcion_idx": int(r["opcion_idx"]),
                    "es_correcta": bool(r["es_correcta"]),
                    "tiempo_ms": int(r["tiempo_ms"]),
                }
            )

    ranking = sorted(
        acum.values(),
        key=lambda x: (-x["aciertos"], x["tiempo_aciertos_ms"] if x["aciertos"] > 0 else 10**9, -x["respondidas"]),
    )
    resp_actual.sort(key=lambda x: (not x["es_correcta"], x["tiempo_ms"]))

    return jsonify(
        {
            "ok": True,
            "quiz": q,
            "total_participantes": len(participantes_set),
            "ranking": ranking,
            "respuestas_pregunta_actual": resp_actual,
        }
    )


@app.route("/api/admin/guardar_quiz", methods=["POST"])
def api_admin_guardar_quiz():
    if not _es_admin():
        return jsonify({"ok": False, "error": "No autorizado"}), 403
    d = request.get_json(silent=True) or {}
    titulo = str(d.get("titulo") or "Sorteo Dragon Ball Legends").strip()[:120]
    premio = str(d.get("premio") or "Cuenta DBL").strip()[:120]
    preguntas_in = d.get("preguntas") or []
    limpias = []
    for p in preguntas_in:
        texto = str(p.get("texto") or "").strip()
        opciones = [str(o or "").strip() for o in (p.get("opciones") or [])][:4]
        while len(opciones) < 4:
            opciones.append(f"Opción {len(opciones) + 1}")
        correcta = max(0, min(3, int(p.get("correcta") or 0)))
        if texto:
            limpias.append({"texto": texto, "opciones": opciones, "correcta": correcta})
    if not limpias:
        return jsonify({"ok": False, "error": "Agrega al menos una pregunta."}), 400

    with _conn() as c:
        c.execute(
            "UPDATE quiz_config SET titulo = ?, premio = ?, preguntas_json = ? WHERE id = 1",
            (titulo, premio, json.dumps(limpias, ensure_ascii=False)),
        )
        c.commit()
    q = _refrescar_cache()
    return jsonify({"ok": True, "quiz": q})


@app.route("/api/admin/control", methods=["POST"])
def api_admin_control():
    if not _es_admin():
        return jsonify({"ok": False, "error": "No autorizado"}), 403
    d = request.get_json(silent=True) or {}
    accion = d.get("accion")
    q = _cargar_quiz()
    total_p = len(q["preguntas"])

    with _conn() as c:
        if accion == "abrir":
            idx = max(0, min(total_p - 1, int(d.get("pregunta_idx", q["pregunta_actual"]))))
            c.execute(
                "UPDATE quiz_config SET estado = 'activo', pregunta_actual = ?, pregunta_abierta = 1, abierta_ts = ? WHERE id = 1",
                (idx, time.time()),
            )
        elif accion == "cerrar":
            c.execute("UPDATE quiz_config SET pregunta_abierta = 0 WHERE id = 1")
        elif accion == "siguiente":
            nxt = q["pregunta_actual"] + 1
            if nxt >= total_p:
                c.execute("UPDATE quiz_config SET estado = 'finalizado', pregunta_abierta = 0 WHERE id = 1")
            else:
                c.execute(
                    "UPDATE quiz_config SET estado = 'activo', pregunta_actual = ?, pregunta_abierta = 1, abierta_ts = ? WHERE id = 1",
                    (nxt, time.time()),
                )
        elif accion == "finalizar":
            c.execute("UPDATE quiz_config SET estado = 'finalizado', pregunta_abierta = 0 WHERE id = 1")
        elif accion == "reiniciar":
            c.execute("DELETE FROM respuestas")
            c.execute(
                "UPDATE quiz_config SET estado = 'esperando', pregunta_actual = 0, pregunta_abierta = 0, abierta_ts = 0 WHERE id = 1"
            )
        c.commit()

    return jsonify({"ok": True, "quiz": _refrescar_cache()})


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5055))
    app.run(host="0.0.0.0", port=port, debug=False)
