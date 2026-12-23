"""API de Ingestão (Producer). Não converte nada: grava, registra, publica e responde.

Roda em várias instâncias atrás do HAProxy. Ela não guarda estado próprio (tudo fica no
Postgres, no MinIO e no RabbitMQ), então qualquer instância atende qualquer requisição.
"""
import html
import mimetypes
import re
import socket
import threading
import uuid
import zlib
from datetime import datetime, timezone

from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import HTMLResponse

from common import db, mq, storage
from common.config import BUCKET_UPLOADS, MINIO_ENDPOINT, env
from common.formats import PRIORITY, SOURCES, TARGETS, detect_type, normalize

app = FastAPI(title="Conversor de Mídia - API de Ingestão")
s3 = storage.client()
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

# ---- identidade da instância (vem do ambiente, nunca fixa no código) ----
HOSTNAME = socket.gethostname()
PALETTE = ["#1d4ed8", "#15803d", "#c2410c", "#7e22ce", "#be123c", "#0f766e"]


def color_for(instance_id: str) -> str:
    """Cor padrão derivada do id, para quando INSTANCE_COLOR não for definida."""
    return PALETTE[zlib.crc32(instance_id.encode()) % len(PALETTE)]


INSTANCE_ID = env("INSTANCE_ID") or HOSTNAME
INSTANCE_COLOR = env("INSTANCE_COLOR") or color_for(INSTANCE_ID)

# contador em memória, de propósito: cada instância tem o seu (ver README, "sessões")
_served = 0
_served_lock = threading.Lock()


@app.middleware("http")
async def served_by(request: Request, call_next):
    """Toda resposta diz qual instância a atendeu (verificável com curl -I)."""
    global _served
    with _served_lock:
        _served += 1
    response = await call_next(request)
    response.headers["X-Served-By"] = INSTANCE_ID
    return response


def to_dict(j: dict) -> dict:
    iso = lambda d: d.isoformat() if d else None
    return {
        "jobId": j["id"], "originalName": j["original_name"], "status": j["status"],
        "sourceType": j["source_type"], "sourceFormat": j["source_format"],
        "targetFormat": j["target_format"], "attempt": j["attempt"],
        "resultUrl": j["result_url"], "error": j["error"],
        "createdAt": iso(j["created_at"]), "finishedAt": iso(j["finished_at"]),
    }


@app.on_event("startup")
def startup():
    db.get_pool()
    storage.ensure_buckets(s3)


@app.api_route("/api/health", methods=["GET", "HEAD"])   # HEAD: curl -I
def health():
    """Consultada pelo HAProxy a cada 2 s para tirar do rodízio instâncias fora do ar."""
    return {"ok": True, "instance": INSTANCE_ID}


@app.api_route("/api/instancia", methods=["GET", "HEAD"], response_class=HTMLResponse)
def instancia():
    """Página de demonstração do balanceamento: uma requisição por recarga, então o
    rodízio do round-robin aparece limpo (a página do conversor faz várias chamadas)."""
    now = datetime.now().strftime("%H:%M:%S")
    e = html.escape
    page = f"""<!DOCTYPE html>
<html lang="pt-BR"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<link rel="icon" href="data:,"><title>Respondido por {e(INSTANCE_ID)}</title>
<style>
  body {{ margin: 0; min-height: 100vh; display: grid; place-items: center; background: {e(INSTANCE_COLOR)};
         color: #fff; font: 18px/1.5 system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; }}
  main {{ text-align: center; padding: 24px; }}
  p.label {{ margin: 0; font-size: 1.2rem; opacity: .85; }}
  h1 {{ margin: 0 0 24px; font-size: clamp(3rem, 12vw, 7rem); letter-spacing: -0.03em; }}
  dl {{ display: inline-grid; grid-template-columns: auto auto; gap: 6px 16px; text-align: left; margin: 0; }}
  dt {{ opacity: .8; }} dd {{ margin: 0; font-weight: 600; font-variant-numeric: tabular-nums; }}
  a {{ color: #fff; }}
</style></head>
<body><main>
  <p class="label">Respondido por</p>
  <h1>{e(INSTANCE_ID)}</h1>
  <dl>
    <dt>Hostname (container)</dt><dd>{e(HOSTNAME)}</dd>
    <dt>Horário da resposta</dt><dd>{now}</dd>
    <dt>Requisições atendidas por esta instância</dt><dd>{_served}</dd>
  </dl>
  <p><a href="/">Abrir o conversor</a></p>
</main></body></html>"""
    return HTMLResponse(page, headers={"Cache-Control": "no-store"})


@app.get("/api/formats")
def formats():
    return {"sources": {k: sorted(v) for k, v in SOURCES.items()},
            "targets": {k: sorted(v) for k, v in TARGETS.items()}}


@app.post("/api/jobs", status_code=202)
def create_job(file: UploadFile = File(...), targetFormat: str = Form(...), email: str = Form(...)):
    # 1) validação
    if "." not in (file.filename or ""):
        raise HTTPException(400, "Arquivo sem extensão.")
    ext = normalize(file.filename.rsplit(".", 1)[-1])
    media_type = detect_type(ext)
    if not media_type:
        raise HTTPException(400, f"Formato de origem '.{ext}' não suportado.")
    target = normalize(targetFormat)
    if target not in TARGETS[media_type] or target == ext:
        raise HTTPException(400, f"Não é possível converter {ext} para {target}.")
    if not EMAIL_RE.match(email):
        raise HTTPException(400, "E-mail inválido.")

    job_id = str(uuid.uuid4())
    key = f"{job_id}.{ext}"

    # 2) arquivo de origem vai para o MinIO (streaming, sem carregar tudo em memória)
    s3.put_object(BUCKET_UPLOADS, key, file.file, length=-1, part_size=10 * 1024 * 1024,
                  content_type=mimetypes.guess_type(file.filename)[0] or "application/octet-stream")
    source_url = f"http://{MINIO_ENDPOINT}/{BUCKET_UPLOADS}/{key}"

    # 3) registro do job (antes de publicar, para o worker sempre encontrá-lo)
    db.create_job({"id": job_id, "original_name": file.filename, "source_key": key,
                   "source_url": source_url, "source_type": media_type,
                   "source_format": ext, "target_format": target, "notify_email": email})

    # 4) mensagem enxuta: só metadados + referência (nunca o binário)
    message = {
        "jobId": job_id, "sourceUrl": source_url, "sourceType": media_type,
        "sourceFormat": ext, "targetFormat": target, "notifyEmail": email,
        "requestedAt": datetime.now(timezone.utc).isoformat(), "attempt": 1,
    }
    try:
        mq.publish_once("", mq.Q_CONV, message, priority=PRIORITY[media_type])
    except Exception as exc:  # broker fora do ar: não deixa job "fantasma"
        db.mark_error(job_id, f"Falha ao publicar na fila: {exc}")
        s3.remove_object(BUCKET_UPLOADS, key)
        raise HTTPException(503, "Fila indisponível, tente novamente.")

    # 5) responde imediatamente
    return {"jobId": job_id, "status": "PENDENTE"}


@app.get("/api/jobs/{job_id}")
def get_job(job_id: str):
    job = db.get_job(job_id)
    if not job:
        raise HTTPException(404, "Pedido não encontrado.")
    return to_dict(job)


@app.get("/api/jobs")
def list_jobs(limit: int = 20):
    return [to_dict(j) for j in db.list_jobs(min(limit, 100))]
