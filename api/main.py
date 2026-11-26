"""API de Ingestão (Producer). Não converte nada: grava, registra, publica e responde."""
import mimetypes
import re
import uuid
from datetime import datetime, timezone

from fastapi import FastAPI, File, Form, HTTPException, UploadFile

from common import db, mq, storage
from common.config import BUCKET_UPLOADS, MINIO_ENDPOINT
from common.formats import PRIORITY, SOURCES, TARGETS, detect_type, normalize

app = FastAPI(title="Conversor de Mídia - API de Ingestão")
s3 = storage.client()
EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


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


@app.get("/api/health")
def health():
    return {"ok": True}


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
