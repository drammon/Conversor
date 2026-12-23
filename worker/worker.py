"""Worker de conversão (Consumer / competing consumer).

- prefetch=1: cada worker pega uma mensagem por vez -> RabbitMQ distribui entre N workers.
- ack MANUAL só depois do sucesso: se o worker morre, a mensagem volta para a fila.
- falhas: até MAX_ATTEMPTS tentativas (republica com attempt+1); depois, nack -> DLQ.
- idempotência: claim atômico no banco usando o jobId.
- a conversão roda em thread para o main thread continuar respondendo heartbeats.
"""
import json
import mimetypes
import os
import socket
import tempfile
import threading
import time
from datetime import datetime, timezone

from common import db, mq, storage
from common.config import BUCKET_CONVERTED, MAX_ATTEMPTS, env
from common.formats import PRIORITY, output_ext
from converter import convert

WORKER_ID = socket.gethostname()
LEASE_SECONDS = int(env("JOB_LEASE_SECONDS", "900"))
EXTRA_DELAY = float(env("WORKER_EXTRA_DELAY", "0"))
s3 = storage.client()


def log(msg):
    print(f"[{WORKER_ID}] {msg}", flush=True)


def finished_event(job: dict, status: str, error: str = None) -> dict:
    return {"jobId": job["id"], "status": status, "resultUrl": job.get("result_url"),
            "error": error, "notifyEmail": job["notify_email"],
            "originalName": job["original_name"], "targetFormat": job["target_format"],
            "finishedAt": datetime.now(timezone.utc).isoformat()}


def process(msg: dict) -> tuple:
    """baixa origem -> converte -> sobe resultado. Retorna (result_key, result_url)."""
    bucket, key = storage.parse_url(msg["sourceUrl"])
    ext = output_ext(msg["targetFormat"])
    result_key = f"{msg['jobId']}.{ext}"
    with tempfile.TemporaryDirectory() as tmp:
        src = os.path.join(tmp, f"in.{msg['sourceFormat']}")
        dst = os.path.join(tmp, f"out.{ext}")
        s3.fget_object(bucket, key, src)
        convert(src, dst, msg["sourceType"], msg["targetFormat"])
        if EXTRA_DELAY:
            time.sleep(EXTRA_DELAY)  # só para demonstração (paralelismo / teste de falha)
        s3.fput_object(BUCKET_CONVERTED, result_key, dst,
                       content_type=mimetypes.guess_type(dst)[0] or "application/octet-stream")
    return result_key, storage.public_url(result_key)


def remove_source(job_id: str, source_url: str):
    """Remove a origem do bucket uploads. Idempotente: se já foi removida, o MinIO não reclama."""
    bucket, key = storage.parse_url(source_url)
    try:
        s3.remove_object(bucket, key)
    except Exception as exc:
        log(f"aviso: não removeu origem de {job_id}: {exc}")


def handle(conn, ch, method, body):
    def on_conn(fn):  # operações de canal precisam rodar na thread da conexão
        conn.add_callback_threadsafe(fn)

    ack = lambda: on_conn(lambda: ch.basic_ack(method.delivery_tag))

    try:
        msg = json.loads(body)
        job_id, attempt = msg["jobId"], int(msg.get("attempt", 1))
    except Exception:
        log("mensagem inválida -> DLQ")
        on_conn(lambda: ch.basic_nack(method.delivery_tag, requeue=False))
        return

    # ---- idempotência ----
    job = db.claim_job(job_id, WORKER_ID, method.redelivered, LEASE_SECONDS)
    if job is None:
        existing = db.get_job(job_id)
        if existing and existing["status"] == "CONCLUIDO":
            # já convertido (ex.: worker morreu entre gravar e dar ack): conclui a limpeza
            # que pode ter ficado pela metade e reenvia o evento
            log(f"{job_id} já concluído; removendo origem e reemitindo evento")
            remove_source(job_id, msg["sourceUrl"])
            ev = finished_event(existing, "CONCLUIDO")
            on_conn(lambda: mq.publish_json(ch, mq.EVENTS_EXCHANGE, mq.EVENT_KEY, ev))
        else:
            log(f"{job_id} ignorado (status={existing and existing['status']})")
        ack()
        return

    log(f"convertendo {job_id} {msg['sourceFormat']}->{msg['targetFormat']} (tentativa {attempt})")
    t0 = time.time()
    try:
        result_key, result_url = process(msg)
        db.mark_done(job_id, result_key, result_url)          # resultado já persistido
    except Exception as exc:
        log(f"ERRO em {job_id}: {exc}")
        if attempt < MAX_ATTEMPTS:
            db.mark_retry(job_id, attempt + 1, str(exc)[:500])
            time.sleep(2 ** attempt)                           # backoff simples
            retry = {**msg, "attempt": attempt + 1}
            def republish():
                mq.publish_json(ch, "", mq.Q_CONV, retry, priority=PRIORITY[msg["sourceType"]])
                ch.basic_ack(method.delivery_tag)
            on_conn(republish)
        else:
            db.mark_error(job_id, str(exc)[:500])              # origem preservada p/ diagnóstico
            ev = finished_event(job, "ERRO", str(exc)[:500])
            def dead_letter():
                mq.publish_json(ch, mq.EVENTS_EXCHANGE, mq.EVENT_KEY, ev)
                ch.basic_nack(method.delivery_tag, requeue=False)   # -> DLQ
            on_conn(dead_letter)
        return

    # só remove a origem DEPOIS de confirmar a gravação do resultado
    remove_source(job_id, msg["sourceUrl"])

    done = {**job, "result_url": result_url}
    ev = finished_event(done, "CONCLUIDO")
    def publish_and_ack():
        mq.publish_json(ch, mq.EVENTS_EXCHANGE, mq.EVENT_KEY, ev)
        ch.basic_ack(method.delivery_tag)                      # ack só no final
    on_conn(publish_and_ack)
    log(f"{job_id} concluído em {time.time() - t0:.1f}s")


def main():
    db.get_pool()
    storage.ensure_buckets(s3)
    conn = mq.connect()
    ch = mq.channel(conn)
    ch.basic_qos(prefetch_count=1)
    ch.basic_consume(
        mq.Q_CONV, auto_ack=False,
        on_message_callback=lambda c, m, p, b: threading.Thread(
            target=handle, args=(conn, c, m, b), daemon=True).start())
    log("aguardando mensagens...")
    ch.start_consuming()


if __name__ == "__main__":
    main()
