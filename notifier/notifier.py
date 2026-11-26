"""Serviço de Notificação: consome o evento 'job.finished' e envia o e-mail.
Totalmente desacoplado do worker: só conhece o contrato do evento."""
import json
import smtplib
import time
from email.message import EmailMessage

from common import db, mq
from common.config import env

SMTP_HOST = env("SMTP_HOST", "mailpit")
SMTP_PORT = int(env("SMTP_PORT", "1025"))
MAIL_FROM = env("MAIL_FROM", "conversor@exemplo.com")
MAX_RETRIES = 3


def send_email(ev: dict):
    msg = EmailMessage()
    msg["From"], msg["To"] = MAIL_FROM, ev["notifyEmail"]
    if ev["status"] == "CONCLUIDO":
        msg["Subject"] = "Sua conversão está pronta"
        msg.set_content(
            f"Olá!\n\nO arquivo {ev['originalName']} foi convertido para "
            f"{ev['targetFormat'].upper()}.\n\nBaixe aqui: {ev['resultUrl']}\n\n"
            f"Pedido: {ev['jobId']}")
    else:
        msg["Subject"] = "Não foi possível converter seu arquivo"
        msg.set_content(
            f"Olá!\n\nA conversão de {ev['originalName']} falhou após várias tentativas.\n"
            f"Motivo: {ev['error']}\n\nPedido: {ev['jobId']}")
    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=15) as smtp:
        smtp.send_message(msg)


def on_message(ch, method, props, body):
    try:
        ev = json.loads(body)
        job_id = ev["jobId"]
    except Exception:
        ch.basic_nack(method.delivery_tag, requeue=False)
        return

    if not db.claim_email(job_id):          # idempotência: e-mail já enviado
        print(f"{job_id}: e-mail já enviado, ignorando", flush=True)
        ch.basic_ack(method.delivery_tag)
        return

    try:
        send_email(ev)
        print(f"{job_id}: e-mail enviado para {ev['notifyEmail']}", flush=True)
        ch.basic_ack(method.delivery_tag)
    except Exception as exc:
        print(f"{job_id}: falha no envio: {exc}", flush=True)
        db.release_email(job_id)
        retries = int((props.headers or {}).get("x-retries", 0))
        if retries < MAX_RETRIES:
            time.sleep(3)
            mq.publish_json(ch, mq.EVENTS_EXCHANGE, mq.EVENT_KEY, ev,
                            headers={"x-retries": retries + 1})
            ch.basic_ack(method.delivery_tag)
        else:
            ch.basic_nack(method.delivery_tag, requeue=False)   # -> notificacoes.dlq


def main():
    db.get_pool()
    conn = mq.connect()
    ch = mq.channel(conn)
    ch.basic_qos(prefetch_count=5)
    ch.basic_consume(mq.Q_NOTIFY, on_message_callback=on_message)
    print("notificador aguardando eventos...", flush=True)
    ch.start_consuming()


if __name__ == "__main__":
    main()
