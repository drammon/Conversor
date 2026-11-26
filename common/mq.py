"""Topologia e helpers do RabbitMQ (compartilhados por API, worker e notificador).

conversao  --(falha definitiva)--> DLX --> conversao.dlq
conversao.events (exchange) --job.finished--> notificacoes --(falha)--> DLX --> notificacoes.dlq
"""
import json
import time

import pika

from .config import RABBIT_URL

Q_CONV = "conversao"
Q_CONV_DLQ = "conversao.dlq"
Q_NOTIFY = "notificacoes"
Q_NOTIFY_DLQ = "notificacoes.dlq"
DLX = "conversao.dlx"
EVENTS_EXCHANGE = "conversao.events"
EVENT_KEY = "job.finished"


def connect() -> pika.BlockingConnection:
    params = pika.URLParameters(RABBIT_URL)
    params.heartbeat = 30
    for _ in range(60):
        try:
            return pika.BlockingConnection(params)
        except pika.exceptions.AMQPConnectionError:
            time.sleep(2)
    raise RuntimeError("RabbitMQ indisponível")


def declare_topology(ch):
    ch.exchange_declare(DLX, "direct", durable=True)
    ch.queue_declare(Q_CONV_DLQ, durable=True)
    ch.queue_bind(Q_CONV_DLQ, DLX, "conversao.dead")
    ch.queue_declare(Q_NOTIFY_DLQ, durable=True)
    ch.queue_bind(Q_NOTIFY_DLQ, DLX, "notificacoes.dead")

    ch.queue_declare(Q_CONV, durable=True, arguments={
        "x-dead-letter-exchange": DLX,
        "x-dead-letter-routing-key": "conversao.dead",
        "x-max-priority": 9,
    })
    ch.exchange_declare(EVENTS_EXCHANGE, "direct", durable=True)
    ch.queue_declare(Q_NOTIFY, durable=True, arguments={
        "x-dead-letter-exchange": DLX,
        "x-dead-letter-routing-key": "notificacoes.dead",
    })
    ch.queue_bind(Q_NOTIFY, EVENTS_EXCHANGE, EVENT_KEY)


def channel(conn):
    ch = conn.channel()
    ch.confirm_delivery()          # publisher confirms: sabemos que o broker persistiu
    declare_topology(ch)
    return ch


def publish_json(ch, exchange, routing_key, body: dict, priority=None, headers=None):
    ch.basic_publish(
        exchange=exchange,
        routing_key=routing_key,
        body=json.dumps(body).encode(),
        properties=pika.BasicProperties(
            delivery_mode=2,                    # mensagem persistente
            content_type="application/json",
            message_id=body.get("jobId"),
            priority=priority,
            headers=headers,
        ),
        mandatory=True,
    )


def publish_once(exchange, routing_key, body, priority=None):
    conn = connect()
    try:
        publish_json(channel(conn), exchange, routing_key, body, priority)
    finally:
        conn.close()
