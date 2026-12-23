"""Fixtures compartilhadas. Nada aqui fala com RabbitMQ, Postgres ou MinIO de verdade:
broker, banco e storage são substituídos por dublês que registram as chamadas em ordem."""
import os
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# diretórios dos serviços antes da raiz: 'import worker' deve achar worker/worker.py
sys.path[:0] = [os.path.join(ROOT, d) for d in ("api", "worker", "notifier")] + [ROOT]

JOB_ID = "9f2c1a84-3b77-4e5a-9d21-6c0a8f4b1e30"
SOURCE_URL = f"http://minio:9000/uploads/{JOB_ID}.png"


class FakeChannel:
    """Canal pika falso: registra ack/nack no log compartilhado."""

    def __init__(self, calls):
        self.calls = calls
        self.published = []
        self.declared = {}

    def basic_ack(self, delivery_tag):
        self.calls.append(("ack", delivery_tag))

    def basic_nack(self, delivery_tag, requeue=True):
        self.calls.append(("nack", delivery_tag, requeue))

    def basic_publish(self, **kwargs):
        self.published.append(kwargs)

    def queue_declare(self, queue, durable=False, arguments=None):
        self.declared[queue] = {"durable": durable, "arguments": arguments or {}}

    def exchange_declare(self, *a, **kw):
        pass

    def queue_bind(self, *a, **kw):
        pass


class FakeConn:
    """add_callback_threadsafe executa na hora (no código real roda na thread da conexão)."""

    def add_callback_threadsafe(self, fn):
        fn()


@pytest.fixture
def calls():
    return []


@pytest.fixture
def channel(calls):
    return FakeChannel(calls)


@pytest.fixture
def published(monkeypatch, calls):
    """Substitui mq.publish_json; cada publicação vira ("publish", exchange, routing_key, body, kwargs)."""
    from common import mq

    out = []

    def fake_publish(ch, exchange, routing_key, body, **kwargs):
        entry = ("publish", exchange, routing_key, body, kwargs)
        out.append(entry)
        calls.append(entry)

    monkeypatch.setattr(mq, "publish_json", fake_publish)
    return out


@pytest.fixture
def make_msg():
    def _make(attempt=1, **over):
        msg = {"jobId": JOB_ID, "sourceUrl": SOURCE_URL, "sourceType": "image",
               "sourceFormat": "png", "targetFormat": "jpg", "notifyEmail": "aluno@exemplo.com",
               "requestedAt": "2026-03-14T18:22:05Z", "attempt": attempt}
        msg.update(over)
        return msg
    return _make


@pytest.fixture
def make_job():
    def _make(**over):
        job = {"id": JOB_ID, "status": "PROCESSANDO", "notify_email": "aluno@exemplo.com",
               "original_name": "foto.png", "target_format": "jpg", "result_url": None}
        job.update(over)
        return job
    return _make


def delivery(tag=7, redelivered=False):
    return SimpleNamespace(delivery_tag=tag, redelivered=redelivered)


class Recorder:
    """Função falsa: devolve `result` e registra (nome, *args) no log compartilhado."""

    def __init__(self, name, calls):
        self.name, self.calls, self.result, self.args = name, calls, None, []

    def __call__(self, *args, **kwargs):
        self.args.append(args)
        self.calls.append((self.name, *args))
        return self.result


@pytest.fixture
def fake_db(monkeypatch, calls):
    """Substitui as funções de common.db; configure o retorno com fake_db.<funcao>.result."""
    from common import db

    fakes = SimpleNamespace()
    for name in ("create_job", "get_job", "list_jobs", "claim_job", "mark_done", "mark_retry",
                 "mark_error", "claim_email", "release_email"):
        rec = Recorder(name, calls)
        setattr(fakes, name, rec)
        monkeypatch.setattr(db, name, rec)
    return fakes


@pytest.fixture
def worker_mod(monkeypatch, calls):
    """Módulo do worker com MinIO falso e sem esperas de backoff."""
    import worker

    s3 = MagicMock()
    s3.remove_object.side_effect = lambda bucket, key: calls.append(("remove_source", bucket, key))
    monkeypatch.setattr(worker, "s3", s3)
    monkeypatch.setattr(worker.time, "sleep", lambda s: None)
    monkeypatch.setattr(worker, "MAX_ATTEMPTS", 3)
    return worker
