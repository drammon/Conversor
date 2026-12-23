"""Publisher: API de ingestão (POST /api/jobs) e helpers de publicação do RabbitMQ."""
import json
from unittest.mock import MagicMock

import pika
import pytest
from fastapi.testclient import TestClient

from common import mq

PNG_BYTES = b"\x89PNG\r\n\x1a\n" + b"\x00" * 64
CONTRACT_KEYS = {"jobId", "sourceUrl", "sourceType", "sourceFormat", "targetFormat",
                 "notifyEmail", "requestedAt", "attempt"}


@pytest.fixture
def api(monkeypatch, calls, fake_db):
    """TestClient sem 'with': o evento de startup (Postgres/MinIO reais) não roda."""
    import main

    s3 = MagicMock()
    s3.put_object.side_effect = lambda bucket, key, *a, **kw: calls.append(("put_source", bucket, key))
    s3.remove_object.side_effect = lambda bucket, key: calls.append(("remove_source", bucket, key))
    monkeypatch.setattr(main, "s3", s3)

    sent = []

    def fake_publish_once(exchange, routing_key, body, priority=None):
        sent.append({"exchange": exchange, "routing_key": routing_key, "body": body, "priority": priority})
        calls.append(("publish", routing_key))

    monkeypatch.setattr(mq, "publish_once", fake_publish_once)
    return TestClient(main.app), sent, s3


def post(client, filename="foto.png", target="jpg", email="aluno@exemplo.com", data=PNG_BYTES):
    return client.post("/api/jobs", files={"file": (filename, data, "application/octet-stream")},
                       data={"targetFormat": target, "email": email})


# ---------- POST /api/jobs: caminho feliz ----------

def test_accepts_upload_and_returns_202_with_job_id(api):
    client, sent, _ = api
    r = post(client)
    assert r.status_code == 202
    body = r.json()
    assert body["status"] == "PENDENTE"
    assert body["jobId"] == sent[0]["body"]["jobId"]


def test_message_follows_contract_and_carries_no_binary(api):
    client, sent, _ = api
    job_id = post(client).json()["jobId"]
    msg = sent[0]["body"]

    assert set(msg) == CONTRACT_KEYS
    assert msg["sourceUrl"] == f"http://minio:9000/uploads/{job_id}.png"
    assert (msg["sourceType"], msg["sourceFormat"], msg["targetFormat"]) == ("image", "png", "jpg")
    assert msg["attempt"] == 1
    assert sent[0]["routing_key"] == mq.Q_CONV
    # payload enxuto: só metadados, nada do conteúdo do arquivo
    serialized = json.dumps(msg)
    assert "PNG" not in serialized and len(serialized) < 1024


def test_source_saved_and_job_registered_before_publishing(api, calls):
    client, _, _ = api
    job_id = post(client).json()["jobId"]
    steps = [c[0] for c in calls]
    assert steps == ["put_source", "create_job", "publish"]
    assert calls[0][1:] == ("uploads", f"{job_id}.png")


def test_job_record_is_created_with_request_data(api, fake_db):
    client, _, _ = api
    job_id = post(client, filename="clipe.mov", target="mp4").json()["jobId"]
    (record,) = fake_db.create_job.args[0]
    assert record["id"] == job_id
    assert record["source_type"] == "video"
    assert record["target_format"] == "mp4"
    assert record["notify_email"] == "aluno@exemplo.com"


@pytest.mark.parametrize("filename,target,priority", [
    ("foto.png", "jpg", 5), ("som.wav", "mp3", 3), ("clipe.mov", "mp4", 1)])
def test_priority_puts_images_ahead_of_videos(api, filename, target, priority):
    client, sent, _ = api
    assert post(client, filename=filename, target=target).status_code == 202
    assert sent[0]["priority"] == priority


def test_jpeg_extension_is_normalized(api):
    client, sent, _ = api
    assert post(client, filename="FOTO.JPEG", target="png").status_code == 202
    assert sent[0]["body"]["sourceFormat"] == "jpg"


# ---------- POST /api/jobs: validação ----------

@pytest.mark.parametrize("filename,target,email", [
    ("semextensao", "jpg", "aluno@exemplo.com"),     # sem extensão
    ("planilha.xlsx", "csv", "aluno@exemplo.com"),   # tipo não suportado
    ("foto.png", "mp3", "aluno@exemplo.com"),        # imagem -> áudio
    ("foto.png", "png", "aluno@exemplo.com"),        # mesmo formato
    ("foto.png", "jpg", "nao-e-email"),              # e-mail inválido
])
def test_invalid_requests_are_rejected_without_side_effects(api, calls, filename, target, email):
    client, sent, _ = api
    r = post(client, filename=filename, target=target, email=email)
    assert r.status_code == 400
    assert sent == [] and calls == []


def test_broker_down_returns_503_marks_error_and_cleans_up(api, monkeypatch, calls, fake_db):
    client, _, _ = api

    def broken(*a, **kw):
        raise pika.exceptions.AMQPConnectionError("down")

    monkeypatch.setattr(mq, "publish_once", broken)
    r = post(client)
    assert r.status_code == 503
    job_id = fake_db.create_job.args[0][0]["id"]
    assert fake_db.mark_error.args[0][0] == job_id
    assert ("remove_source", "uploads", f"{job_id}.png") in calls


# ---------- GET /api/jobs/{id} ----------

def test_status_unknown_job_returns_404(api, fake_db):
    client, _, _ = api
    fake_db.get_job.result = None
    assert client.get("/api/jobs/nao-existe").status_code == 404


def test_status_returns_result_link_when_done(api, fake_db):
    from datetime import datetime, timezone
    client, _, _ = api
    now = datetime.now(timezone.utc)
    fake_db.get_job.result = {
        "id": "abc", "original_name": "foto.png", "status": "CONCLUIDO", "source_type": "image",
        "source_format": "png", "target_format": "jpg", "attempt": 1,
        "result_url": "http://localhost:9000/converted/abc.jpg", "error": None,
        "created_at": now, "finished_at": now}
    body = client.get("/api/jobs/abc").json()
    assert body["status"] == "CONCLUIDO"
    assert body["resultUrl"] == "http://localhost:9000/converted/abc.jpg"


# ---------- common/mq.py ----------

def test_publish_json_is_persistent_and_mandatory(channel):
    mq.publish_json(channel, "", mq.Q_CONV, {"jobId": "abc", "x": 1}, priority=5)
    (kw,) = channel.published
    assert kw["routing_key"] == mq.Q_CONV
    assert json.loads(kw["body"]) == {"jobId": "abc", "x": 1}
    assert kw["mandatory"] is True
    props = kw["properties"]
    assert props.delivery_mode == 2          # sobrevive a restart do broker
    assert props.message_id == "abc"
    assert props.priority == 5
    assert props.content_type == "application/json"


def test_topology_routes_failures_to_dead_letter_queues(channel):
    mq.declare_topology(channel)
    conv = channel.declared[mq.Q_CONV]
    assert conv["durable"] is True
    assert conv["arguments"]["x-dead-letter-exchange"] == mq.DLX
    assert conv["arguments"]["x-max-priority"] == 9
    assert channel.declared[mq.Q_NOTIFY]["arguments"]["x-dead-letter-exchange"] == mq.DLX
    assert {mq.Q_CONV_DLQ, mq.Q_NOTIFY_DLQ} <= set(channel.declared)
