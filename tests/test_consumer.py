"""Consumers: worker de conversão e serviço de notificação."""
import io
import shutil
from types import SimpleNamespace

import pytest
from PIL import Image

from common import mq
from conftest import JOB_ID, SOURCE_URL, FakeConn, delivery

RESULT_URL = f"http://localhost:9000/converted/{JOB_ID}.jpg"


def steps(calls):
    return [c[0] for c in calls]


@pytest.fixture
def run(worker_mod, channel, make_msg):
    """Entrega uma mensagem ao handler do worker."""
    import json

    def _run(msg=None, redelivered=False, raw=None):
        body = raw if raw is not None else json.dumps(msg or make_msg()).encode()
        worker_mod.handle(FakeConn(), channel, delivery(redelivered=redelivered), body)
    return _run


# ================= worker: sucesso =================

def test_success_converts_cleans_up_publishes_event_then_acks(
        run, worker_mod, monkeypatch, calls, fake_db, published, make_job):
    fake_db.claim_job.result = make_job()
    monkeypatch.setattr(worker_mod, "process",
                        lambda msg: calls.append(("process",)) or (f"{JOB_ID}.jpg", RESULT_URL))
    run()

    assert steps(calls) == ["claim_job", "process", "mark_done", "remove_source", "publish", "ack"]
    assert calls[3][1:] == ("uploads", f"{JOB_ID}.png")
    _, exchange, key, event, _ = published[0]
    assert (exchange, key) == (mq.EVENTS_EXCHANGE, mq.EVENT_KEY)
    assert event["jobId"] == JOB_ID
    assert event["status"] == "CONCLUIDO"
    assert event["resultUrl"] == RESULT_URL
    assert event["error"] is None


def test_redelivered_flag_is_passed_to_claim(run, worker_mod, monkeypatch, fake_db, published, make_job):
    fake_db.claim_job.result = make_job()
    monkeypatch.setattr(worker_mod, "process", lambda msg: (f"{JOB_ID}.jpg", RESULT_URL))
    run(redelivered=True)
    job_id, _worker, redelivered, _lease = fake_db.claim_job.args[0]
    assert (job_id, redelivered) == (JOB_ID, True)


# ================= worker: idempotência =================

def test_duplicate_of_finished_job_is_not_converted_again(
        run, worker_mod, monkeypatch, calls, fake_db, published, make_job):
    """Worker morreu depois de mark_done e antes do ack: a mensagem volta para a fila."""
    fake_db.claim_job.result = None
    fake_db.get_job.result = make_job(status="CONCLUIDO", result_url=RESULT_URL)
    monkeypatch.setattr(worker_mod, "process", lambda msg: pytest.fail("não deveria reconverter"))
    run(redelivered=True)

    # a origem que pode ter ficado para trás é removida, o evento é reemitido e a mensagem confirmada
    assert ("remove_source", "uploads", f"{JOB_ID}.png") in calls
    assert published[0][3]["status"] == "CONCLUIDO"
    assert published[0][3]["resultUrl"] == RESULT_URL
    assert steps(calls)[-1] == "ack"


def test_job_being_processed_by_another_worker_is_skipped(
        run, worker_mod, monkeypatch, calls, fake_db, published, make_job):
    fake_db.claim_job.result = None
    fake_db.get_job.result = make_job(status="PROCESSANDO")
    monkeypatch.setattr(worker_mod, "process", lambda msg: pytest.fail("não deveria converter"))
    run()

    assert published == []
    assert "remove_source" not in steps(calls)
    assert steps(calls)[-1] == "ack"


# ================= worker: falhas, retentativas e DLQ =================

def boom(msg):
    raise RuntimeError("ffmpeg falhou")


def test_failure_before_last_attempt_republishes_with_next_attempt(
        run, worker_mod, monkeypatch, calls, fake_db, published, make_job, make_msg):
    fake_db.claim_job.result = make_job()
    monkeypatch.setattr(worker_mod, "process", boom)
    run(make_msg(attempt=1))

    assert fake_db.mark_retry.args[0][:2] == (JOB_ID, 2)
    _, exchange, key, retry, kwargs = published[0]
    assert (exchange, key) == ("", mq.Q_CONV)
    assert retry["attempt"] == 2
    assert kwargs["priority"] == 5
    assert steps(calls)[-2:] == ["publish", "ack"]          # republica antes de confirmar
    assert "nack" not in steps(calls)
    assert "remove_source" not in steps(calls)


def test_failure_on_last_attempt_goes_to_dlq_and_keeps_source(
        run, worker_mod, monkeypatch, calls, fake_db, published, make_job, make_msg):
    fake_db.claim_job.result = make_job()
    monkeypatch.setattr(worker_mod, "process", boom)
    run(make_msg(attempt=3))

    assert fake_db.mark_error.args[0][0] == JOB_ID
    assert fake_db.mark_retry.args == []
    event = published[0][3]
    assert (event["status"], event["error"]) == ("ERRO", "ffmpeg falhou")
    assert calls[-1] == ("nack", 7, False)                   # requeue=False -> DLX -> conversao.dlq
    assert "remove_source" not in steps(calls)               # origem preservada p/ diagnóstico


def test_malformed_message_is_dead_lettered(run, calls, fake_db, published):
    run(raw=b"isto nao e json")
    assert calls == [("nack", 7, False)]
    assert published == []


# ================= worker: process() e conversão real =================

def test_process_downloads_converts_and_uploads_result(worker_mod, tmp_path, make_msg):
    original = tmp_path / "original.png"
    Image.new("RGBA", (16, 8), (255, 0, 0, 128)).save(original)   # RGBA exige conversão p/ JPEG
    uploaded = {}

    worker_mod.s3.fget_object.side_effect = lambda b, k, path: (
        uploaded.update(src=(b, k)), shutil.copy(original, path))

    def fput(bucket, key, path, content_type=None):
        uploaded.update(bucket=bucket, key=key, data=open(path, "rb").read(), ct=content_type)
    worker_mod.s3.fput_object.side_effect = fput

    key, url = worker_mod.process(make_msg())

    assert uploaded["src"] == ("uploads", f"{JOB_ID}.png")
    assert (uploaded["bucket"], uploaded["key"]) == ("converted", f"{JOB_ID}.jpg")
    assert uploaded["ct"] == "image/jpeg"
    result = Image.open(io.BytesIO(uploaded["data"]))
    assert (result.format, result.size) == ("JPEG", (16, 8))
    assert key == f"{JOB_ID}.jpg"
    assert url == RESULT_URL


def test_result_key_is_deterministic(worker_mod, tmp_path, make_msg):
    """Reprocessar o mesmo job sobrescreve o mesmo objeto em vez de criar outro."""
    original = tmp_path / "o.png"
    Image.new("RGB", (4, 4)).save(original)
    worker_mod.s3.fget_object.side_effect = lambda b, k, path: shutil.copy(original, path)
    keys = {worker_mod.process(make_msg())[0] for _ in range(2)}
    assert keys == {f"{JOB_ID}.jpg"}


# ================= notificador =================

@pytest.fixture
def notifier_mod(monkeypatch):
    import notifier
    monkeypatch.setattr(notifier.time, "sleep", lambda s: None)
    return notifier


@pytest.fixture
def event():
    return {"jobId": JOB_ID, "status": "CONCLUIDO", "resultUrl": RESULT_URL, "error": None,
            "notifyEmail": "aluno@exemplo.com", "originalName": "foto.png", "targetFormat": "jpg",
            "finishedAt": "2026-03-14T18:23:00Z"}


def notify(mod, channel, ev, retries=None):
    import json
    props = SimpleNamespace(headers={"x-retries": retries} if retries is not None else None)
    mod.on_message(channel, delivery(), props, json.dumps(ev).encode())


def test_notifier_sends_email_once_and_acks(notifier_mod, monkeypatch, channel, calls, fake_db, event):
    fake_db.claim_email.result = True
    sent = []
    monkeypatch.setattr(notifier_mod, "send_email", sent.append)
    notify(notifier_mod, channel, event)
    assert sent == [event]
    assert steps(calls) == ["claim_email", "ack"]


def test_notifier_skips_already_sent_email(notifier_mod, monkeypatch, channel, calls, fake_db, event):
    fake_db.claim_email.result = False
    monkeypatch.setattr(notifier_mod, "send_email", lambda ev: pytest.fail("e-mail duplicado"))
    notify(notifier_mod, channel, event)
    assert steps(calls) == ["claim_email", "ack"]


def failing_smtp(ev):
    raise ConnectionRefusedError("smtp fora do ar")


def test_notifier_retries_when_smtp_fails(notifier_mod, monkeypatch, channel, calls, fake_db, published, event):
    fake_db.claim_email.result = True
    monkeypatch.setattr(notifier_mod, "send_email", failing_smtp)
    notify(notifier_mod, channel, event, retries=1)

    assert fake_db.release_email.args == [(JOB_ID,)]      # libera para a próxima tentativa enviar
    _, exchange, key, body, kwargs = published[0]
    assert (exchange, key, body) == (mq.EVENTS_EXCHANGE, mq.EVENT_KEY, event)
    assert kwargs["headers"] == {"x-retries": 2}
    assert steps(calls)[-1] == "ack"


def test_notifier_dead_letters_after_max_retries(notifier_mod, monkeypatch, channel, calls, fake_db, published, event):
    fake_db.claim_email.result = True
    monkeypatch.setattr(notifier_mod, "send_email", failing_smtp)
    notify(notifier_mod, channel, event, retries=notifier_mod.MAX_RETRIES)
    assert published == []
    assert calls[-1] == ("nack", 7, False)                 # -> notificacoes.dlq


def test_notifier_dead_letters_malformed_event(notifier_mod, channel, calls, fake_db):
    notifier_mod.on_message(channel, delivery(), SimpleNamespace(headers=None), b"{}")
    assert calls == [("nack", 7, False)]


@pytest.mark.parametrize("status,expected", [("CONCLUIDO", RESULT_URL), ("ERRO", "ffmpeg falhou")])
def test_email_content(notifier_mod, monkeypatch, event, status, expected):
    captured = []

    class FakeSMTP:
        def __init__(self, host, port, timeout=None):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def send_message(self, msg):
            captured.append(msg)

    monkeypatch.setattr(notifier_mod.smtplib, "SMTP", FakeSMTP)
    notifier_mod.send_email({**event, "status": status, "error": "ffmpeg falhou" if status == "ERRO" else None})

    (msg,) = captured
    assert msg["To"] == "aluno@exemplo.com"
    assert expected in msg.get_content()
    assert JOB_ID in msg.get_content()
