"""Atividade 2: identificação da instância (cabeçalho, página e health check) e
coerência entre o docker-compose e o haproxy.cfg."""
import os
import re

import pytest
from fastapi.testclient import TestClient

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture
def api(monkeypatch, fake_db):
    import main
    monkeypatch.setattr(main, "INSTANCE_ID", "api-02")
    monkeypatch.setattr(main, "INSTANCE_COLOR", "#15803d")
    return TestClient(main.app)


@pytest.mark.parametrize("path", ["/api/health", "/api/formats", "/api/instancia", "/api/jobs/nao-existe"])
def test_every_response_carries_x_served_by(api, fake_db, path):
    fake_db.get_job.result = None
    assert api.get(path).headers["X-Served-By"] == "api-02"


def test_error_responses_also_carry_x_served_by(api):
    r = api.post("/api/jobs", files={"file": ("x.xyz", b"1")}, data={"targetFormat": "a", "email": "a@b.co"})
    assert r.status_code == 400
    assert r.headers["X-Served-By"] == "api-02"


@pytest.mark.parametrize("path", ["/api/health", "/api/instancia"])
def test_head_works_for_curl_dash_i(api, path):
    r = api.head(path)
    assert r.status_code == 200
    assert r.headers["X-Served-By"] == "api-02"


def test_health_reports_instance(api):
    assert api.get("/api/health").json() == {"ok": True, "instance": "api-02"}


def test_instance_page_shows_id_and_color_without_cache(api):
    r = api.get("/api/instancia")
    assert r.status_code == 200
    assert r.headers["content-type"].startswith("text/html")
    assert r.headers["cache-control"] == "no-store"      # recarregar sempre vai à rede
    assert "<h1>api-02</h1>" in r.text
    assert "background: #15803d" in r.text


def test_instance_page_escapes_identity(monkeypatch, api):
    import main
    monkeypatch.setattr(main, "INSTANCE_ID", "<script>x</script>")
    r = api.get("/api/instancia")
    assert "<script>x</script>" not in r.text


def test_default_color_is_derived_from_id():
    import main
    assert main.color_for("api-01") == main.color_for("api-01")
    assert main.color_for("api-01") in main.PALETTE


# ---------- coerência da configuração ----------

def read(path):
    with open(os.path.join(ROOT, path), encoding="utf-8") as f:
        return f.read()


def test_every_api_instance_in_compose_is_behind_haproxy():
    compose_instances = set(re.findall(r"^  (api-\d+):", read("docker-compose.yml"), re.M))
    haproxy_servers = set(re.findall(r"^\s*server (api-\d+) ", read("haproxy/haproxy.cfg"), re.M))
    assert {"api-01", "api-02", "api-03"} <= compose_instances
    assert compose_instances == haproxy_servers


def test_api_instances_expose_no_ports():
    """Acesso só pelo balanceador: nenhuma instância da API publica porta no host."""
    compose = read("docker-compose.yml")
    for block in re.findall(r"^  api-\d+:\n((?:    .*\n)+)", compose, re.M):
        assert "ports" not in block


def test_haproxy_uses_active_health_check_and_safe_retries():
    cfg = read("haproxy/haproxy.cfg")
    assert "balance roundrobin" in cfg
    assert "option httpchk GET /api/health" in cfg
    assert re.search(r"^\s*retry-on conn-failure\s*$", cfg, re.M)   # upload nunca reenviado
