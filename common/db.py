import time
from contextlib import contextmanager

import psycopg2
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool

from .config import DATABASE_URL

_pool = None


def get_pool():
    global _pool
    if _pool is None:
        for _ in range(30):
            try:
                _pool = ThreadedConnectionPool(1, 10, DATABASE_URL)
                break
            except psycopg2.OperationalError:
                time.sleep(1)
        else:
            raise RuntimeError("Postgres indisponível")
    return _pool


@contextmanager
def cursor():
    pool = get_pool()
    conn = pool.getconn()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


def create_job(j: dict):
    with cursor() as cur:
        cur.execute("""
            INSERT INTO jobs (id, original_name, source_key, source_url, source_type,
                              source_format, target_format, notify_email)
            VALUES (%(id)s, %(original_name)s, %(source_key)s, %(source_url)s, %(source_type)s,
                    %(source_format)s, %(target_format)s, %(notify_email)s)""", j)


def get_job(job_id):
    with cursor() as cur:
        cur.execute("SELECT * FROM jobs WHERE id = %s", (job_id,))
        return cur.fetchone()


def list_jobs(limit=20):
    with cursor() as cur:
        cur.execute("SELECT * FROM jobs ORDER BY created_at DESC LIMIT %s", (limit,))
        return cur.fetchall()


def claim_job(job_id, worker_id, redelivered, lease_seconds):
    """Idempotência: só UM consumidor consegue 'pegar' o job (UPDATE atômico).

    Pode pegar se: está PENDENTE; ou está PROCESSANDO mas a mensagem foi
    reentregue (o worker anterior morreu) ou o lease expirou.
    """
    with cursor() as cur:
        cur.execute("""
            UPDATE jobs SET status='PROCESSANDO', worker_id=%s, locked_at=now(),
                   started_at=COALESCE(started_at, now()), updated_at=now()
             WHERE id=%s AND (status='PENDENTE'
                   OR (status='PROCESSANDO'
                       AND (%s OR locked_at < now() - make_interval(secs => %s))))
            RETURNING *""", (worker_id, job_id, redelivered, float(lease_seconds)))
        return cur.fetchone()


def mark_done(job_id, result_key, result_url):
    with cursor() as cur:
        cur.execute("""UPDATE jobs SET status='CONCLUIDO', result_key=%s, result_url=%s,
                       error=NULL, finished_at=now(), updated_at=now() WHERE id=%s""",
                    (result_key, result_url, job_id))


def mark_retry(job_id, next_attempt, error):
    with cursor() as cur:
        cur.execute("""UPDATE jobs SET status='PENDENTE', attempt=%s, error=%s,
                       updated_at=now() WHERE id=%s""", (next_attempt, error, job_id))


def mark_error(job_id, error):
    with cursor() as cur:
        cur.execute("""UPDATE jobs SET status='ERRO', error=%s, finished_at=now(),
                       updated_at=now() WHERE id=%s""", (error, job_id))


def claim_email(job_id) -> bool:
    """Idempotência do e-mail: só quem muda email_sent de false->true envia."""
    with cursor() as cur:
        cur.execute("UPDATE jobs SET email_sent=TRUE WHERE id=%s AND email_sent=FALSE RETURNING id",
                    (job_id,))
        return cur.fetchone() is not None


def release_email(job_id):
    with cursor() as cur:
        cur.execute("UPDATE jobs SET email_sent=FALSE WHERE id=%s", (job_id,))
