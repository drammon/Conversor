import json
import time
from urllib.parse import urlparse

from minio import Minio
from minio.error import S3Error

from .config import (BUCKET_CONVERTED, BUCKET_UPLOADS, MINIO_ACCESS_KEY, MINIO_ENDPOINT,
                     MINIO_SECRET_KEY, PUBLIC_MINIO_URL)


def client() -> Minio:
    return Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS_KEY,
                 secret_key=MINIO_SECRET_KEY, secure=False)


def parse_url(url: str):
    """http://minio:9000/uploads/abc.mov -> ('uploads', 'abc.mov')"""
    bucket, key = urlparse(url).path.lstrip("/").split("/", 1)
    return bucket, key


def public_url(key: str) -> str:
    """Link público: o bucket 'converted' tem política de leitura anônima."""
    return f"{PUBLIC_MINIO_URL}/{BUCKET_CONVERTED}/{key}"


def ensure_buckets(c=None, retries=60):
    """Cria os buckets (idempotente), libera leitura pública em 'converted' e define expiração.
    Substitui o antigo serviço 'minio-init' (a imagem minio/mc saiu do Docker Hub)."""
    c = c or client()
    for _ in range(retries):
        try:
            for bucket in (BUCKET_UPLOADS, BUCKET_CONVERTED):
                if not c.bucket_exists(bucket):
                    try:
                        c.make_bucket(bucket)
                    except S3Error as exc:      # outro serviço criou ao mesmo tempo
                        if exc.code not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                            raise
            break
        except Exception:                        # MinIO ainda subindo
            time.sleep(2)
    else:
        raise RuntimeError("MinIO indisponível")

    try:  # leitura pública anônima só para o bucket de resultados
        policy = {"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Principal": {"AWS": ["*"]}, "Action": ["s3:GetObject"],
            "Resource": [f"arn:aws:s3:::{BUCKET_CONVERTED}/*"]}]}
        c.set_bucket_policy(BUCKET_CONVERTED, json.dumps(policy))
    except Exception as exc:
        print(f"AVISO: não foi possível definir política pública: {exc}", flush=True)
    try:  # extra: resultados expiram em 7 dias (imports aqui: se falharem, só perde-se o extra)
        from minio.commonconfig import ENABLED, Filter
        from minio.lifecycleconfig import Expiration, LifecycleConfig, Rule
        c.set_bucket_lifecycle(BUCKET_CONVERTED, LifecycleConfig([
            Rule(ENABLED, rule_filter=Filter(prefix=""), rule_id="expira-7d",
                 expiration=Expiration(days=7))]))
    except Exception as exc:
        print(f"AVISO: lifecycle não aplicado: {exc}", flush=True)
