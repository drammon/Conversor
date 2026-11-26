import os


def env(name, default=None):
    return os.environ.get(name, default)


RABBIT_URL = env("RABBIT_URL", "amqp://guest:guest@rabbitmq:5672/")
DATABASE_URL = env("DATABASE_URL", "postgresql://media:media@postgres:5432/media")
MINIO_ENDPOINT = env("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = env("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = env("MINIO_SECRET_KEY", "minioadmin")
PUBLIC_MINIO_URL = env("PUBLIC_MINIO_URL", "http://localhost:9000")
BUCKET_UPLOADS = "uploads"
BUCKET_CONVERTED = "converted"
MAX_ATTEMPTS = int(env("MAX_ATTEMPTS", "3"))
