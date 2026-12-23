FROM python:3.12-slim
WORKDIR /app
COPY api/requirements.txt api/
COPY worker/requirements.txt worker/
COPY notifier/requirements.txt notifier/
COPY tests/requirements.txt tests/
RUN pip install --no-cache-dir -r tests/requirements.txt
COPY common ./common
COPY api ./api
COPY worker ./worker
COPY notifier ./notifier
COPY tests ./tests
COPY docker-compose.yml ./
COPY haproxy ./haproxy
CMD ["python", "-m", "pytest", "-v", "tests"]
