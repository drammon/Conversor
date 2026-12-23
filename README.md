# Conversor escalável de vídeo, áudio e imagem

Sistema distribuído de conversão de mídia com processamento assíncrono:
**Frontend (nginx) → API (FastAPI) → RabbitMQ → Workers (FFmpeg/Pillow) → MinIO → Notificador (e-mail via Mailpit)**,
com estado dos jobs no PostgreSQL.

## Como executar

```bash
cp .env.example .env        # opcional
docker compose up --build   # sobe tudo (2 workers por padrão)
```

| Serviço            | URL                               |
|--------------------|-----------------------------------|
| Aplicação (UI)     | http://localhost:8080             |
| API (Swagger)      | http://localhost:8000/docs        |
| Painel RabbitMQ    | http://localhost:15672 (guest/guest) |
| Console MinIO      | http://localhost:9001 (minioadmin/minioadmin) |
| Caixa de e-mail    | http://localhost:8025             |

## Variáveis de ambiente (`.env`)

| Variável              | Padrão                  | Descrição |
|-----------------------|-------------------------|-----------|
| `WORKER_REPLICAS`     | `2`                     | nº de workers ao subir |
| `MAX_ATTEMPTS`        | `3`                     | tentativas antes de ir para a DLQ |
| `WORKER_EXTRA_DELAY`  | `0`                     | atraso artificial (s) por conversão, para demos |
| `MINIO_ROOT_USER/PASSWORD` | `minioadmin`       | credenciais do MinIO |
| `PUBLIC_MINIO_URL`    | `http://localhost:9000` | base dos links públicos devolvidos ao usuário |

## Buckets

Criados automaticamente pela API e pelo worker ao iniciar (`common/storage.py: ensure_buckets`):
- `uploads`: arquivos de origem (temporários, removidos após o sucesso)
- `converted`: resultados, com **leitura pública anônima** e expiração de 7 dias (lifecycle)

> **Nota sobre o MinIO:** as imagens `minio/minio` e `minio/mc` foram removidas do Docker Hub em setembro de 2026.
> O projeto usa `pgsty/silo` (fork compatível com a API S3 do MinIO, mesmas variáveis e portas). Se precisar trocar,
> basta alterar a linha `image:` do serviço `minio` (alternativa: `cgr.dev/chainguard/minio:latest`).
> Como os buckets são criados pelo código, nenhuma imagem `mc` é necessária.

## Escalando os workers

```bash
docker compose up -d --scale worker=4
docker compose logs -f worker
```
Nenhuma mudança de código: o RabbitMQ distribui as mensagens entre os consumidores (competing consumers, `prefetch=1`).

## Roteiro de teste / demonstração

```bash
scripts/make_samples.sh 30                       # gera vídeo/áudio/imagem de teste (precisa de ffmpeg local)
WORKER_EXTRA_DELAY=5 docker compose up -d        # deixa cada conversão mais longa para a demo
scripts/benchmark.sh 10 samples/video.mp4 avi    # 10 pedidos; anote o tempo com 1, 2 e 4 workers
```

**Teste de falha** (worker morre no meio da conversão):
```bash
docker compose logs -f worker                    # veja qual worker pegou o job
docker kill <nome-do-container-do-worker>        # ex.: media-converter-worker-1
```
A mensagem não recebeu ack, então volta para a fila e outro worker a processa
(`redelivered=true` permite assumir o job que ficou em PROCESSANDO).

**Testar a DLQ:** envie um arquivo corrompido (ex.: `head -c 1000 /dev/urandom > falso.mp4`) → 3 tentativas
→ mensagem em `conversao.dlq` (painel do RabbitMQ), job `ERRO`, origem preservada em `uploads`.

## Testes automatizados

```bash
docker compose run --rm --build tests
```
Rodam em container (não precisam de Python local nem dos serviços no ar): RabbitMQ, Postgres e MinIO
são substituídos por dublês que registram a ordem das chamadas.
- `tests/test_publisher.py`: API (validação, contrato da mensagem, ordem MinIO → banco → fila, 503 com broker fora)
  e `common/mq.py` (mensagem persistente, topologia com DLQ e prioridade).
- `tests/test_consumer.py`: worker (ack só no fim, retentativa com `attempt+1`, DLQ na última tentativa,
  idempotência, limpeza da origem, conversão real PNG→JPG) e notificador (e-mail único, retentativa, DLQ).

## Estrutura

```
api/        API de ingestão (producer)
worker/     consumer de conversão (FFmpeg + Pillow)
notifier/   consumer do evento de conclusão (e-mail)
common/     contrato: config, formatos, topologia do RabbitMQ, acesso ao banco/MinIO
frontend/   página estática + nginx (proxy /api)
db/         schema SQL
scripts/    amostras e benchmark
tests/      testes do publisher e dos consumers (pytest)
```

## Contrato das mensagens

Fila `conversao` (API → worker):
```json
{"jobId":"…","sourceUrl":"http://minio:9000/uploads/<jobId>.mov","sourceType":"video",
 "sourceFormat":"mov","targetFormat":"mp4","notifyEmail":"a@b.com","requestedAt":"…","attempt":1}
```
Evento `job.finished` (worker → notificador):
```json
{"jobId":"…","status":"CONCLUIDO|ERRO","resultUrl":"…","error":null,"notifyEmail":"…","originalName":"…","targetFormat":"mp4","finishedAt":"…"}
```

## Imagem → DOCX

Destinos extras para imagens (JPG, PNG…):
- `DOCX (imagem no Word)`: a imagem vira uma página do documento.
- `DOCX (texto via OCR)`: Tesseract extrai o texto da imagem (idiomas em `OCR_LANG`, padrão `por+eng`).
O resultado é sempre `<jobId>.docx`.
