# Relatório técnico — Conversor escalável de mídia

> Rascunho base. Preencha os trechos marcados com **[PREENCHER]**, revise com suas palavras
> e converta para PDF (máx. 5 páginas).

## 1. Arquitetura

```mermaid
flowchart LR
  U[Usuário] -->|HTTP :8080| H[HAProxy]
  H --> F[Frontend nginx]
  H -->|round-robin| A[API de ingestão x3]
  A -->|1 PUT origem| M[(MinIO uploads / converted)]
  A -->|2 INSERT PENDENTE| D[(PostgreSQL)]
  A -->|3 publish| Q{{RabbitMQ fila conversao}}
  Q -->|competing consumers| W1[Worker 1]
  Q --> W2[Worker 2] 
  Q --> WN[Worker N]
  W1 -->|GET origem / PUT resultado / DELETE origem| M
  W1 -->|status| D
  W1 -->|evento job.finished| E{{fila notificacoes}}
  E --> N[Notificador] --> S[Mailpit SMTP]
  Q -. falha definitiva .-> DLQ{{conversao.dlq}}
```

```mermaid
sequenceDiagram
  actor U as Usuário
  participant API
  participant MinIO
  participant MQ as RabbitMQ
  participant W as Worker
  participant N as Notificador
  U->>API: POST /api/jobs (arquivo, formato, e-mail)
  API->>MinIO: PUT uploads/jobId.ext
  API->>MQ: publish {jobId, sourceUrl, ...} (persistente + confirm)
  API-->>U: 202 {jobId}
  MQ->>W: deliver (prefetch=1)
  W->>MinIO: GET origem
  W->>W: converte (FFmpeg / Pillow)
  W->>MinIO: PUT converted/jobId.fmt
  W->>MinIO: DELETE uploads/jobId.ext
  W->>MQ: publish evento job.finished
  W->>MQ: ack
  MQ->>N: deliver evento
  N-->>U: e-mail com link público
  U->>API: GET /api/jobs/{id} → CONCLUIDO + link
```

## 2. Por que RabbitMQ (e não Kafka)

- O problema é de **fila de trabalho** (task queue): cada pedido deve ser processado por *um* worker, uma vez. O RabbitMQ tem esse modelo nativo (competing consumers com `prefetch=1`, distribuição justa e ack individual por mensagem).
- Kafka é um *log* particionado: o paralelismo é limitado ao nº de partições, e o commit é por offset, de modo que uma conversão lenta bloqueia as seguintes da mesma partição (head-of-line blocking) — ruim para tarefas com durações muito diferentes (imagem de 1s vs. vídeo de 10min).
- RabbitMQ oferece **DLX/DLQ**, **prioridade de mensagens** (imagens antes de vídeos longos) e painel de gestão prontos.
- Volume (milhares de arquivos/dia) é muito inferior ao ponto em que o throughput do Kafka compensa a complexidade.

## 3. Contrato da mensagem e payload enxuto

Ver README. A mensagem contém só metadados e a `sourceUrl`. Binários **não** trafegam pela fila porque: o broker não é otimizado para mensagens grandes (memória, limite de tamanho, lentidão para todos), um retry reenviaria o arquivo inteiro, e o MinIO já é o lugar certo para blobs, com streaming e multipart.

## 4. Garantias de entrega

- **Publicação:** fila e mensagens duráveis (`delivery_mode=2`), *publisher confirms* + `mandatory`. Se a publicação falhar, a API marca o job como ERRO e devolve 503.
- **Consumo:** `auto_ack=False`; o **ack só é enviado depois** de gravar o resultado, remover a origem e publicar o evento. Se o worker morrer, o RabbitMQ devolve a mensagem à fila (`redelivered=true`) → *at-least-once*.
- **Retentativas:** até `MAX_ATTEMPTS` (3). A cada falha o worker volta o job para PENDENTE, espera backoff exponencial e republica com `attempt+1`.
- **DLQ:** na última falha, `basic_nack(requeue=False)` → DLX → `conversao.dlq`. Job vira ERRO, origem é preservada e o usuário é avisado por e-mail.
- **Heartbeat:** a conversão roda em thread separada, então a conexão continua enviando heartbeats em conversões longas.

## 5. Idempotência

Entrega *at-least-once* implica possíveis duplicatas, então o `jobId` é a chave de idempotência:
- **Conversão:** `claim_job` é um `UPDATE … WHERE status='PENDENTE' …` atômico. Se a mesma mensagem chega duas vezes, só um worker obtém o job; o outro dá ack e descarta. Se o job já está CONCLUIDO, apenas reemite o evento (cobre a falha entre "gravar resultado" e "ack").
- **Arquivo:** a chave do resultado é determinística (`<jobId>.<formato>`), então reprocessar sobrescreve em vez de duplicar.
- **E-mail:** `claim_email` (`email_sent false→true` atômico) garante um único envio mesmo com evento duplicado.

## 6. Evidência de escalabilidade — **[PREENCHER]**

Comando: `scripts/benchmark.sh 10 samples/video.mp4 avi`

| Workers | Pedidos | Tempo total | Throughput |
|---------|---------|-------------|------------|
| 1       | 10      | **[ ]** s   | **[ ]**    |
| 2       | 10      | **[ ]** s   | **[ ]**    |
| 4       | 10      | **[ ]** s   | **[ ]**    |

Comentar: ganho observado, limite imposto pelos núcleos da máquina (FFmpeg já usa múltiplas threads), e que não houve conversões duplicadas.

## 7. Limitações e o que mudaria em produção

- Estado e fila poderiam divergir (dual write API → DB/MinIO/fila): usar *transactional outbox*.
- E-mail usa "claim antes de enviar": se o notificador cair entre o claim e o envio, o e-mail se perde (prefere-se isso a duplicar). Em produção, usar estado `ENVIANDO` com lease.
- Links públicos sem autenticação → URLs pré-assinadas com expiração e antivírus/validação do conteúdo enviado.
- Cluster RabbitMQ com quorum queues, MinIO distribuído, Postgres com réplica.
- Limites de tamanho/duração, quotas por usuário, autenticação na API, observabilidade (Prometheus/Grafana), progresso via SSE/WebSocket.
- Autoscaling dos workers pelo tamanho da fila (KEDA).
