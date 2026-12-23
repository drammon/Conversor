# Conversor escalável de vídeo, áudio e imagem

Sistema distribuído de conversão de mídia com processamento assíncrono:
**HAProxy → Frontend (nginx) / API (FastAPI, 3 instâncias) → RabbitMQ → Workers (FFmpeg/Pillow) → MinIO → Notificador (e-mail via Mailpit)**,
com estado dos jobs no PostgreSQL.

O projeto atende às duas atividades:
- **Atividade 1 (conversor assíncrono):** fila, workers, MinIO e e-mail. Ver as seções a seguir.
- **Atividade 2 (load balancer):** HAProxy na frente de 3 instâncias da API. Ver [Balanceamento de carga](#balanceamento-de-carga-atividade-2).

## Como executar

```bash
cp .env.example .env        # opcional
docker compose up --build   # sobe tudo (3 instâncias da API, 2 workers por padrão)
```

| Serviço            | URL                               |
|--------------------|-----------------------------------|
| Aplicação (UI)     | http://localhost:8080             |
| Página do balanceamento | http://localhost:8080/api/instancia |
| Painel do HAProxy  | http://localhost:8080/haproxy-stats |
| API (Swagger)      | http://localhost:8080/docs        |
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
docker kill <nome-do-container-do-worker>        # ex.: conversor-worker-1 (veja em docker compose ps)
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
- `tests/test_loadbalancer.py`: `X-Served-By` em toda resposta (inclusive erros e `HEAD`), página
  `/api/instancia` com id e cor vindos do ambiente, e coerência da configuração (toda instância do compose está
  no `haproxy.cfg`, nenhuma expõe porta, health check ativo, retentativa só em falha de conexão).

## Balanceamento de carga (Atividade 2)

### Tecnologias
- **HAProxy 3.0** como balanceador (proxy reverso na camada HTTP).
- **Python 3.12 + FastAPI/Uvicorn** na aplicação: a própria API do conversor, em 3 instâncias idênticas.
- **Docker Compose** para subir instâncias e balanceador com um comando.

### Arquitetura

```mermaid
flowchart LR
  U[Navegador / curl] -->|http://localhost:8080| H[HAProxy<br/>único ponto de entrada]
  H -->|/ estático| F[frontend nginx]
  H -->|/api/* round-robin| A1[api-01 azul]
  H --> A2[api-02 verde]
  H --> A3[api-03 laranja]
  H -.->|teste de escala| A4[api-04 roxo]
  A1 & A2 & A3 & A4 --> S[(Postgres · MinIO · RabbitMQ<br/>estado compartilhado)]
```

- O HAProxy é o **único serviço da aplicação com porta publicada** (8080). As instâncias da API e o frontend não
  expõem porta: não há como acessá-los sem passar pelo balanceador. (RabbitMQ, MinIO e Mailpit publicam portas só
  para os painéis de administração; não são instâncias da aplicação.)
- A API **não guarda estado próprio**: jobs ficam no Postgres, arquivos no MinIO e pedidos no RabbitMQ. Por isso
  qualquer instância atende qualquer requisição e não é preciso sticky session. Exemplo real: o upload é aceito
  pela `api-01`, e as consultas de status do mesmo job são atendidas pela `api-02` e pela `api-03`.
- Os workers também escalam horizontalmente, mas por outro mecanismo: eles não recebem HTTP, consomem a fila
  (competing consumers no RabbitMQ). São duas formas de escala no mesmo sistema.

### Como o balanceamento foi configurado

[haproxy/haproxy.cfg](haproxy/haproxy.cfg), comentado linha a linha. Os pontos principais:

| Configuração | O que faz |
|---|---|
| `frontend entrada` / `bind :8080` | ponto de entrada; `/api/*`, `/docs` e `/openapi.json` vão para o backend `api`, o resto para o `frontend` |
| `balance roundrobin` | política de distribuição: 1, 2, 3, 1, 2, 3… |
| `option httpchk GET /api/health` + `http-check expect status 200` | **health check ativo**: o HAProxy consulta cada instância, sem depender de uma requisição real falhar |
| `check inter 2s fall 2 rise 2` | verifica a cada 2 s; tira do rodízio após 2 falhas e devolve após 2 sucessos (~4 s) |
| `resolvers docker` + `init-addr last,libc,none` | resolve os nomes dos containers pelo DNS do Docker em tempo de execução: instâncias podem cair, voltar com outro IP ou ainda nem existir (`api-04`) |
| `retry-on conn-failure` + `retries 2` + `option redispatch 1` | se a conexão com uma instância falhar (caiu e o health check ainda não percebeu), reenvia para **outra** instância. Só em falha de conexão: um upload que já chegou à instância nunca é reenviado, o que criaria um job duplicado |
| `timeout connect 1s` | na rede interna, conectar leva milissegundos; 1 s já indica instância fora do ar |
| `timeout client/server 300s` | inatividade máxima, para uploads grandes |
| `stats uri /haproxy-stats` | painel com o estado de cada instância, atualizado a cada 2 s |

**Identificação da instância** (nada fixo no código): cada serviço `api-0N` do
[docker-compose.yml](docker-compose.yml) recebe `INSTANCE_ID` e `INSTANCE_COLOR` por variável de ambiente. A API
([api/main.py](api/main.py)) lê esses valores e:
- devolve o cabeçalho **`X-Served-By: api-0N`** em toda resposta (middleware);
- serve a página **`/api/instancia`**, com "Respondido por api-0N" em destaque, fundo na cor da instância, hostname
  do container, horário e um contador de requisições daquela instância;
- informa a instância no **`/api/health`**.

Subir uma nova instância exige só um novo bloco no compose com outro `INSTANCE_ID` (se `INSTANCE_COLOR` for omitida,
a cor é derivada do id). A interface do conversor também mostra qual instância atendeu a última chamada.

### Como executar

```bash
docker compose up -d --build           # sobe tudo: HAProxy, 3 instâncias da API e o restante do conversor
docker compose ps                      # api-01, api-02, api-03 e haproxy em execução
```
Acesse **http://localhost:8080/api/instancia** e recarregue a página.

### Testes de verificação

Os comandos de `curl` funcionam no Git Bash, no WSL ou no Linux/macOS. No PowerShell, use `curl.exe` em vez de `curl`.

**1. Teste visual de alternância:** abra http://localhost:8080/api/instancia e recarregue 10 vezes (Ctrl+F5).
O fundo e o nome alternam num ciclo previsível (azul, verde, laranja…). Use essa página, e não a do conversor:
cada carregamento do conversor faz várias chamadas à API (formatos e status), então o rodízio que aparece nela
não forma um ciclo limpo.

**2. Teste por linha de comando:**
```bash
for i in 1 2 3 4 5 6; do curl -s -I http://localhost:8080/api/health | grep -i x-served-by; done
```

**3. Distribuição em volume (100 requisições):**
```bash
powershell -ExecutionPolicy Bypass -File scripts/lb-test.ps1 -N 100   # Windows
scripts/lb-test.sh 100                                                # bash
```
Resultado medido: `api-01 33 · api-02 34 · api-03 33`.

**4. Tolerância a falhas:**
```bash
docker compose stop api-02     # rode o teste 2 ou 3 de novo: só api-01 e api-03 respondem, sem erros
docker compose logs haproxy | grep "api-02 is"     # "Server api/api-02 is DOWN"
docker compose start api-02    # em ~4 s ela volta ao rodízio ("is UP")
```
No painel http://localhost:8080/haproxy-stats a instância fica vermelha enquanto está fora. Na medição, 15
requisições disparadas logo após a queda tiveram 0 falhas, graças ao `redispatch`. Depois que uma instância volta,
a ordem do ciclo pode mudar (por exemplo, 01 → 03 → 02), mas continua regular.

**5. Escala (4ª instância):**
```bash
docker compose --profile escala up -d api-04    # entra no rodízio sozinha, sem editar o haproxy.cfg
docker compose --profile escala rm -sf api-04   # remove ao final
```
O `haproxy.cfg` já prevê a `api-04`: enquanto o container não existe, o servidor fica em manutenção
("MAINT (resolution)" no painel). Quando ele sobe, o DNS do Docker passa a resolvê-lo, o health check passa e ele
entra no ciclo: `01 03 02 04 01 03 02 04…`. Para uma 5ª instância, acrescente um bloco `api-05` no compose e uma
linha `server api-05 api-05:8000` no `haproxy.cfg`.

**6. Evidência nos logs:**
```bash
docker compose logs -f haproxy                  # cada linha mostra a instância escolhida: "api/api-02 ... GET /api/health"
docker compose logs -f api-01 api-02 api-03     # o log de acesso de cada instância, prefixado pelo nome do serviço
```

**Prova negativa:** acessando uma instância diretamente, o indicador nunca muda. Como as instâncias não publicam
porta, o acesso direto é feito de dentro do container:
```bash
docker compose exec api-02 python -c "import urllib.request as u; [print(u.urlopen('http://localhost:8000/api/health').headers['X-Served-By']) for _ in range(6)]"
# api-02 api-02 api-02 api-02 api-02 api-02
```

### Sessões e estado em memória

O contador de `/api/instancia` fica **em memória, de propósito**: cada instância tem o seu, e ele "pula" conforme
o balanceador alterna. É o problema clássico de estado local numa aplicação balanceada. O conversor não sofre
disso porque todo estado relevante (jobs, arquivos, fila) está fora das instâncias. Sticky sessions
(`balance source` ou cookie no HAProxy) seriam a alternativa para uma aplicação que guardasse sessão em memória,
com o custo de distribuir pior a carga e perder a sessão quando a instância cai.

### Limitações e evolução
- **O HAProxy é ponto único de falha.** Em produção: dois balanceadores com IP virtual (keepalived/VRRP) ou um
  balanceador gerenciado da nuvem.
- **Mais instâncias:** hoje cada uma é um bloco no compose e uma linha no `haproxy.cfg`. Com Docker Swarm ou
  Kubernetes, `replicas: N` e um Service fariam a descoberta automaticamente. No HAProxy, `server-template` com
  descoberta por DNS também evitaria editar a configuração.
- **Auto scaling:** escalar as instâncias da API pela taxa de requisições (e os workers pelo tamanho da fila, com
  KEDA no Kubernetes).
- **Política de distribuição:** `leastconn` seria melhor que round-robin se as requisições tivessem durações muito
  diferentes, como uploads grandes misturados com consultas de status.
- **HTTPS:** terminação TLS no HAProxy.

## Estrutura

```
haproxy/    configuração do balanceador (único ponto de entrada)
api/        API de ingestão (producer), em 3 instâncias
worker/     consumer de conversão (FFmpeg + Pillow)
notifier/   consumer do evento de conclusão (e-mail)
common/     contrato: config, formatos, topologia do RabbitMQ, acesso ao banco/MinIO
frontend/   página estática (nginx)
db/         schema SQL
scripts/    amostras, benchmark e teste de distribuição do balanceador
tests/      testes do publisher, dos consumers e do balanceamento (pytest)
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
