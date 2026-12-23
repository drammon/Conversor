#!/usr/bin/env bash
# Uso: scripts/benchmark.sh <N pedidos> <arquivo> <formato destino>
# Ex.: scripts/benchmark.sh 10 samples/video.mp4 avi
# Rode com 1 worker e depois com N (docker compose up -d --scale worker=N) e compare os tempos.
API=${API:-http://localhost:8080}   # entra pelo HAProxy, como o usuário
N=${1:-10}; FILE=${2:-samples/video.mp4}; TARGET=${3:-avi}
IDS=(); START=$(date +%s)
for i in $(seq 1 "$N"); do
  ID=$(curl -s -F "file=@$FILE" -F "targetFormat=$TARGET" -F "email=bench@exemplo.com" "$API/api/jobs" \
       | sed -E 's/.*"jobId":"([^"]+)".*/\1/')
  IDS+=("$ID")
done
echo "$N pedidos aceitos em $(( $(date +%s) - START ))s"
while true; do
  pend=0
  for id in "${IDS[@]}"; do
    s=$(curl -s "$API/api/jobs/$id")
    case "$s" in *'"status":"CONCLUIDO"'*|*'"status":"ERRO"'*) ;; *) pend=$((pend+1));; esac
  done
  [ "$pend" -eq 0 ] && break
  sleep 1
done
TOTAL=$(( $(date +%s) - START ))
echo "TEMPO TOTAL: ${TOTAL}s para $N conversões (throughput: $(echo "scale=2; $N/$TOTAL" | bc 2>/dev/null || echo ?) conv/s)"
