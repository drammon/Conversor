#!/usr/bin/env bash
# Teste de distribuição em volume: dispara N requisições ao balanceador e conta
# quantas cada instância atendeu (pelo cabeçalho X-Served-By).
# Uso: scripts/lb-test.sh [N] [URL]      ex.: scripts/lb-test.sh 100
N=${1:-100}
URL=${2:-http://localhost:8080/api/health}

for _ in $(seq 1 "$N"); do
  curl -s -o /dev/null -D - --max-time 5 "$URL" \
    | tr -d '\r' | awk -F': ' 'tolower($1)=="x-served-by"{print $2; found=1} END{if(!found) print "(falha)"}'
done > /tmp/lb-test.$$

echo "Primeiras respostas: $(head -n 12 /tmp/lb-test.$$ | paste -sd ' ' | sed 's/ / -> /g')"
echo
echo "Distribuição de $N requisições em $URL"
sort /tmp/lb-test.$$ | uniq -c | awk -v n="$N" '{printf "%-16s %4d  (%5.1f%%)\n", $2, $1, 100*$1/n}'
rm -f /tmp/lb-test.$$
