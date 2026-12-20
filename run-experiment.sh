#!/bin/sh
set -eu
prefix=${1:-}
case "$prefix" in
    eos|alos) ;;
    *) echo "Использование: $0 eos|alos" >&2; exit 2 ;;
esac
mkdir -p "results/$prefix"
events="results/$prefix/failures.txt"
: > "$events"
stamp() { date -u '+%Y-%m-%dT%H:%M:%SZ'; }

docker compose run --rm tools generate.sh > "results/$prefix/generate.log" 2>&1 &
generator=$!
echo "$(stamp) started: docker compose run --rm tools generate.sh (pid $generator)" >> "$events"

sleep 45
kill -0 "$generator" 2>/dev/null || { echo "Поставщик уже завершился" >&2; exit 1; }
echo "$(stamp) docker kill hw-transfers-streams-1" >> "$events"
docker kill hw-transfers-streams-1 >> "$events"
sleep 20
echo "$(stamp) docker start hw-transfers-streams-1" >> "$events"
docker start hw-transfers-streams-1 >> "$events"

sleep 45
kill -0 "$generator" 2>/dev/null || { echo "Поставщик уже завершился" >&2; exit 1; }
echo "$(stamp) docker kill hw-transfers-streams-1" >> "$events"
docker kill hw-transfers-streams-1 >> "$events"
sleep 20
echo "$(stamp) docker start hw-transfers-streams-1" >> "$events"
docker start hw-transfers-streams-1 >> "$events"

wait "$generator"
echo "$(stamp) supplier finished" >> "$events"
docker compose logs --no-color streams > "results/$prefix/streams.log" 2>&1
if ! grep -q 'в топике transfers записей: 8949$' "results/$prefix/generate.log"; then
    echo "Поставщик не записал все 8949 сообщений; опыт недействителен" >&2
    exit 1
fi
