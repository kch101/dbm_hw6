#!/bin/sh
set -eu

prefix=${1:-}
case "$prefix" in
    ''|*[!a-zA-Z0-9_-]*) echo "Использование: $0 <префикс>" >&2; exit 2 ;;
esac

BS=${BS:-kafka-1:9092,kafka-2:9092,kafka-3:9092}
if command -v kafka-topics.sh >/dev/null 2>&1; then
    kt=kafka-topics.sh
else
    kt=${KAFKA_HOME:-/opt/kafka}/bin/kafka-topics.sh
fi

for topic in transfers "$prefix.ledger" "$prefix.balances" "$prefix.duplicates"; do
    "$kt" --bootstrap-server "$BS" --delete --if-exists --topic "$topic"
done

for topic in transfers "$prefix.ledger" "$prefix.balances" "$prefix.duplicates"; do
    tries=0
    while "$kt" --bootstrap-server "$BS" --list | grep -Fxq "$topic"; do
        tries=$((tries + 1))
        if [ "$tries" -ge 30 ]; then echo "Топик $topic не удалился" >&2; exit 1; fi
        sleep 1
    done
    if [ "$topic" = "$prefix.balances" ]; then
        policy=compact
    else
        policy=delete
    fi
    "$kt" --bootstrap-server "$BS" --create --topic "$topic" \
        --partitions 6 --replication-factor 3 \
        --config min.insync.replicas=2 \
        --config cleanup.policy="$policy" \
        --config retention.ms=-1
done
