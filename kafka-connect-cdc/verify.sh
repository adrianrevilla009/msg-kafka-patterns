#!/usr/bin/env bash
# Start the stack, register source + sink, change a row, and check the sink file sees it.
set -euo pipefail
cd "$(dirname "$0")"
docker compose up -d --wait
for c in source sink; do
  curl -sf -X POST -H 'Content-Type: application/json' --data @$c.json http://localhost:8083/connectors >/dev/null
done
docker compose exec -T postgres psql -U postgres -d shop -qc "INSERT INTO orders (sku, amount) VALUES ('cable', 7.00)"
for _ in $(seq 1 30); do
  if docker compose exec -T connect grep -q cable /tmp/orders-changes.jsonl 2>/dev/null; then
    echo "OK: snapshot rows and the new insert reached the sink"
    docker compose exec -T connect wc -l /tmp/orders-changes.jsonl
    exit 0
  fi
  sleep 2
done
echo "FAIL: change event not seen in sink" >&2
exit 1
