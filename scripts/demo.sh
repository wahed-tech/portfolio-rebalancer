#!/usr/bin/env bash
#
# Runs the worked example from the assignment README end to end against a running
# service, and shows the trades it produced.
#
#   docker compose up -d
#   ./scripts/demo.sh
set -euo pipefail

API="${API:-http://localhost:8080}"
USER_ID="${USER_ID:-1}"

say() { printf '\n\033[1m%s\033[0m\n' "$1"; }

say "1. Create a portfolio — 60% stocks, 30% bonds, 10% gold"
# 409 just means the demo has been run before; the portfolio is already there and the
# rest of the script works exactly the same, so it is not worth failing over.
STATUS=$(curl -sS -o /dev/stderr -w '%{http_code}' -X POST "$API/portfolio" \
  -H 'Content-Type: application/json' \
  -d "{\"user_id\": \"$USER_ID\", \"allocation\": {\"stocks\": 60, \"bonds\": 30, \"gold\": 10}}")
echo
case "$STATUS" in
  201) ;;
  409) echo "(portfolio already exists — reusing it)" ;;
  *)   echo "unexpected status $STATUS creating the portfolio" >&2; exit 1 ;;
esac

say "2. The provider reports drift — stocks are now 70%, bonds 20%"
REQUEST_ID=$(curl -sS -X POST "$API/rebalance" \
  -H 'Content-Type: application/json' \
  -d "{\"user_id\": \"$USER_ID\", \"new_allocation\": {\"stocks\": 70, \"bonds\": 20, \"gold\": 10}}" |
  tee /dev/stderr |
  sed -n 's/.*"request_id":"\([^"]*\)".*/\1/p')

if [ -z "$REQUEST_ID" ]; then
  echo "could not read a request_id from the response" >&2
  exit 1
fi

say "3. Poll until the worker has finished (request $REQUEST_ID)"
for _ in $(seq 1 30); do
  BODY=$(curl -sS "$API/rebalance/$REQUEST_ID")
  case "$BODY" in
    *'"status":"completed"'*) echo "$BODY"; break ;;
    *'"status":"dead_letter"'*) echo "$BODY" >&2; exit 1 ;;
  esac
  sleep 0.5
done

say "Expected: SELL 10% of stocks, BUY 10% of bonds, nothing for gold"
