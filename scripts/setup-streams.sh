#!/bin/sh
# Idempotently create the streams. Run by the `setup` service in docker-compose (nats-box image),
# or by hand: NATS_URL=nats://localhost:4222 NATS_NKEY=secrets/admin.nk ./scripts/setup-streams.sh
set -eu
URL="${NATS_URL:-nats://nats:4222}"
NKEY="${NATS_NKEY:-/secrets/admin.nk}"

ensure() {
  name="$1"; shift
  if nats --server "$URL" --nkey "$NKEY" stream info "$name" >/dev/null 2>&1; then
    echo "stream $name exists"
  else
    nats --server "$URL" --nkey "$NKEY" stream add "$name" "$@" --defaults
  fi
}

# Commands from the UI: each is handled once by the orchestrator, then removed.
ensure COMMANDS --subjects "cmd.>" --storage file --retention work --replicas 1

# Domain events: kept so they can be replayed. Dedup window guards against producer retries.
ensure EVENTS --subjects "evt.>" --storage file --retention limits --max-age 24h \
  --dupe-window 2m --replicas 1
