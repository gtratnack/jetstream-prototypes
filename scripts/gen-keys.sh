#!/bin/sh
# Generate dev NKeys: seeds into secrets/, public keys into .env (both gitignored).
# Uses the nats-box image, so no local NATS tooling is needed. Run from anywhere.
set -eu
cd "$(dirname "$0")/.."
if [ -e .env ]; then echo ".env exists; delete it and secrets/ to regenerate"; exit 0; fi
umask 077
mkdir -p secrets
: > .env.tmp

gen() { # gen <name> <user|account> <ENV_VAR>
  out=$(podman run --rm docker.io/natsio/nats-box:latest nk -gen "$2" -pubout)
  echo "$out" | sed -n 1p > "secrets/$1.nk"
  echo "$out" | sed -n 2p > "secrets/$1.pub"
  echo "$3=$(cat "secrets/$1.pub")" >> .env.tmp
}
gen issuer       account ISSUER_PUB
gen auth         user    AUTH_NKEY
gen admin        user    ADMIN_NKEY
gen orchestrator user    ORCHESTRATOR_NKEY
gen processor    user    PROCESSOR_NKEY
mv .env.tmp .env
echo "wrote .env and secrets/"
