#!/bin/sh
# Run a built flo image as its users do, and check what it says and serves:
# packaging/image-smoke.sh <image>
# io_uring, which flo needs, is blocked by Docker's default seccomp profile.
set -eu
image=$1
name=flo-image-smoke-$$
trap 'docker rm -f -v "$name" >/dev/null 2>&1 || true' EXIT
fail() { echo "FAIL: $*" >&2; docker logs "$name" 2>&1 | tail -30 >&2 || true; exit 1; }

echo "== without the declaration it stops, and prints the line to add"
docker run -d --name "$name" --security-opt seccomp=unconfined "$image" >/dev/null
for _ in $(seq 1 60); do
    [ "$(docker inspect -f '{{.State.Running}}' "$name")" = true ] || break
    sleep 0.5
done
[ "$(docker inspect -f '{{.State.Running}}' "$name")" = false ] || fail "it started without FLO_PLAINTEXT_CLIENTS"
code=$(docker inspect -f '{{.State.ExitCode}}' "$name")
[ "$code" = 2 ] || fail "it exited $code, not 2"
docker logs "$name" 2>&1 | grep -qF 'docker run -e FLO_PLAINTEXT_CLIENTS=trusted-network' || fail "it didn't print the -e line"
docker rm -f -v "$name" >/dev/null

echo "== the image doesn't declare it itself"
docker image inspect -f '{{json .Config.Env}}' "$image" | grep -q FLO_PLAINTEXT_CLIENTS && fail "the image sets FLO_PLAINTEXT_CLIENTS"
docker image inspect -f '{{json .Config.Env}}' "$image" | grep -q FLO_CLUSTER_CLIENT_KEYS && fail "the image sets FLO_CLUSTER_CLIENT_KEYS"

echo "== with it, the image is healthy, serves its published ports, and asks clients for a key"
FLO_ADMIN_KEY=$(docker run --rm "$image" auth key generate)
export FLO_ADMIN_KEY
FLO_API_KEY=$FLO_ADMIN_KEY
export FLO_API_KEY
docker run -d --name "$name" --security-opt seccomp=unconfined -e FLO_PLAINTEXT_CLIENTS=trusted-network \
    -e FLO_ADMIN_KEY \
    -p 127.0.0.1::9000 -p 127.0.0.1::9001 "$image" >/dev/null
for _ in $(seq 1 60); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' "$name")" = healthy ] && break
    sleep 1
done
[ "$(docker inspect -f '{{.State.Health.Status}}' "$name")" = healthy ] || fail "it isn't healthy"
metrics=$(docker port "$name" 9001/tcp | head -1)
curl -sf "http://$metrics/ready" >/dev/null || fail "/ready doesn't answer on the published metrics port"
curl -s "http://$metrics/status" | grep -q '"clients"' && fail "/status was served without a key"
curl -sf -H "Authorization: Bearer $FLO_API_KEY" "http://$metrics/status" | grep -qF '"clients":"unencrypted"' || fail "/status doesn't say clients are unencrypted"
# From a second container, through the published address's network path.
ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$name")
if said=$(docker run --rm "$image" kv set smoke works -e "$ip:9000" 2>&1); then fail "it served a client without a key"; fi
echo "$said" | grep -qF 'needs an API key' || fail "a client without a key was told: $said"
docker run --rm -e FLO_API_KEY -e FLO_PLAINTEXT_CLIENTS=trusted-network "$image" kv set smoke works -e "$ip:9000" >/dev/null
got=$(docker run --rm -e FLO_API_KEY -e FLO_PLAINTEXT_CLIENTS=trusted-network "$image" kv get smoke -e "$ip:9000" -o raw)
[ "$got" = works ] || fail "read back '$got' from another container, not 'works'"
docker logs "$name" 2>&1 | grep -qF 'the client port on 0.0.0.0 encrypts nothing' || fail "the start didn't say what the port exposes"
echo "OK"
