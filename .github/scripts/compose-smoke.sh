#!/usr/bin/env bash
# Exercise the built image in an isolated Compose project with disposable keys.
set -euo pipefail
umask 077
scratch="$(mktemp -d)"
COMPOSE_PROJECT_NAME="engine-check-$(openssl rand -hex 12)"
export COMPOSE_PROJECT_NAME
export ENGINE_ENV_FILE="$scratch/engine.env"
export ENGINE_HOST_PORT=18609
export COMPOSE_FILE="$PWD/compose.yaml"
token="$(openssl rand -hex 32)"
redis_password="$(openssl rand -hex 32)"
export ENGINE_REDIS_MAXMEMORY_MB=384
{
  printf 'ENGINE_SIGNING_TOKEN=%s\n' "$token"
  printf 'APP__SERVER__DIAGNOSTIC_ACCESS_PASSWORD=%s\n' "$(openssl rand -hex 32)"
  echo 'ENGINE_SIGNER_POOLS_FILE=/app/keys/payments.pool.json'
  echo 'APP__QUEUE__EXECUTION_NAMESPACE=payments'
  printf 'APP__REDIS__URL=redis://:%s@redis:6379/0\n' "$redis_password"
} > "$ENGINE_ENV_FILE"

cleanup_compose_check() {
  docker compose --profile tools down -v --remove-orphans || true
  rm -rf "$scratch"
}
trap cleanup_compose_check EXIT

check_engine() {
  local base="http://127.0.0.1:$ENGINE_HOST_PORT"
  # Docker's port can reset a connection while the server is still starting.
  curl --silent --fail --retry 25 --retry-delay 1 --retry-all-errors --max-time 5 \
    --retry-max-time 40 "$base/health" --output /dev/null
  printf 'x-engine-signing-token: %s\n' "$token" |
    curl --fail --silent --show-error --header @- "$base/v1/pools" |
    jq -e --slurpfile roster "$scratch/roster" '.result == $roster[0]'
  case "$(curl --silent --output /dev/null --write-out '%{http_code}' "$base/v1/pools")" in
    400|401|403) ;;
    *) echo 'Expected a missing signing token to be rejected' >&2; return 1 ;;
  esac
  docker compose exec -T engine /bin/sh -ec '
    test "$(id -u)" != 0 && test -w /app/data && test ! -w /app/keys &&
    test -r "$ENGINE_SIGNER_POOLS_FILE" && test "$(stat -c %a "$ENGINE_SIGNER_POOLS_FILE")" = 600'
}

# External deployments can omit the bundled Redis password file.
echo 'APP__REDIS__URL=redis://external.invalid:6380/4' > "$scratch/external.env"
ENGINE_ENV_FILE="$scratch/external.env" docker compose --profile tools config --format json |
  jq -e '.services.engine.environment.APP__REDIS__URL=="redis://external.invalid:6380/4"'
printf 'REDIS_PASSWORD=%s\n' "$redis_password" > "$ENGINE_ENV_FILE.redis"
unset redis_password
docker compose --profile tools config --format json | jq -e '
  .services as $s |
  ($s.engine.build.target == "production") and
  ($s.pool.network_mode == "none") and
  ($s.redis.ports == null) and
  ($s.redis.environment.ENGINE_SIGNING_TOKEN == null) and
  ($s.engine.environment.REDIS_PASSWORD == null) and
  ([$s.engine,$s.pool,$s.redis] | all(
    .read_only and .init and .cap_drop == ["ALL"] and
    (.security_opt | index("no-new-privileges:true") != null) and
    (.tmpfs | any(contains("noexec") and contains("size=")))))'

docker compose run --rm --no-deps engine --help
docker compose run --rm --no-deps --entrypoint /app/engine-recovery engine --help
docker compose run --rm pool generate --name payments --evm 4 --solana 4 \
  --out /app/keys/payments.pool.json > "$scratch/roster"
jq -e 'length == 1 and (.[0].evm | length == 4) and (.[0].solana | length == 4)' "$scratch/roster"
docker compose run --rm pool inspect --file /app/keys/payments.pool.json | cmp "$scratch/roster" -

docker compose up -d --wait redis
docker compose exec -T redis /bin/sh -ec '
  test "$(id -u)" != 0
  test -w /data
  test "$(stat -c %a /tmp/redis.conf)" = 600
  redis-cli PING | grep -q NOAUTH
  export REDISCLI_AUTH="$REDIS_PASSWORD"
  redis-cli PING | grep -qx PONG
  redis-cli CONFIG GET maxmemory | grep -qx 402653184
  redis-cli CONFIG GET maxmemory-policy | grep -qx noeviction
  redis-cli CONFIG GET appendfsync | grep -qx always
  redis-cli CONFIG GET appendonly | grep -qx yes
'
docker compose run --rm --no-deps engine --initialize-recovery
docker compose up -d --wait --wait-timeout 90 --no-deps --no-build engine
check_engine
test "$(docker inspect --format '{{.HostConfig.RestartPolicy.Name}}:{{.HostConfig.RestartPolicy.MaximumRetryCount}}' \
  "$(docker compose ps -q engine)")" = on-failure:3
docker compose restart --no-deps engine
check_engine

docker compose run --rm pool extend --file /app/keys/payments.pool.json --name payments \
  --evm 4 --solana 4 --out /app/keys/next.pool.json > "$scratch/next"
jq -e --slurpfile old "$scratch/roster" '
  length == 1 and (.[0].evm | length == 8) and (.[0].solana | length == 8) and
  (($old[0][0].evm - .[0].evm) == []) and (($old[0][0].solana - .[0].solana) == [])
' "$scratch/next"
docker compose stop engine
mv "$scratch/next" "$scratch/roster"
sed -i 's|payments.pool.json|next.pool.json|' "$ENGINE_ENV_FILE"
docker compose up -d --wait --wait-timeout 90 --no-deps --no-build --force-recreate engine
check_engine

docker compose stop engine
docker compose restart redis
docker compose up -d --wait redis
docker compose run --rm --no-deps engine --reattach-recovery
docker compose up -d --wait --wait-timeout 90 --no-deps --no-build engine
check_engine
