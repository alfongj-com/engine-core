# Deploy a signer pool with Docker Compose

[The Compose file](../compose.yaml) runs one Engine owner and a private
Redis primary. Three named volumes hold the private keys, the independent
SQLite journal and Redis AOF data. The server can only read the keys. A
separate provisioning command runs without a network. Only the API port is
published, on host loopback. All three containers drop capabilities,
disallow privilege escalation and run with read-only root filesystems.
Each gets 32 MiB of temporary scratch space. The production target omits
the validator and demo tools.

You need Docker with Compose 2.24+, OpenSSL, curl 7.76+ and your own RPC endpoints. For a
disposable chain with automatic test funding, use the
[isolated Compose demo](../LOCAL_TESTING.md#fastest-end-to-end-check).
The demo image includes Anvil, Redis and Python. This deployment uses the
production image and its own Redis service.
Run the commands below from the repository root. Keep the same Compose
project name and storage on every restart. Changing the project name
selects different volumes.

## 1. Create private settings for Engine and Redis

```sh
export COMPOSE_PROJECT_NAME=engine-payments
export ENGINE_ENV_FILE="$HOME/.config/engine/payments.env"
umask 077
mkdir -p "$(dirname "$ENGINE_ENV_FILE")"
(
  set -Ce
  test ! -e "$ENGINE_ENV_FILE" && test ! -e "$ENGINE_ENV_FILE.redis" || exit 1
  redis_password="$(openssl rand -hex 32)"
  signing_token="$(openssl rand -hex 32)"
  diagnostic_password="$(openssl rand -hex 32)"
  {
    printf 'ENGINE_SIGNING_TOKEN=%s\n' "$signing_token"
    printf 'APP__REDIS__URL=redis://:%s@redis:6379/0\n' "$redis_password"
    printf 'APP__SERVER__DIAGNOSTIC_ACCESS_PASSWORD=%s\n' "$diagnostic_password"
    echo 'APP__QUEUE__EXECUTION_NAMESPACE=payments'
    echo 'ENGINE_SIGNER_POOLS_FILE=/app/keys/payments.pool.json'
  } > "$ENGINE_ENV_FILE"
  printf 'REDIS_PASSWORD=%s\n' "$redis_password" > "$ENGINE_ENV_FILE.redis"
)
```

Run this block once. It refuses to overwrite existing files. Keep both
files private. The companion `.redis` file gives only the password to
Redis. The bundled primary refuses to start without a 64-digit hexadecimal
password. Compose configuration output and container metadata may contain
credentials. Restrict access to both and to the Docker socket. The signing
token authorizes spending from every member. Use a secret manager in production.

**External Redis** can replace the bundled service. Set `APP__REDIS__URL` in
`ENGINE_ENV_FILE` to the authenticated endpoint. Use a dedicated primary
with durable AOF and no eviction. Keep the link private and encrypted
outside the host. Omit the companion file and Redis start commands in that
case. Use the Engine commands below with `--no-deps`. Changing endpoints
on an existing deployment requires [recovery](../docs/operations.md#restart-and-recovery).

**Bundled Redis** uses AOF with a sync on every write, `noeviction` and
512 MiB of dataset memory inside a 2 GiB container by default. Set
`ENGINE_REDIS_MAXMEMORY_MB` (positive integer) and
`ENGINE_REDIS_CONTAINER_MEMORY` (for example `4g`) in the Compose shell
to resize both. Leave room for buffers and AOF rewrites. Monitor used
memory, rejected writes, disk space and container memory. Stop intake
before reaching the limit. Memory pressure can reject writes, including
queue transitions. Reconcile any uncertain IDs and preserve both stores
before restarting. See [Redis memory policy](https://redis.io/docs/latest/develop/reference/eviction/).

**Upgrading an existing installation** requires adding the same fresh
password to the URL and companion file. Drain traffic, stop Engine, back up
all volumes and check the data volume is writable by the image's `redis` user.
Recreating Redis changes its process identity. Follow the reattachment
procedure below before starting Engine. Do not reinitialize the journal.

Edit the file to add reachable endpoints. For example, the following settings
assume local test services named `anvil` and `validator` attached to the
`engine-payments_default` network. Engine's own loopback refers to the
container. Replace these settings for your networks. Use the numeric EVM
chain ID and a [qualified finality policy](../docs/design/chain-compatibility.md).
Public Solana clusters have configured defaults.

```dotenv
APP__EVM_RPC__ENDPOINTS__31337__URL=http://anvil:8545
APP__EVM_RPC__ENDPOINTS__31337__FINALITY__MODE=depth
APP__EVM_RPC__ENDPOINTS__31337__FINALITY__CONFIRMATIONS=2
APP__SOLANA__LOCAL__HTTP_URL=http://validator:8899
APP__SOLANA__LOCAL__WS_URL=ws://validator:8900
```

## 2. Create addresses

```sh
docker compose --profile tools config --quiet
docker compose build engine
docker compose run --rm pool generate --name payments --evm 4 --solana 4 \
  --out /app/keys/payments.pool.json
docker compose run --rm pool inspect --file /app/keys/payments.pool.json
```

Both commands print the public addresses. Omit a chain family you don't
use. The private file is plaintext inside the keys volume. Make an encrypted
backup and verify that you can recover the same roster. Fund every member
and grant it the permissions your operations need. To [check every native
balance](../docs/signer-pools.md#check-balances-before-sending-traffic),
pipe `docker compose run --rm -T pool inspect --file /app/keys/payments.pool.json`
into the checker on a host with access to the RPC.

## 3. Initialize once, then start

```sh
docker compose up -d --wait redis
# Only on a fresh deployment with a new journal and empty namespace.
docker compose run --rm --no-deps engine --initialize-recovery

docker compose up -d --wait --no-deps engine
curl --fail --retry 25 --retry-delay 1 --retry-all-errors --max-time 5 \
  --retry-max-time 40 http://127.0.0.1:8080/health
```

The health check retries while the container opens its listener. Apply
these curl options only to the read-only health check. Follow the
[retry rules](../docs/signer-pools.md#retry-rules) for submissions.

Use [the pool API](../docs/signer-pools.md#3-submit-and-follow-an-operation)
to submit operations and read outcomes. Supply the signing token from your
secret store. You can set `ENGINE_HOST_PORT` in the shell before starting
Compose to change the host port. Keep the API behind a private, authenticated
boundary.

## Restart and recovery

The Engine service uses [Docker’s `on-failure:3` policy](https://docs.docker.com/engine/containers/start-containers-automatically/).
After an unexpected nonzero exit, Docker can retry the same container up
to three times. It uses the same keys, journal and Redis endpoint. Engine
still checks continuity before working. There is no automatic initialization,
reattachment or key replacement.

A clean stop, a Docker daemon restart, an unresponsive process and
exhausted retries need operator attention. Check `docker compose ps -a`
and monitor `/health`. To diagnose a repeated failure, stop Engine with
`docker compose stop engine` and [preserve the stores](../docs/operations.md#restart-and-recovery).
Use one supervisor for the owner. Keep Redis stopped after data loss
until you have established which data and journal belong together.

In a fresh shell, export the same `COMPOSE_PROJECT_NAME` and
`ENGINE_ENV_FILE` as above. For an Engine-only restart, run
`docker compose restart --no-deps engine`. To deploy a new build, drain
incoming traffic, stop Engine, rebuild and use `up` to recreate it.

```sh
docker compose stop engine
docker compose build engine
docker compose up -d --wait --no-deps engine
```

To rotate `ENGINE_SIGNING_TOKEN`, stop traffic and Engine, replace the
secret in `ENGINE_ENV_FILE` and run
`docker compose up -d --no-deps --force-recreate engine`.
A plain `restart` keeps the container's original environment. Check that
the new token can read `GET /v1/pools` and the old one fails before
resuming traffic. Rotation preserves previously admitted work.

If Redis restarted, review [the recovery procedure](../docs/operations.md#restart-and-recovery).
Only after verifying the primary, data, marker and journal are intact, and
with Engine stopped, run `docker compose run --rm --no-deps engine --reattach-recovery`
then start Engine. Never repeat initialization or remove the volumes to
clear an error. Never authorize spending from an old copy of the journal.

For offline journal inspection with the owner stopped, run

```sh
docker compose run --rm --no-deps --entrypoint /app/engine-recovery engine \
  status --path /app/data/recovery.sqlite
```

## Add addresses

```sh
docker compose run --rm pool extend --file /app/keys/payments.pool.json \
  --name payments --evm 4 --solana 4 --out /app/keys/next.pool.json
```

Back up the new file and fund the new addresses. Drain traffic and stop
Engine. Set `ENGINE_SIGNER_POOLS_FILE=/app/keys/next.pool.json` in the
environment file and run `docker compose up -d --no-deps --force-recreate engine`.
Verify the public roster at `GET /v1/pools` before resuming traffic.
Existing IDs keep their original senders.

The same `pool` service accepts [drain, resume, retire and add](../docs/signer-pools.md#pause-and-resume-individual-addresses).
Use paths inside `/app/keys` and a new output file for each command. A
draining key can still sign for existing IDs. Check
[`GET /v1/pools/payments/activity`](../docs/signer-pools.md#check-for-unfinished-work)
before retiring a member. Keep the old file available until every uncertain
transaction is reconciled.
