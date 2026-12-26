# Docker Compose Example

Run Flo with Docker Compose using the pre-built image from GitHub Container Registry.

## Quick Start

Clients need a key. Make the first admin's, keep it in `.env` beside
`docker-compose.yml`, and start:

```bash
(umask 077; echo "FLO_ADMIN_KEY=$(docker run --rm ghcr.io/floruntime/flo:latest auth key generate)" > .env)
docker compose up -d
```

Use Flo from this host with that key:

```bash
export FLO_API_KEY=$(sed -n 's/^FLO_ADMIN_KEY=//p' .env)
flo kv set hello world
```

The first start also leaves that key in the volume. You have it in `.env`, so delete
the file:

```bash
docker compose exec flo rm /data/flo/admin.key
```

Give each program a key of its own, for its own namespaces, with `flo auth`,
which talks to the server from inside the container:

```bash
docker compose exec -u flo flo flo auth principal create orders-app writer:orders -c /etc/flo/flo.toml
docker compose exec -u flo flo flo auth key create orders-app -c /etc/flo/flo.toml
```

## Ports

| Port | Service |
|------|---------|
| 9000 | Wire protocol (clients, SDKs, CLI), published on this host only |
| 9001 | Prometheus metrics and health, published on this host only |

The web console has no login yet, so it isn't here: it runs only with
`flo server start --dev`, on your own machine.

Nothing is encrypted, clients' keys included. The server listens
beyond the container only because `docker-compose.yml` sets
`FLO_PLAINTEXT_CLIENTS=trusted-network`, which says that only trusted hosts can
reach its ports. To serve other hosts, publish on a private address and keep
that true.

## Configuration

Edit `flo.toml` to customize. Changes require a restart:

```bash
docker compose restart
```

## Data

Data is stored in the `flo-data` Docker volume. To inspect:

```bash
docker volume inspect flo-data
```

A server refuses a volume written by an older Flo and exits with code 78;
`restart: unless-stopped` then restarts it in a loop. There is no migration:
stop the service and empty the volume, then start it again:

```bash
docker compose stop flo
docker compose run --rm flo server wipe -c /etc/flo/flo.toml --yes
docker compose start flo
```

## Logs

```bash
docker compose logs -f flo
```
