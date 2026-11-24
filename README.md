# Mini Data Platform

Simulated business process → PostgreSQL → Debezium → Kafka (+ Schema Registry) → Spark Structured Streaming
→ MinIO (Delta Lake), all in Docker. Built by a team of AI agents (Claude Code) following the data-team
roles and handovers from the course – see [docs/team.md](docs/team.md) and [docs/agent-log.md](docs/agent-log.md).

## Status
- [x] Task 1 – Python simulator → PostgreSQL
- [ ] Task 2 – Debezium CDC
- [ ] Task 3 – Kafka + Schema Registry + consumer
- [ ] Task 4 – Spark Structured Streaming
- [ ] Task 5 – MinIO + Delta Lake
- [ ] Task 6 – Automation & reliability

## Architecture
_To be completed by the agents (diagram + description)._

## Deploy from scratch
_Current scope: Task 1 (`postgres` + `simulator`). Later tasks extend this section; the full version comes in Task 6._

**Prerequisites**
- Docker Engine with the Compose v2 plugin (`docker compose version`), `make` (optional), ~1 GB free RAM for Task 1
  (the full stack later needs 6–8 GB).
- Your user can run Docker: on Fedora either add it to the `docker` group
  (`sudo usermod -aG docker $USER`, then log out and in) or prefix the commands with `sudo`.
- Fedora / SELinux: the bind mount `./data` uses the shared label `:z` in `docker-compose.yml` (Docker relabels
  the directory as `container_file_t` without a per-container MCS category, so several containers and parallel
  stacks can read it; the private `:Z` would let only the last container that mounted it read it), so no manual
  `chcon` is needed.
- Free host port `5432` on `127.0.0.1` (or set `POSTGRES_HOST_PORT` in `.env`).

**Steps**
```bash
git clone <repo-url> mini-data-platform && cd mini-data-platform
cp .env.example .env            # then edit .env and set your own POSTGRES_PASSWORD
docker compose up -d --build    # or: make up
docker compose ps               # postgres and simulator should become "(healthy)"
```
Compose refuses to start if `POSTGRES_USER` or `POSTGRES_PASSWORD` is missing (`required variable ... is missing`).

**Check that it works**
```bash
docker compose logs simulator | grep -i loaded     # loaded 60 / 40 / 120 rows into customers / products / orders
make psql                                          # interactive psql inside the container
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SHOW wal_level"'   # logical
docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT max(order_id) FROM orders"'  # grows over time
```

**Simulator settings** (in `.env` or per command; see `docs/specs/task-1.md` for all values):
```bash
SIM_MODE=demo docker compose up -d --force-recreate simulator     # faster events for a demo
SIM_MAX_EVENTS=50 docker compose up -d --force-recreate simulator # stop after 50 events, stay idle
RESET_DATA=true docker compose up -d --force-recreate simulator   # reload the seed once ...
docker compose up -d --force-recreate simulator                   # ... then IMMEDIATELY recreate without it
```
> **Warning – `RESET_DATA=true` sticks to the container.** Compose bakes the value into the container when it is
> created. Every automatic restart of that container (`restart: unless-stopped`, e.g. after a Postgres restart makes
> the simulator exit 1, or a host reboot) drops the 3 tables and reloads the seed **again**, until the container is
> recreated without the variable. So: set it for one run only (on the command line, never in `.env`), check the log
> for `RESET_DATA=true: dropped 3 tables`, then run the second command above. Verify with
> `docker compose exec simulator env | grep RESET_DATA` → `RESET_DATA=false`.
> The same applies to any `SIM_*` override set on the command line: it stays until the next recreate.

**Everyday commands**

| What | Command |
|---|---|
| Start / rebuild | `make up` (`docker compose up -d --build`) |
| Stop, keep data | `make down` (`docker compose down`) |
| Stop and delete all data of this project | `make reset` (`docker compose down -v`) |
| Clean-start test | `make clean-start` (`docker compose down -v && docker compose up -d --build`) |
| Logs | `make logs` or `make logs SVC=simulator` |
| Status / health | `make ps` |

**Common problems**
- `port is already allocated` → another Postgres uses 5432: set `POSTGRES_HOST_PORT=55432` in `.env`.
- `permission denied while trying to connect to the Docker daemon socket` → see the `docker` group note above.
- `Permission denied` reading `/data/*.csv` on Fedora → the `:z` label is missing from a modified compose file, or
  someone mounted `./data` with the private `:Z` elsewhere (check `ls -Z data/`: expected `...:container_file_t:s0`
  without `:cNNN,cNNN`); fix the mount and recreate the container. Note: Docker CE on Fedora runs **without**
  SELinux support by default (`docker info` lists no `selinux` security option); then the label is not applied,
  `ls -Z data/` keeps `user_home_t` and containers are not confined, so this error cannot occur. The `:z` matters
  for engines with SELinux enabled (Podman, or Docker with `"selinux-enabled": true` in `/etc/docker/daemon.json`).
- Simulator restarting → `docker compose logs simulator`; exit code 2 = invalid config / CSV contract, 1 = DB unreachable.
  Exit 2 is not fixed by restarting: correct `.env` / the CSV, then `docker compose up -d --force-recreate simulator`.
- Seed data reloaded unexpectedly / orders back to 120 → the container was created with `RESET_DATA=true`
  (see the warning above); recreate it without the variable.
- Full runbook and the last clean-start test result: [docs/handovers/task-1-release.md](docs/handovers/task-1-release.md).
- Data volume is `pg_data` (named volume `mini-data-platform_pg_data`); it survives `down` and is removed only by `down -v`.

## Reading data from MinIO
_To be completed in Task 5._

## How this project was built
See [docs/team.md](docs/team.md) (roles, RACI), `docs/specs/` (specifications), `docs/adr/` (decisions),
`docs/handovers/` (reviews and releases), and [docs/agent-log.md](docs/agent-log.md).
