# ADR 0007: Task 7 – Streamlit dashboard on gold via delta-rs `QueryBuilder`, a gold-only read key, shared per-version cache

- Status: proposed (verdict APPROVED; pending Head of Data approval after Design)
- Date: 2026-12-06
- Task: 7
- Author: data-architect (agent), approved by: <human>

## Verdict

**APPROVED.** The spec (`docs/specs/task-7.md`: blocks 1–5, F1–F14, N1–N7, T7-AC1…AC20, Q1–Q9 decided) and the data
model (V1–V9, DR1–DR9) fit the platform. Build may start. Nothing **blocking** goes back to the `analyst` or the
`data-modeler`. Section 14 lists five non-blocking notes (helper forms, F3 wording, T7-AC10 evidence, the V5 VACUUM
remark, the T5-AC1 mask).

Every version below was checked today against PyPI, Docker Hub, the GitHub advisory database and the Delta/Streamlit
source. The decisive behaviours were run as **probes** (section 13) in throwaway containers on a private network
(`t7probe`): a MinIO from the project image with throwaway credentials, Delta tables written by the project Spark image
(Delta 3.2.1), and the candidate dashboard image. The running project stack was not touched; `.env` was not read; all
probe containers, the network and the image were removed afterwards.

Three facts from the probes shape the design:
1. delta-rs **`QueryBuilder`** (DataFusion) reads exactly and exits cleanly (15/15). The pyarrow paths
   (`to_pyarrow_table`, `to_pyarrow_dataset`) still abort the interpreter at exit (5 of 6 runs, `terminate called
   without an active exception`). R1 is solved by the read path, not by tolerating the abort.
2. A Streamlit 1.67.0 server that has run `QueryBuilder` reads stops on SIGTERM in < 1 s with **exit 0** (4/4).
3. Delta 3.2.1 on `s3a` writes **no** `VACUUM START/END` commits unless `spark.databricks.delta.vacuum.logging.enabled`
   is set (this project never sets it). DR1's `WRITE` filter is therefore defence in depth, not a live fix.

| # | Topic | Section |
|---|---|---|
| 1 | Image, base, packages, lock | 1 |
| 2 | Read path (delta-rs), S3 options, Delta protocol compatibility | 2 |
| 3 | Snapshot, shared cache, refresh, exactness | 3 |
| 4 | Process model, configuration, start/stop, R1 | 4 |
| 5 | Streamlit server settings (telemetry, no outbound call, errors) | 5 |
| 6 | MinIO read-only identity and policy (R5) | 6 |
| 7 | `.env`, `make env` append (Q7 b), R4 | 7 |
| 8 | Compose service | 8 |
| 9 | Probe, AppTest, unit tests, smoke-test section (R6) | 9 |
| 10 | Makefile, CI, README | 10 |
| 11 | Rulings on DR1–DR9 and R1–R7 | 11 |
| 12 | File ownership for Build | 12 |
| 13 | Probe results | 13 |
| 14 | Notes for other roles (non-blocking) | 14 |

## Context

Task 7 adds the consumer end of the platform (lecture 2, Flow B): a Streamlit page that reads **only** the gold layer
with a **dedicated read-only key**, shows M1–M11 with one definition each, refreshes itself, and states its own
freshness. Constraints:

- Course guide / CLAUDE.md: service `dashboard` on `127.0.0.1:8501`, the `deltalake` library, part of compose,
  healthcheck, pinned versions, README and smoke-test section, **no change to Tasks 1–6 data contracts**.
- Conventions (ADR 0006): anchor `x-service-defaults`, `mem_limit`, healthcheck, `restart: unless-stopped`,
  `stop_grace_period` ≤ 35 s, loopback ports, explicit image tags, no `container_name`; `make check` = 13 services.
- Known delta-rs issue (ADR 0005 D13): the pyarrow read paths abort at interpreter exit.
- MinIO is a source build of the last community release (ADR 0005 §1), access keys random (ADR 0006 B1, CVE-2026-41145
  / -40344). Users and policies are created by `minio-init` with `mc admin`.
- Memory: ≈ 1.8 GiB headroom under the 6 144 MiB stack limit (Task 6 release); N4 ≤ 512 MiB.
- A Streamlit script runs only per browser session, so a test without a browser needs a separate entry point (R6).

## Options

### O1. Read path from Delta to Python
1. **`DeltaTable` + `QueryBuilder` SQL projection → `pyarrow.table(reader)`** (Arrow C stream). Pros: no pyarrow
   dataset/filesystem bridge, clean exit (probe P5), exact `decimal128`, column projection pushed down. Cons:
   strings arrive as `string_view` (one `cast` needed); DataFusion SQL dialect.
2. `DeltaTable.to_pyarrow_table()` / `to_pyarrow_dataset()`. Pros: simplest API. Cons: aborts at exit (P5: 5/6), so
   every probe/test process may exit 134/139 and a crash on shutdown would be possible.
3. Spark (`spark-sql`) or DuckDB. Cons: Spark needs a JVM (≈ 1 GiB) and is not `deltalake`; DuckDB's delta extension
   downloads at runtime and is another engine (course guide names `deltalake`).

### O2. Auto-refresh and multi-session load
1. **`st.fragment(run_every=…)` around the page body + one process-wide cache object (`st.cache_resource`) that
   re-reads a table only when its Delta version changed.** Pros: built in (no component, no JS), keeps scroll
   position, N tabs → one read per interval, no threads. Cons: refresh is driven by an open browser (the timer runs in
   the frontend, probe P7), so nothing is read while nobody watches.
2. Background refresher thread inside the server. Pros: warm data, log lines without a browser. Cons: a thread that
   must be stopped on SIGTERM (R1 territory), and reads with no viewer.
3. `streamlit-autorefresh` (third-party component). Cons: extra JS dependency, reruns the whole page.

### O3. Policy shape for the read-only key (Q6 a)
1. **Two statements: `s3:ListBucket` on the bucket with `StringLike s3:prefix = gold/*`, `s3:GetObject` on
   `<bucket>/gold/*`.** Probed minimal (P9): delta-rs and `mc` work, `GetBucketLocation` is not needed.
2. Same plus `s3:GetBucketLocation` (spec F3 list). Pros: some generic S3 tools ask for the region. Cons: one action
   more than needed.
3. Whole-bucket read-only (Q6 b, rejected by the Head of Data).

### O4. New required `.env` keys on existing stacks (R4)
1. **`${DASHBOARD_S3_…:?…run make env}` (fail fast, like every other secret) + `make env` appends the missing keys
   (Q7 b).** Cons: until `make env` runs, every compose command on an old checkout fails with that message.
2. Optional keys (`:-`), `minio-init` skips the dashboard user when unset, the page shows "not configured". Pros: old
   `.env` keeps working. Cons: a silent misconfiguration, a second code path, against F4.

### O5. Tag of the changed MinIO image (`minio-init.sh` + a new policy file are baked in)
1. **Keep `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z`** (the tag names the server release, ADR 0005 §1;
   the server binary does not change). Upgrades use `--build` (already the documented path). Cons: a plain `up -d`
   on an old host reuses the old image until rebuilt (the dashboard then shows "access denied"; visible, not silent).
2. New tag (e.g. `…-mdp1.1.0`). Cons: breaks T5-AC1's exact image check and the Task 5 AC1 wording for a script change.

### O6. Charts
1. **Altair** (`st.altair_chart`), already a Streamlit dependency; bundled Vega renderer (no CDN); full control of
   sort order (`Unknown` last, lifecycle order of statuses). 2. Streamlit simple charts (`st.bar_chart`): no control of
   order/labels. 3. Plotly: an extra ~15 MB dependency.

### O7. Testing the page without a browser (R6)
1. **`streamlit.testing.v1.AppTest`** headless in a one-shot container of the dashboard image (P8: 0.3 s, 192 MiB),
   plus a JSON **probe** that runs the same functions. 2. Selenium/Playwright: a browser image of > 1 GB. 3. `curl`
   of the page: returns only the static shell, no panel.

### O8. Where the probe/AppTest run
1. **`docker compose run --rm --no-deps -T --entrypoint python dashboard -m …`**: own container and own 512 MiB limit.
2. `docker compose exec dashboard …` (spec helper): a second Python with pyarrow/DataFusion (≈ 190 MiB) inside the
   server's 512 MiB cgroup could OOM-kill the server (same lesson as Spark R12 / Task 3 F10).

## Decision

O1.1, O2.1, O3.1, O4.1, O5.1, O6.1, O7.1, O8.1. Details below are binding for Build.

### 1. Image, base, packages, lock

| Item | Decision |
|---|---|
| Base | `FROM python:3.11.18-slim-trixie@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34` (same tag as simulator/consumer, ADR 0001; pinned by index digest – the tag was rebuilt on 2026-11-28) |
| Top-level pins (`dashboard/requirements.in`) | `streamlit==1.67.0`, `deltalake==1.6.6`, `pyarrow==26.0.1`, `pandas==3.1.1`, `altair==6.3.0` (every package the code imports directly; nothing else is imported) |
| Lock (`dashboard/requirements.txt`) | generated **in the pinned base image** with `pip-tools==7.7.0`: `pip-compile --generate-hashes --allow-unsafe --strip-extras --no-emit-index-url -o requirements.txt requirements.in`. Probe P10: 38 packages, every line `==` + `--hash=sha256:…`. The header comment states the exact command. Regenerate only together with an ADR note |
| Install | `pip install --no-cache-dir --no-deps --require-hashes --only-binary=:all: -r requirements.txt`, then `pip check` in the same `RUN` (fails the build on a broken set). No compiler in the image |
| Why not the newest | `streamlit 1.68.0` (2026-12-01) and `pandas 3.1.2` (2026-11-30) are < 1 week old; `deltalake 1.7.0` (2026-11-22) shows the same exit abort (ADR 0005 D13) and 1.6.6 is the version the README already documents. Same "not too fresh" rule as ADR 0005 |
| Compatibility | streamlit 1.67.0 requires `pyarrow!=25.0.0,<27,>=12`, `pandas<4,>=1.5.3`, `altair<7,>=5` (PyPI metadata) → 26.0.1 / 3.1.1 / 6.3.0 fit; deltalake 1.6.6 needs Python ≥ 3.10 and `arro3-core` (resolved 0.9.1); all wheels are `manylinux` x86_64 / `abi3` (probe P10 install with `--only-binary`) |
| Advisories | GitHub advisory DB (pip): no open advisory for streamlit ≥ 1.54.0, pyarrow ≥ 23.0.1, starlette ≥ 1.3.1 (resolved 1.10.0), uvicorn ≥ 0.11.7 (resolved 0.55.0), deltalake, pandas, altair |
| Layout | `WORKDIR /app`; package `dashboard/dashboard/` → `/app/dashboard/`; tests `dashboard/tests/` → `/app/tests/` (baked in, like the consumer, for `make dashboard-test`); `dashboard/.streamlit/config.toml` → `/app/.streamlit/config.toml` (Streamlit reads `./.streamlit/config.toml` from the CWD) |
| User | non-root `uid 10001` (`useradd --no-create-home`), `ENV HOME=/tmp` |
| Env in the Dockerfile | `PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_DISABLE_PIP_VERSION_CHECK=1 TZ=UTC LANG=C.UTF-8` |
| `CMD` | `["python", "-m", "dashboard"]` (exec form, no `ENTRYPOINT`, so `--entrypoint python … -m dashboard.probe` works) |
| `HEALTHCHECK` | same test as compose (section 8) |
| Tag | `image: mini-data-platform-dashboard:1.1.0` (ADR 0006 O6: minor = new feature). Images whose content does not change keep `:1.0.0`; nothing is re-tagged (ADR 0006 A1: compare content, not tags) |
| `.dockerignore` | `__pycache__/`, `*.pyc`, `.pytest_cache/` |

### 2. Read path (delta-rs), S3 options, Delta protocol

- **Only these delta-rs calls are allowed:** `DeltaTable(uri, storage_options=…)`, `.version()`, `.history(limit)`,
  `.protocol()`, `.schema()`, `DeltaTable.is_deltatable(…)`, `deltalake.QueryBuilder().register(name, dt).execute(sql)`.
  **Forbidden:** `to_pyarrow_table`, `to_pyarrow_dataset`, `to_pandas` on a `DeltaTable`, `write_deltalake`, `optimize`,
  `vacuum`, `create`, `DeltaTable.update/delete/merge`. A unit test greps the package source for `to_pyarrow_` and
  `write_deltalake` and expects 0 hits (tests may use `write_deltalake` for local fixtures).
- **Projection = the V1 column list**, as SQL: `SELECT order_id, customer_key, … FROM t` (never `SELECT *`, so
  `customer_name`/`city` are never loaded). Result `pa.table(reader)` (the `RecordBatchReader` implements the Arrow C
  stream interface).
- **Normalise + contract check in one step:** compare the result schema with the V1 Arrow types, where `string_view`,
  `large_string` and `string` are equivalent; any other difference (missing column, other type, other decimal
  precision/scale) → contract mismatch for that table (V1 drift rule, V6 log line). Then `table.cast(V1_schema)` turns
  `string_view` into `string` (probe P6; `arrow_cast` inside DataFusion does not, it keeps view types).
- **URIs:** `s3://<S3_BUCKET>/gold/<table>`; base `DASHBOARD_GOLD_URI` (default `s3://${S3_BUCKET}/gold`). A local path
  (`/…` or `file://…`) is allowed for unit tests and AppTest fixtures; then no S3 options are passed.
- **Storage options (explicit dict, built from env, never logged):** `AWS_ENDPOINT_URL=http://minio:9000`,
  `AWS_REGION=us-east-1`, `AWS_ALLOW_HTTP=true`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`. Path-style addressing is
  object_store's default (`virtual_hosted_style_request=false`) and was used in every probe; do **not** set a
  virtual-hosted option. No locking/rename options (read only).
- **Protocol compatibility:** gold tables written by Delta 3.2.1 have `minReaderVersion=1`, `minWriterVersion=2`, no
  reader/writer features, no properties (probe P2 `DESCRIBE DETAIL` + delta-rs `protocol()`; ADR 0005 D13 for the real
  tables). delta-rs 1.6.6 reads them including Spark's parquet **checkpoints** and `_last_checkpoint` (P4: version 17
  with `00000000000000000010.checkpoint.parquet`). The streaming table `agg_order_flow_1m` (created by the builder API,
  then appended) reads the same way. If a future gold change adds a reader feature (e.g. deletion vectors), the read
  fails with a delta-rs protocol error → shown as an `error` table, never a wrong number; that change would need a new
  ADR anyway.
- **Error mapping per table:** `deltalake.exceptions.TableNotFoundError` → `missing` (F6 waiting text);
  `OSError`/`DeltaError` (incl. "lacked the necessary privileges", connection refused) → `error` (banner, class name
  only); empty result → `empty`.

### 3. Snapshot, shared cache, refresh, exactness

- **One `LakeCache` per server process**, obtained through `@st.cache_resource` (so every browser session shares it).
  It holds per table: last version, the projected `pa.Table` of that version, `last_write_ts` of that version.
  A `threading.Lock` serialises refreshes; a session that arrives during a refresh waits and gets the same result.
- **`snapshot()`**: if the last refresh started less than `DASHBOARD_REFRESH_SEC − 2 s` ago, return it unchanged (the
  2 s slack keeps a 30 s fragment cadence from skipping every other cycle). Otherwise refresh: for each of the 6 tables
  open `DeltaTable`, read `version()` (P4: ≈ 25 ms each); **only if the version changed** run the projection query and
  `history(limit=20)` (newest commit with `operation == "WRITE"` → `last_write_ts`; none within 20 → `UNKNOWN`);
  otherwise reuse the cached table and metadata. Then compute **all** shapes (V6) once with the pure functions of the
  metric layer and store an immutable `Snapshot` (tables read, versions, `Kpis`, …, `FreshnessRow[]`,
  `refreshed_ts`, `duration_ms`). Log exactly one V6 `dashboard refresh …` line per refresh (not per session).
- **Per-table consistency:** each table is read at the single version obtained in this refresh (the `DeltaTable`
  object pins its snapshot; `QueryBuilder.register(name, dt)` reads that snapshot). Cross-table skew (R3/DR7) is
  accepted as modelled.
- **Lake failure:** if any read raises a non-`TableNotFoundError` error, the refresh result has `status=error`: the page
  shows one error banner and **hides** the numbers (F6: last numbers are not shown as current) – the freshness panel
  shows the last successful refresh time. The cache keeps the old tables so the next good refresh can reuse them.
- **Auto-refresh:** the whole page body is one `@st.fragment(run_every=DASHBOARD_REFRESH_SEC)` function; the fragment
  calls `snapshot()` and renders. `st.set_page_config` and the static title stay outside. No background thread, no
  `time.sleep` loop, no `st.rerun()` loop. The timer runs in the browser (P7), so reads happen only while a page is
  open – intended (no load without viewers).
- **Exactness (DR4, DR5):** amounts stay `decimal128` / `decimal.Decimal` from read to display. Sums with
  `pyarrow.compute.sum` / `Table.group_by(...).aggregate(... "sum")` (exact decimal, P6) or Python `Decimal`;
  divisions inside `decimal.localcontext()` with `prec=38`; rounding only through one helper
  `q(x, places)` = `x.quantize(Decimal(10) ** -places, rounding=ROUND_HALF_UP)`. `float` is allowed **only** in the
  chart adapter for the plotted axis value; tile text, tooltips, labels and the probe use the `Decimal`
  (formatted `f"{d:,.2f}"` after `q`). `Table.to_pandas()` keeps decimals as Python `Decimal` objects (P3: dtype
  `object`), so a pandas frame for a chart must convert the plotted column explicitly (`float(d)`), never by
  `astype(float)` on the shared frame.
- **Timestamps:** Arrow `timestamp[us, tz=UTC]` → tz-aware `datetime` (µs kept, P3). `now` = `datetime.now(timezone.utc)`
  at the start of the refresh (V5).

### 4. Process model, configuration, start/stop, R1

- **Entry point `python -m dashboard` (`dashboard/__main__.py`):** parse and validate the configuration (section 4
  table); on an invalid value print `dashboard config error: <VARIABLE> …` to stderr and `exit 2` (N7). Log the V6
  start line. Then `os.execvp(sys.executable, [sys.executable, "-m", "streamlit", "run", "/app/dashboard/app.py"])`,
  so Streamlit becomes PID 1 and receives SIGTERM directly (probe P7: no `init` needed). The app re-reads the already
  validated config through the same parser.
- **Configuration (env, all read by one `dashboard/config.py`):**

  | Variable | Default | Rule |
  |---|---|---|
  | `S3_BUCKET` | `lake` | S3 bucket name rule (same regex as `minio-init`) |
  | `DASHBOARD_GOLD_URI` | `s3://${S3_BUCKET}/gold` | `s3://…` or a local path (tests) |
  | `AWS_ENDPOINT_URL` | – (compose: `http://minio:9000`) | required for `s3://` |
  | `AWS_REGION` | `us-east-1` | |
  | `AWS_ALLOW_HTTP` | `true` | `true`/`false` |
  | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` | – | required for `s3://`; never logged (the key **ID** may appear in the start line, like `minio-init`) |
  | `DASHBOARD_REFRESH_SEC` | 30 | integer ≥ 10 |
  | `DASHBOARD_FLOW_MINUTES` | 60 | integer 5…1440 |
  | `GOLD_INTERVAL_SEC` | 300 | integer ≥ 30, **same default and rule as the gold service** (DR6); empty = default |
  | `DASHBOARD_LOG_LEVEL` | `INFO` | `DEBUG`/`INFO`/`WARNING`/`ERROR` (the `dashboard` logger only) |

- **R1 – shutdown:** the read path of section 2 removes the cause (P5/P7: QueryBuilder processes and the server exit 0).
  Belt and braces for the **one-shot** entry points (`dashboard.probe`, `dashboard.apptest_check`, the unit-test
  runner `python -m tests`): after printing, `sys.stdout.flush(); sys.stderr.flush(); os._exit(rc)`, so a native
  teardown problem in any library can never change the exit code a test reads. The server itself is not wrapped.
- **Stop/restart behaviour:** `docker compose stop dashboard` → SIGTERM → Streamlit `Stopping...` → exit 0 in < 1 s
  (P7). `stop_grace_period: 10s` (10× margin, ≤ 35 s rule). `restart: unless-stopped` (anchor): a crash restarts it,
  a manual stop does not; a daemon restart starts it again (Task 6 F6; it needs no dependency at start – a late MinIO
  only shows the error banner until the next refresh). Config error → exit 2 → restart loop visible in `make status`,
  same as the other services.

### 5. Streamlit server settings (`dashboard/.streamlit/config.toml`)

```toml
[server]
headless = true
address = "0.0.0.0"          # inside the container; the HOST binding is 127.0.0.1 (compose ports)
port = 8501
fileWatcherType = "none"     # code is baked in; no inotify watchers
runOnSave = false
enableXsrfProtection = true
enableCORS = true

[browser]
gatherUsageStats = false     # no telemetry (spec block 3)
serverAddress = "localhost"  # MUST be set: otherwise headless start-up calls https://checkip.amazonaws.com (P7)

[client]
toolbarMode = "viewer"
showErrorDetails = "none"    # the app shows its own banners (class name only); never a traceback on the page

[global]
developmentMode = false

[logger]
level = "warning"            # Streamlit's own logger; the app's `dashboard` logger has its own level
```

- `browser.serverAddress` is load-bearing: Streamlit 1.67.0 `web/bootstrap.py` calls `net_util.get_external_ip()`
  (`checkip.amazonaws.com`) when headless and neither `browser.serverAddress` nor a non-wildcard `server.address` is
  set (P7: "External URL" printed without it, 0 with it). The smoke test checks `External URL` = 0 in the log.
- No asset from an external CDN: Streamlit serves its frontend and the Vega renderer from the wheel; do not use
  `st.map`/`pydeck` (Mapbox tiles) or remote images/fonts.

### 6. MinIO read-only identity and policy (F3, Q6 a, R5)

- New file `infra/minio/lake-gold-ro-policy.json` (template, `${BUCKET}` replaced by `minio-init` like
  `lake-rw-policy.json`), baked into the image next to the existing policy (`COPY --chmod=0644`). **Exactly:**

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": ["arn:aws:s3:::${BUCKET}"],
     "Condition": {"StringLike": {"s3:prefix": ["gold/*"]}}},
    {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::${BUCKET}/gold/*"]}
  ]
}
```

  No `GetBucketLocation` (probe P9: not needed by delta-rs 1.6.6 with an explicit region nor by `mc`), no `Put*`,
  `Delete*`, multipart or admin action. `StringLike gold/*` also matches the prefix `gold/` itself (`*` matches the
  empty string) and does **not** match `goldx/` or the bucket root (P9).
- **`minio-init.sh` (one script, same style):** step 1 also requires `DASHBOARD_S3_ACCESS_KEY` and
  `DASHBOARD_S3_SECRET_KEY` (secret ≥ 8, access key ≥ 3, access key ≠ `MINIO_ROOT_USER` **and** ≠
  `SPARK_S3_ACCESS_KEY` – otherwise `mc admin user add` would silently re-key the Spark user; exit 2 naming the
  variable). New steps after step 6: 7. render + `mc admin policy create local lake-gold-ro …` (re-create = update,
  P1); 8. `mc admin user add local "$DASHBOARD_S3_ACCESS_KEY" "$DASHBOARD_S3_SECRET_KEY"` (output discarded;
  a new secret rotates it); 9. `mc admin policy attach local lake-gold-ro --user …` with the same tolerant re-attach as
  step 6 (P1: a re-attach returned 0 on this release, the fallback stays). Log lines: `policy lake-gold-ro
  created/updated (gold/ of bucket <b> read-only)`, `user <id> created/updated`, `policy lake-gold-ro attached to <id>`
  / `already attached`. **Final line** keeps its prefix (T5-AC1 matches `^minio-init ok bucket=<b> `) and is extended:
  `minio-init ok bucket=<b> spark_user=<id> policy=lake-rw dashboard_user=<id> dashboard_policy=lake-gold-ro`.
  Cleanup trap also removes the rendered gold policy file.
- **Proof of denial** (T7-AC4, probe P9 gave exactly these results): with the dashboard key, `mc ls …/lake/gold/`,
  `mc ls …/gold/fact_orders/_delta_log/`, `mc cat` of a gold commit → allowed; `mc pipe` to `gold/t7-write-test`,
  `mc rm` of a gold commit, `mc ls lake/`, `mc ls lake/silver/`, `mc ls lake/bronze/`, `mc cat` of a silver commit,
  `mc mb`, `mc admin info` → `Access Denied`; afterwards the root alias finds no `gold/t7-write-test`. delta-rs with the
  same key: `write_deltalake` to gold → "lacked the necessary privileges" and nothing written; `DeltaTable` on
  `silver/customers` → `OSError` (privileges). The smoke test uses the `mc` set (section 9).
- **Rotation:** change both values in `.env`, `docker compose up -d minio-init dashboard`. The old user stays until
  removed by hand: `MC admin user rm local <old id>` (README).
- **Tag (O5.1):** the MinIO image keeps `RELEASE.2025-10-15T17-29-55Z`; its content changes (script + policy). The
  upgrade path is `docker compose up -d --build` (already README "Upgrading"); the extended final log line makes a
  stale image visible (`dashboard_user=` missing), and T7-AC6 checks it.

### 7. `.env`, `make env` append (Q7 b), R4

- **Compose keeps `:?`** (O4.1): `${DASHBOARD_S3_ACCESS_KEY:?set DASHBOARD_S3_ACCESS_KEY in .env - run make env}` and
  the same for the secret, in `minio-init` **and** `dashboard`. Consequence (accepted, documented): after `git pull` on
  an existing checkout, every `docker compose` command (also `ps`, `logs`, `down`) prints that message until
  `make env` has run. README upgrade order: `git pull` → `make env` → `docker compose up -d --build`.
- **`infra/make_env.py` (change of ADR 0006 §5, recorded here):** `GENERATED` gains `DASHBOARD_S3_SECRET_KEY` → 32
  `[A-Za-z0-9]` and `DASHBOARD_S3_ACCESS_KEY` → `dash-` + 14 (19 characters; prefixes keep all three access keys
  distinct). New `.env`: unchanged algorithm, 7 generated keys.
  **Existing `.env`:** read it; an *active* `KEY=` line counts as present (a commented `#KEY=` does not); `missing` =
  generated keys not present, in `GENERATED` order. None missing → `make env: .env exists, kept unchanged` (+ the
  existing placeholder warnings). Otherwise open with `os.open(path, os.O_WRONLY | os.O_APPEND)` (no `O_CREAT`, no
  `O_TRUNC`, **no chmod**: the mode stays whatever it is – `600` for every `make env` file), write **one** buffer:
  a `\n` first only if the file does not end with one, then
  `# --- appended by make env <YYYY-MM-DD>: generated keys that were missing ---\n` and one `KEY=value\n` per missing
  key; `fsync`. The old bytes are therefore an exact prefix of the new file (T7-AC18). Print
  `make env: .env exists, appended: <KEY> <KEY>` (names only). If a missing key is one of the 5 Task 6 keys, also print
  `make env: WARNING: <KEY> was missing and got a new random value; an existing stack still uses the old one`.
  Exit 0. Idempotent: a second run finds nothing missing.
- **`.env.example`:** new section "Dashboard (Task 7)": `DASHBOARD_S3_ACCESS_KEY=dashboard-ro`,
  `DASHBOARD_S3_SECRET_KEY=change-me-dashboard` (placeholders; `make check` resolves compose with them),
  `DASHBOARD_HOST_PORT=8501`, commented `#DASHBOARD_REFRESH_SEC=30`, `#DASHBOARD_FLOW_MINUTES=60`,
  `#DASHBOARD_LOG_LEVEL=INFO`; header comment updated ("7 values").
- **Manual alternative** (README, Q7): `printf 'DASHBOARD_S3_ACCESS_KEY=dash-%s\nDASHBOARD_S3_SECRET_KEY=%s\n'
  "$(LC_ALL=C tr -dc A-Za-z0-9 </dev/urandom | head -c 14)" "$(LC_ALL=C tr -dc A-Za-z0-9 </dev/urandom | head -c 32)"
  >> .env`.

### 8. Compose service

```yaml
  dashboard:
    <<: *service-defaults
    build:
      context: ./dashboard
    image: mini-data-platform-dashboard:1.1.0
    depends_on:
      minio:
        condition: service_healthy
      minio-init:
        condition: service_completed_successfully   # the key exists before the first read; NOT on gold/spark (F6)
    environment:
      S3_BUCKET: ${S3_BUCKET:-lake}
      AWS_ENDPOINT_URL: http://minio:9000
      AWS_REGION: us-east-1
      AWS_ALLOW_HTTP: "true"
      AWS_ACCESS_KEY_ID: ${DASHBOARD_S3_ACCESS_KEY:?set DASHBOARD_S3_ACCESS_KEY in .env - run make env}
      AWS_SECRET_ACCESS_KEY: ${DASHBOARD_S3_SECRET_KEY:?set DASHBOARD_S3_SECRET_KEY in .env - run make env}
      GOLD_INTERVAL_SEC: ${GOLD_INTERVAL_SEC:-}        # same value as the gold service (DR6); empty = 300
      DASHBOARD_REFRESH_SEC: ${DASHBOARD_REFRESH_SEC:-}
      DASHBOARD_FLOW_MINUTES: ${DASHBOARD_FLOW_MINUTES:-}
      DASHBOARD_LOG_LEVEL: ${DASHBOARD_LOG_LEVEL:-}
    ports:
      - "127.0.0.1:${DASHBOARD_HOST_PORT:-8501}:8501"
    read_only: true
    tmpfs:
      - /tmp:uid=10001,gid=10001,mode=0700,size=16m
    mem_limit: 512m
    healthcheck:
      test: ["CMD", "python", "-c", "import sys,urllib.request as u; sys.exit(0 if u.urlopen('http://127.0.0.1:8501/_stcore/health', timeout=4).read() == b'ok' else 1)"]
      interval: 15s
      timeout: 5s
      retries: 3
      start_period: 30s
      start_interval: 2s
    stop_grace_period: 10s
```

- Empty-string env values mean "code default" (the config parser treats `""` as unset), as in the gold service.
- `minio-init` gets `DASHBOARD_S3_ACCESS_KEY` / `DASHBOARD_S3_SECRET_KEY` (same `:?` form).
- No volume, no bind mount (stateless; code baked in). `read_only` + `/tmp` tmpfs: **pre-approved fallback** – if Build
  finds that Streamlit or a library must write outside `/tmp` (`HOME=/tmp`), drop `read_only: true`, keep the tmpfs,
  and record it in the handover. Nothing else changes.
- `mem_limit: 512m` (N4 upper bound). Measured: server 104 MiB after a read with two sessions (P7), AppTest process
  192 MiB peak RSS (P8). The release measures the real peak under the B3 rule (non-reclaimable < 90 %); lowering to
  `384m` is pre-approved if the measured peak is < 200 MiB. Stack ceiling +512 MiB, real ≈ +110–200 MiB.
- `compose_check.py` needs **no new rule**: the service passes every existing one (restart, healthcheck, stop ≤ 35 s,
  mem_limit, logging, network, loopback port, tag, no container_name). Expected `services=13 bad=0`.
- Header comment of `docker-compose.yml` gets a "Task 7" line and the ADR 0007 reference.

### 9. Probe, AppTest, unit tests, smoke-test section (R6, F9, F10, F12)

- **Probe** `python -m dashboard.probe` (F9, V6 JSON, field names binding): builds a `LakeCache`, forces one refresh,
  prints the `Snapshot` as one JSON object (decimals as strings, timestamps ISO-8601 UTC µs `Z`, plus
  `order_flow.flow_from/flow_to`, `tables.<t>.version`, `duration_ms`). Exit 0 for `ok` and `waiting`, 1 for `error`
  (lake unreachable/denied), 2 for a config error; `os._exit` after flush (section 4).
- **AppTest check** `python -m dashboard.apptest_check` (T7-AC8/AC9): `AppTest.from_file("/app/dashboard/app.py",
  default_timeout=60).run()`; prints one summary line and exits 0 only if: no `at.exception`; the data date range
  caption is the first caption above the 4 `st.metric` tiles with labels Revenue / Orders / Avg order value /
  Cancellation rate; the 6 panel titles (headers) of F5 are present; the word `funnel` (case-insensitive) occurs in no
  element; each tile value and the date range equal the values of the snapshot the page used (same process, same
  `LakeCache` → same table versions; compare to that snapshot's probe dict). On an empty lake it checks the waiting
  texts instead. Panel titles must be `st.header`/`st.subheader` (AppTest-addressable), not raw HTML.
- **How they run (O8.1):**
  `PROBE() { $DC run --rm --no-deps -T --entrypoint python dashboard -m dashboard.probe; }`
  `APPTEST() { $DC run --rm --no-deps -T --entrypoint python dashboard -m dashboard.apptest_check; }`
  Own container each, same env/key as the service, no published port (`run` publishes none by default).
- **RO helper (T7-AC4):** one container for all checks:
  `RO() { $DC run --rm --no-deps -T --entrypoint sh minio-init -c 'mc alias set ro http://minio:9000 "$DASHBOARD_S3_ACCESS_KEY" "$DASHBOARD_S3_SECRET_KEY" >/dev/null 2>&1 && '"$1"; }`
  (the `minio-init` service has the variables and a `/tmp` tmpfs for the mc config).
- **Unit tests** (`dashboard/tests/`, `unittest`, offline): the metric functions on in-memory Arrow fixtures (all F10
  cases incl. a `.005` HALF_UP case for M3/M4/M10 and a decimal sum that is inexact in binary float); `config` (exit 2
  cases); `LakeCache` against **local** Delta fixtures written with `deltalake.write_deltalake` into a temp dir
  (missing table → `missing`, empty → `empty`, version unchanged → no re-read, retyped column → contract mismatch,
  history `WRITE` filter with a fake non-`WRITE` newest commit); the source grep of section 2; optional AppTest on a
  local fixture lake (`DASHBOARD_GOLD_URI=/tmp/…`). Runner `python -m tests` (`tests/__main__.py`: discover, run,
  `os._exit(0 if ok else 1)`).
- **Smoke-test section `T7-`** in `infra/smoke_test.sh` (≤ 90 s added, F12). Placement:
  - Inside the Task 5 quiet window, **after the gold one-shot and before the combined `SPARK_SQL "$q"`**: run `PROBE`
    once (≈ 5–10 s) into `$TMP/t7-probe.json`; append the V7 queries with `VERSION AS OF <probe version>` to the
    **same** `$q` (one JVM, no extra start), labelled `t7…` rows. Gold is still stopped and the simulator too, so probe
    and SQL see the same versions.
  - After the window: T7-AC1 (`ps` healthy + `curl -fsS http://127.0.0.1:${DASHBOARD_HOST_PORT:-8501}/_stcore/health` =
    `ok`), T7-AC2 (`$DC port dashboard 8501` = `127.0.0.1:…`; image tag; `External URL` count 0 in the dashboard log;
    `python -c` printing `browser.gatherUsageStats` = `False` via `run --rm`), T7-AC4 (one `RO` container with the
    allow/deny list of section 6 + a root-alias check that `gold/t7-write-test` does not exist), T7-AC6 (the last
    `minio-init` line has `dashboard_user=` and `dashboard_policy=lake-gold-ro`), T7-AC7 (JSON vs. SQL rows:
    M1–M4, M6/M7 sums, M10, M11 epoch µs, unknown rows, cross-check 0, versions), T7-AC8 (`APPTEST`), T7-AC12 (grep the
    dashboard + minio-init logs and the probe JSON for the dashboard secret, root password, Spark secret,
    `@example.com`, the PG surnames – T5-AC22 method).
  - **T5-AC1 mask:** extend its `sed` to mask `dashboard_user=<masked>` as well (the access key counts as a secret,
    Task 6 B1); otherwise the new final line would print the dashboard key ID in the PASS line.
  - The memory sampler (T4-AC17/T5-AC21) counts the new service automatically; add the dashboard to the T5-AC21-style
    "< 90 % of own limit" line only if trivial (otherwise the release report measures it).

### 10. Makefile, CI, README

- **Makefile:** `DASHBOARD_TEST_CMD = $(COMPOSE) run --rm --no-deps -T --entrypoint python dashboard -m tests`;
  `dashboard-test:` (## dashboard unit tests in the dashboard image); `unit-test` runs it as the 4th suite and prints
  `unit-test: simulator=… consumer=… spark=… dashboard=…`; `dashboard-probe:` (## print the dashboard metrics JSON,
  the `PROBE` helper); `dashboard-logs:`. `env` help text: "… 7 random values; appends missing keys to an existing
  .env, never changes a line". `CHECK_SH` unchanged (`minio-init.sh` already listed). Dashboard code is **not** added
  to the host `py_compile` step (host Python may be 3.9; the image tests compile it).
- **CI (`.github/workflows/ci.yml`):** in job `unit-python`: build `simulator consumer dashboard`, then add a step
  `make dashboard-test`. No new action, no secret.
- **README:** section "Dashboard" (F11), Architecture row, port row (8501), `.env` keys, "Upgrading an existing stack"
  (Task 6 → 7: `git pull` → `make env` → `docker compose up -d --build`; why every compose command fails before
  `make env`; manual `>>` alternative; the MinIO image is rebuilt because its init script changed), key rotation,
  Known limitations (no login, gold-only, refresh only while a page is open, ~3 min order-flow / ~5 min gold lag),
  Status (Task 7).

## 11. Rulings on DR1–DR9 and R1–R7

| # | Ruling |
|---|---|
| DR1 | **Confirmed both ways.** delta-rs 1.6.6 `history()` returns dicts with `version`, `timestamp` (ms), `operation`, … (P3). Delta 3.2.1 writes `VACUUM START/END` commits **only** if `spark.databricks.delta.vacuum.logging.enabled=true`; otherwise it decides by file-system scheme and returns false for `s3a` (P2 + Delta source `VacuumCommand.shouldLogVacuum`). `make lake-optimize` does not set it, so today the newest commit of a gold table is always a `WRITE`. Keep V5's "newest `WRITE` within `history(limit=20)`" rule anyway (defence in depth; costs ≈ 3 ms, P4). V5's sentence "Delta records `VACUUM START/END` commits" should read "would record, if vacuum logging were enabled" (note N-M1) |
| DR2 | Agree with V7: compare the window set between the probe's printed `flow_from`/`flow_to`, with `VERSION AS OF`. T7-AC7's "last 60 windows" wording → analyst note N-A3 |
| DR3 | Agree with V3 "M9 window bounds". The page caption (data-engineer) and the README sentence (devops-engineer) say: "latest closed minute …; with no new orders the last minute stays open until the next order" |
| DR4 | `ROUND_HALF_UP` through one helper (section 3); unit test with `.005` |
| DR5 | Read path keeps `decimal128` (P3/P6); `float` only for plotted axis values (section 3); unit test with a float-inexact sum |
| DR6 | `GOLD_INTERVAL_SEC: ${GOLD_INTERVAL_SEC:-}` in the dashboard env, default 300, same validation as gold (sections 4, 8) |
| DR7–DR9 | Accepted as modelled |
| R1 | Solved by the read path (O1.1, P5/P7) + `os._exit` in one-shot entry points; stop = exit 0 in < 1 s; `stop_grace_period: 10s`; `unless-stopped` |
| R2 | Shared `LakeCache` + per-version reuse (section 3; P7: two sessions → one read) |
| R3 | As modelled (left joins, one `F` per refresh) |
| R4 | `:?` + `make env` append (section 7) |
| R5 | Minimal two-statement policy probed (section 6, P9) |
| R6 | Probe + AppTest in one-shot containers (section 9, P8). Auto-refresh (T7-AC10) needs a real browser (note N-A4) |
| R7 | `mem_limit: 512m`, measured 104/192 MiB; release re-measures (section 8) |

## 12. File ownership for Build (parallel, no shared file)

| Owner | Files |
|---|---|
| **data-engineer** | `dashboard/dashboard/` (new package): `__init__.py`, `__main__.py` (validate config, start line, `execvp` Streamlit), `config.py`, `lake.py` (`LakeCache`, read path, contract check, history), `metrics.py` (pure M1–M11 + S1–S6 functions, `q()` rounding helper), `model.py` (V6 shapes, JSON encoding), `app.py` (Streamlit page, fragment, Altair charts, texts), `probe.py`, `apptest_check.py`; `dashboard/tests/` (`__main__.py` runner, all unit tests, fixtures) |
| **devops-engineer** | `dashboard/Dockerfile`, `dashboard/.dockerignore`, `dashboard/requirements.in`, `dashboard/requirements.txt` (hashed lock, section 1), `dashboard/.streamlit/config.toml` (section 5); `docker-compose.yml` (service + `minio-init` env + header); `infra/minio/minio-init.sh`, `infra/minio/lake-gold-ro-policy.json`, `infra/minio/Dockerfile` (one `COPY` line); `infra/make_env.py`; `.env.example`; `Makefile`; `infra/smoke_test.sh` (`T7-` section, T5-AC1 mask, V7 rows in the combined SQL); `.github/workflows/ci.yml`; `README.md` |

Interface between them (fixed here, so both can start now): module paths `dashboard.__main__`, `dashboard.probe`,
`dashboard.apptest_check`, `tests` (runner) under `/app`; app file `/app/dashboard/app.py`; env names (section 4);
exit codes (probe 0/1/2, apptest 0/1, tests 0/1, server config error 2); probe JSON (V6); log lines (V6);
`config.toml` location `/app/.streamlit/`. The devops-engineer can build the image with a stub package until the
data-engineer's code lands; integration (`make test`) runs after both.

**Untouched (E0 + F13):** `simulator/`, `consumer/`, `connect/`, `spark/` (incl. `app`, `conf`, `jars.lock`,
`Dockerfile`), `data/`, `infra/fingerprint.sh`, `infra/status/*`, `infra/compose_check.py`, `infra/lake_optimize.py`,
`infra/minio/lake-rw-policy.json`, `infra/minio/mc-local`.

## 13. Probe results (2026-12-06)

Private network `t7probe`; MinIO = `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` with throwaway root/user
credentials; writer = `mini-data-platform-spark:1.0.0` (Delta 3.2.1, the project's `spark-defaults.conf`); reader =
`python:3.11.18-slim-trixie@sha256:70328419…` + the section 1 pins. All removed afterwards; project stack untouched.

| # | Check | Result |
|---|---|---|
| P1 | `mc admin policy create lake-gold-ro` twice, `user add`, `policy attach` twice | all exit 0; re-attach rc 0; `user info` → `PolicyName: lake-gold-ro` |
| P2 | Spark: gold-like `fact_orders` (int, decimal(10,2), timestamp, bool, string) overwritten twice; `agg_order_flow_1m`-like via builder + append; `silver/customers`; `VACUUM` (default retention), then `VACUUM 0` | history `WRITE, WRITE` / `CREATE TABLE, WRITE`; **no VACUUM commit**; only with `vacuum.logging.enabled=true`: `VACUUM START`, `VACUUM END`. `DESCRIBE DETAIL`: reader 1, writer 2, no properties |
| P3 | delta-rs 1.6.6 with the gold-only key: `version()`, `protocol()`, `history(10)`, QueryBuilder projection | protocol `(1, 2, None, None)`; history keys incl. `operation`, `timestamp`, `version`; types `int32`, `decimal128(10,2)`, `timestamp[us, tz=UTC]`, `bool`, `string_view`; SQL `sum` = `Decimal('100000010.09')` exact; `pc.sum` and Python `Decimal` sum equal; `to_pandas` decimal dtype `object`; missing table → `TableNotFoundError`; `is_deltatable` False/True |
| P4 | 14 more Spark overwrites (checkpoint at v10) | delta-rs opens v17 in 25 ms, `history(10)` 3 ms (newest `WRITE` found), projection read 232 ms, `version=1` time travel works |
| P5 | Exit codes, 3 tables × 3 reads, separate processes | QueryBuilder **15/15 exit 0**; `to_pyarrow_table` 0, 139, 139; `to_pyarrow_dataset` 139, 139, 139 (`terminate called without an active exception`) |
| P6 | `string_view` handling | `Table.cast(string)` works; `group_by().aggregate(sum)` exact decimals; DataFusion `arrow_cast(…,'Utf8')` still returns `string_view` |
| P7 | Streamlit 1.67.0 server, `-m 512m`, `st.cache_resource` cache + `st.fragment(run_every=5)`, two scripted websocket sessions; then `docker stop -t 30`, 4 cycles | `/_stcore/health` = `ok`; 104 MiB; **one** shared read for two sessions; fragment timer not triggered by a non-browser client (frontend-driven); stop **exit 0** in 0.5–0.7 s (4/4), no panic/abort; without `browser.serverAddress` the log shows "External URL" (checkip lookup), with it 0 |
| P8 | `AppTest.from_file(...).run()` twice in a separate container (`-m 512m`) against the lake | 0.32 s, 0 exceptions, metric `Revenue = 100,000,010.09`, peak RSS 192 MiB, exit 0 |
| P9 | `mc` with the gold-only key (policy of section 6), then the policy **without** `GetBucketLocation` | allowed: `ls gold/`, `ls gold/…/_delta_log/`, `cat` gold commit. Denied: `ls lake/`, `ls lake/gold` (no slash), `ls goldx/`, `pipe` write, `rm`, `ls silver/`, `ls bronze/`, `cat` silver, `mb`, `admin info`. Without `GetBucketLocation`: delta-rs read exit 0 and the `mc` allow-set unchanged. Root check: no `gold/t7-write-test` object |
| P10 | Lock + install | `pip-compile 7.7.0 --generate-hashes`: 38 pinned packages, 1 136 hashes; `pip install --no-deps --require-hashes --only-binary=:all:` OK; `pip check`: no broken requirements |

Resolved transitive set (P10, for the record; the lock file is authoritative): altair 6.3.0, anyio 4.16.0, arro3-core
0.9.1, attrs 26.1.0, certifi 2026.11.20, charset-normalizer 3.5.3, click 8.5.1, deltalake 1.6.6, Deprecated 1.3.1,
h11 0.16.0, idna 3.21, itsdangerous 2.2.0, Jinja2 3.1.6, jsonschema 4.26.0, jsonschema-specifications 2025.9.1,
MarkupSafe 3.0.4, narwhals 2.30.0, numpy 2.4.6, packaging 26.4, pandas 3.1.1, pillow 13.0.0, protobuf 7.36.2, pyarrow
26.0.1, pydeck 0.9.3, python-dateutil 4.0.0, python-multipart 0.0.34, referencing 0.37.0, requests 2.34.2, rpds-py
2026.9.1, starlette 1.10.0, streamlit 1.67.0, typing_extensions 4.16.0, tzdata 2026.6, urllib3 2.8.0, uvicorn 0.55.0,
watchdog 7.1.1, websockets 17.4, wrapt 2.5.2.

## 14. Notes for other roles (non-blocking)

| # | For | Note |
|---|---|---|
| N-A1 | analyst (block 5 helpers) | `PROBE`/`APPTEST` use `docker compose run --rm --no-deps -T --entrypoint python dashboard -m …`, not `exec` (O8: memory of the server's cgroup). `RO` as in section 9 |
| N-A2 | analyst (F3) | The policy grants **two** actions (`ListBucket` with the `gold/*` prefix condition, `GetObject` on `gold/*`); `GetBucketLocation` is not needed (P9). F3's "allows only …" list is an upper bound, so this satisfies it |
| N-A3 | analyst (T7-AC7) | Use the probe's `flow_from`/`flow_to` and `VERSION AS OF` (V7, DR2) instead of "last 60 windows" |
| N-A4 | analyst (T7-AC10) | The `run_every` timer runs in the browser (P7); AppTest does not tick it. T7-AC10 evidence = a real browser session in the release (version + "last refreshed" move without a click; one `dashboard refresh` log line per interval while the tab is open) |
| N-M1 | data-modeler (V5) | Delta 3.2.1 on `s3a` writes no `VACUUM` commits by default (DR1 ruling); the `WRITE` rule stays as defence in depth |
| N-D1 | devops-engineer | T5-AC1 must mask `dashboard_user=` too (section 9) |

## Verified versions

All checked on 2026-12-06.

| Component | Version / tag | Source (link) |
|---|---|---|
| Base image | `python:3.11.18-slim-trixie`, index digest `sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34` (last updated 2026-11-28; `docker buildx imagetools inspect`) | https://hub.docker.com/_/python/tags?name=3.11.18-slim-trixie |
| streamlit | `1.67.0` (2026-11-05; 1.68.0 of 2026-12-01 too fresh); `Requires-Python >=3.11`; deps `pyarrow!=25.0.0,<27,>=12`, `pandas<4,>=1.5.3`, `altair<7,>=5`; `/_stcore/health` = `ok`; `st.fragment(run_every=…)`, `streamlit.testing.v1.AppTest` present; `browser.serverAddress` suppresses the external-IP lookup (`web/bootstrap.py`) | https://pypi.org/project/streamlit/1.67.0/ |
| deltalake | `1.6.6` (2026-09-24; 1.7.0 of 2026-11-22 has the same pyarrow exit abort, ADR 0005 D13); deps `arro3-core>=0.5.0`, `deprecated`; reads Delta 3.2.1 tables (reader 1 / writer 2) incl. checkpoints | https://pypi.org/project/deltalake/1.6.6/ |
| pyarrow | `26.0.1` (2026-11-03); advisory GHSA-rgxp-2hwp-jwgg fixed in 23.0.1 | https://pypi.org/project/pyarrow/26.0.1/ |
| pandas | `3.1.1` (2026-11-04; 3.1.2 of 2026-11-30 too fresh) | https://pypi.org/project/pandas/3.1.1/ |
| altair | `6.3.0` (2026-09-15) | https://pypi.org/project/altair/6.3.0/ |
| pip-tools (lock generation only) | `7.7.0` | https://pypi.org/project/pip-tools/7.7.0/ |
| Advisories | streamlit (last fixed 1.54.0), pyarrow (23.0.1), starlette (1.3.1; resolved 1.10.0), uvicorn (0.11.7; resolved 0.55.0): none open for the resolved set | https://github.com/advisories?query=ecosystem%3Apip |
| Delta VACUUM logging | `spark.databricks.delta.vacuum.logging.enabled` is `createOptional`; unset → decided by file-system scheme (`shouldLogVacuum`), false on `s3a` (probe P2) | https://github.com/delta-io/delta/blob/v3.2.1/spark/src/main/scala/org/apache/spark/sql/delta/commands/VacuumCommand.scala |
| MinIO / mc | unchanged `RELEASE.2025-10-15T17-29-55Z` / `RELEASE.2025-08-13T08-35-41Z` (ADR 0005 §1); policy semantics probed (P1, P9) | ADR 0005 |
| Spark / Delta writer | unchanged `spark:3.5.9…` + `delta-spark_2.12 3.2.1` (ADR 0004/0005) | ADR 0005 |
| Local tools | Docker Engine 29.10.1, Compose v5.8.0 | `docker version`, `docker compose version` |

## Consequences

**Easier:**
- The dashboard is a pure consumer: one image, no volume, no JVM, ≈ 100–200 MiB; numbers come from one snapshot per
  refresh and stay exact decimals end to end, so T7-AC7 can compare to the cent.
- Least privilege is enforced by MinIO, not by code: a bug in the page cannot read silver PII or write to the lake.
- The probe and AppTest make the page testable in `make test` without a browser.

**Harder / watch out:**
- Builders must stay on the QueryBuilder path; a "simpler" `to_pyarrow_table()` would bring back exit aborts (P5).
- Strings arrive as `string_view`; every read goes through the schema check + `cast`.
- After `git pull` on an existing checkout, compose refuses to run until `make env` (documented); the MinIO image must be
  rebuilt (`--build`) to create the dashboard user.
- `make env` now writes to an existing `.env` (append only). This changes Task 6 F1's "never touches an existing
  `.env`" to "never changes an existing line" (Head of Data Q7 b).
- Nothing is read while no page is open; freshness is shown, not alerted.
- `agg_order_flow_1m` is read fully per new version (≈ 1 440 rows/day): fine for weeks; `make lake-optimize` does not
  shrink it (append-only rows, not files). A pushed-down time filter is the upgrade path if it ever gets slow.

**Builders must follow:** sections 1–10 exactly: the pins and the hashed lock, the allowed delta-rs calls, projection +
schema check + cast, the shared cache and its single log line per refresh, Decimal/HALF_UP rules, `execvp` start,
`os._exit` in one-shots, `config.toml` incl. `browser.serverAddress`, the two-statement policy and the `minio-init`
validation (dashboard key ≠ Spark key), the `make env` append algorithm, the compose block, `run` (not `exec`) for the
probe/AppTest, and the ownership split.

**Rollback:** revert the Task 7 branch and `docker compose up -d --build`: the `dashboard` service disappears (its
container is removed with `--remove-orphans` or `down`), `minio-init` returns to the Task 6 script. The dashboard user
and `lake-gold-ro` policy remain in `minio_data` (read-only, harmless; remove with `MC admin user rm local <id>` and
`MC admin policy rm local lake-gold-ro`). The two appended `.env` lines are ignored by the Task 6 compose file. No
data contract changes, so no `spark-reset` or clean start.
