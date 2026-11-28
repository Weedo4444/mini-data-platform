# ADR 0005: Task 5 – MinIO built from source, Delta 3.2.1 on s3a, exactly-once `foreachBatch`, gold as a fresh JVM per run

- Status: accepted (pending Head of Data approval after Design)
- Date: 2026-11-27
- Task: 5
- Author: data-architect (agent), approved by: <human>

## Verdict

**APPROVED.** The spec (`docs/specs/task-5.md`: blocks 1–5, F1–F14 + F6a, AC1–AC26 + AC15b, N1–N8, Q1–Q10 decided) and
the data model (L1–L14, A1–A8) fit the platform. Build may start. Nothing **blocking** goes back to the `analyst` or the
`data-modeler`. Section 13 lists three non-blocking notes for the analyst (AC1 wording for a source-built image, the `MC`
helper form, `make gold` semantics).

One spec assumption did **not** hold and is decided here: **official MinIO images can no longer be pulled** (Docker Hub
`minio/minio` and `minio/mc` return 404, and `quay.io/minio/*` refuses anonymous pulls, checked today). Under the Head of
Data's Q8 rule ("(a) if still pullable, otherwise (c) build from source") this ADR applies **(c)**. I built and ran the
image (section 1, probe M1–M4).

Every version below was checked against Maven Central (`.sha1` plus my own SHA-256), Docker Hub, GitHub, PyPI and the
Delta docs. The decisive Delta behaviours were run as probes in the project's Spark image against a MinIO built from
the pinned source (section 12). Every *(verify)* marker in the model is answered by a probe, not from memory.

| # | Topic | Section |
|---|---|---|
| 1 | MinIO server + client: source build, pins, image layout (Q8) | 1 |
| 2 | Init job: bucket, Spark key + policy (F2, Q7) | 2 |
| 3 | Spark image: jars, Delta Python, s3a + Delta config, credentials | 3 |
| 4 | Lake and checkpoint layout, single-writer rule | 4 |
| 5 | Streaming job: table creation, exactly-once, MERGE session, schema evolution, order-flow source (A1–A5, A8) | 5 |
| 6 | Gold batch service: fresh JVM per run, scheduler, non-overlap, healthcheck, `make gold` (F6a, A6, A7) | 6 |
| 7 | Memory budget and limits (N4, AC21) | 7 |
| 8 | Environment variables (final names, F12) | 8 |
| 9 | Compose services, volumes, Makefile, operations | 9 |
| 10 | File ownership for Build | 10 |
| 11 | Rulings A1–A8 | 11 |
| 12 | Probe results | 12 |
| 13 | Notes for other roles (non-blocking) | 13 |

## Context

Course guide Task 5: MinIO in `docker-compose.yml`, Spark writes processed data to MinIO in Delta format, plus
documentation on how to read it. CLAUDE.md adds the bronze/silver/gold layout, checkpoints in MinIO, pinned tags (never
`:latest`, never bitnami), and the jar baseline `delta-spark_2.12:3.2.x`, `hadoop-aws:3.3.4` and
`aws-java-sdk-bundle:1.12.262`. The Head of Data decided Q1–Q10 on 2026-11-27. The ones that shape this ADR:

- **Q2 = (b):** gold is a periodic batch job, about every 5 min, chosen for **less memory risk**.
- **Q7 = (a):** Spark gets a dedicated key scoped to bucket `lake`.
- **Q8:** use the last official tags if they still pull, otherwise build from source.
- **Q9 = (a):** maintenance is manual only.

Constraints:
- **Platform.** Task 4 runs one `spark` driver in `local[2]` (ADR 0004) on `spark:3.5.9-scala2.12-java17-python3-ubuntu`
  (Hadoop client 3.3.4, Java 17, Python 3.10). It bakes 5 jars and uses no `pip`. The writer abstraction is
  `spark/app/writer.py`. The Task 4 contracts S3–S9 are binding and unchanged.
- **Memory.** The laptop budget is 6–8 GB, and AC21 asks for ≤ 6 GB measured simultaneous peak **including an active gold
  run**. Task 4 release measured stack peak 3027 MiB with spark at 1340 MiB. Lesson A3 from ADR 0004: size from measured
  peaks, not from heap sums.
- **MinIO upstream.** The community edition went source-only in Oct 2025. Both GitHub repositories (`minio/minio`,
  `minio/mc`) are now **archived** (read-only). The last server release is `RELEASE.2025-10-15T17-29-55Z` and the last
  client release is `RELEASE.2025-08-13T08-35-41Z`.
- **Lecturer's lab** (`reference/spark-minio-starschema-lab.md`): `minio/minio:RELEASE.2024-12-07T00-00-00Z`, s3a with
  `path.style.access=true` and `connection.ssl.enabled=false`, root credentials, bucket made by hand, Parquet. We keep its
  s3a settings and names. We deviate on the image (cannot be pulled any more), the credentials (Q7), the bucket
  (automatic) and the format (Delta).

## Options

### O1. MinIO image source (Q8)
1. **Last official tags (`minio/minio:RELEASE.2025-09-07T16-13-09Z`, `minio/mc:RELEASE.2025-08-13T08-35-41Z`) by tag +
   digest. Impossible:** `docker manifest inspect` → `denied`; Hub API `GET /v2/repositories/minio/minio/` → **404**
   (same for `minio/mc`). The lab's `RELEASE.2024-12-07T00-00-00Z` is gone as well.
2. `quay.io/minio/minio` / `quay.io/minio/mc`. Not usable: `no such manifest` for the tags, and the API answers `401`
   for anonymous clients. A clean machine cannot pull it.
3. Chainguard `cgr.dev/chainguard/minio` and `minio-client`. These do pull, but the free tier only serves `:latest`
   (`:2025.10.15` → not found). That breaks the "never `:latest`" rule, and the content behind a digest is rebuilt by a
   third party at its own cadence. Rejected.
4. **Build both binaries from the pinned upstream source in our repo (Q8 c), the way `connect/` builds its image –
   chosen.** It uses git tags verified against their commit SHAs, Go modules verified by `go.sum` and the sum database,
   a current supported Go toolchain (so the Go stdlib gets security fixes), and a pinned Alpine runtime. It was
   **probed**: the build takes 1 min 42 s cold, the image is 208 MB, the server, console, health endpoints and `mc admin`
   all work (section 12, M1–M4). Cons: the build needs internet (GitHub + `proxy.golang.org`), the same class of
   dependency as Maven Central for the jars. Upstream is archived, so there are **no further MinIO security fixes**
   (accepted risk, Consequences).
5. Another S3 server (Garage, SeaweedFS). Rejected: the course guide names MinIO (spec Q8).

### O2. Delta version
1. **`delta-spark_2.12:3.2.1` + `delta-storage:3.2.1` – chosen.** It is the CLAUDE.md baseline (3.2.x) and the latest
   3.2.x. The Delta compatibility table pairs 3.2.x with Spark 3.5.x. It is built against Spark 3.5.3 (`provided`), and
   its only compile deps are `delta-storage` and `antlr4-runtime 4.9.3`, which the image already ships. Every behaviour
   we rely on was probed (section 12).
2. 3.3.x (3.3.3 latest, also on Spark 3.5.x). It is newer, but it means a baseline change for no feature we need.
   Rejected (it stays the upgrade path).

### O3. How Spark gets the MinIO credentials
1. `spark.hadoop.fs.s3a.access.key/secret.key` set in code or conf (lab style). That puts the secret into Spark/Hadoop
   conf, the Spark UI Environment tab (redacted only by regex), and possibly into config dumps. Rejected.
2. **`fs.s3a.aws.credentials.provider=com.amazonaws.auth.EnvironmentVariableCredentialsProvider` – chosen.** The SDK
   reads `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` from the process env. The secret never enters any Spark or
   Hadoop configuration object, never reaches Python's `Config`, so it can never land in the start line (F12, AC22). The
   same container env works unchanged for the job, gold, `spark-sql` and PySpark one-shots. It also removes the default
   chain's IAM-instance-metadata probe. **Probed** (section 12, D0).

### O4. Gold batch service form (F6a 6)
1. One long-running Python process keeping **one JVM alive** and looping every `GOLD_INTERVAL_SEC`. Pros: no JVM start
   per run (~5–8 s). Cons: a second permanently resident JVM next to the streaming driver. The probe shows ~1.08 GiB
   resident for a Delta+s3a batch JVM with a 512m heap, and the G1 heap stays committed between runs. That is exactly the
   "second always-hungry JVM" N4 forbids without a reason. Heap creep across thousands of runs is a further risk.
   Rejected.
2. **A stdlib-only Python scheduler (no JVM) that starts a fresh `python3 -m app.gold` child per run (PySpark launches the
   JVM), waits for it, then sleeps – chosen.** The JVM exists only during a run (≈ 20–60 s of every 300 s), and between
   runs the container holds ≈ 20–30 MiB. Every run starts from a clean JVM (no creep). A run killed or timed out leaves
   nothing behind. There is no overlap **by construction**, because one sequential loop runs one child at a time. Cost:
   ~5–8 s JVM start per run, irrelevant at a 5-min cadence.
3. Cron-like host scheduler / `docker compose run` per run from outside. Rejected: it is not part of `docker compose up`
   (Task 6 rule).

### O5. `make gold` (one run now) without a second gold writer
1. `docker compose run gold python3 -m app.gold` while the service keeps running. **Rejected:** two drivers could write
   the same gold table at the same time. With Delta's `S3SingleDriverLogStore` (section 4) two writers can both PUT the
   same `_delta_log/N.json`, and one commit is **silently lost**.
2. A trigger file / IPC into the running scheduler. Works, but it is extra code and needs `exec`.
3. **`stop gold` → one-shot run → `start gold` (always restarted, also on failure) – chosen.** There is never more than
   one gold JVM. It reuses the same entrypoint as the service child and needs no IPC.

### O6. `txnAppId` (A1)
1. Constant per query/output (e.g. `changes_orders:bronze`). If a checkpoint is deleted while its table is kept, `batchId`
   restarts at 0 and Delta **silently skips** every write until the old version is passed, which means data loss (L10,
   LR2). Rejected.
2. **`StreamingQuery.id` (persisted in the checkpoint `metadata`) + `:` + output – chosen.** It is stable across restarts
   from the same checkpoint and new after a checkpoint is deleted. The Delta docs require exactly this ("If you delete the
   streaming checkpoint and restart the query with a new checkpoint, you must provide a different appId").

### O7. Idempotent MERGE (A2)
1. L5 guard only. The result is idempotent, but every replayed batch leaves an extra empty `MERGE` commit (probed D6: a
   no-op MERGE still commits).
2. **Guard + Delta's SQL confs `spark.databricks.delta.write.txnAppId` / `txnVersion`, set on the query's own cloned
   session – chosen.** Delta 3.2.1 honours them for MERGE: the same `(appId, version)` twice gives **one** commit (D5).
   They are session-scoped, and the probe proved each `foreachBatch` runs on its own cloned session, so concurrent
   handlers do not leak into each other (D11).

### O8. Checkpoint file manager on s3a
1. **Spark's default (FileContext-based, write-temp-then-rename; on s3a the rename is copy + delete) – chosen.** MinIO is
   strongly consistent, there is exactly one writer per checkpoint, and the files are tiny. Probed D8.
2. `AbortableStreamBasedCheckpointFileManager` from `spark-hadoop-cloud_2.12:3.5.9` (no rename; Spark cloud-integration
   docs). It is better at scale, but it is a 10th jar for no measurable benefit at 5 queries × one batch / 10 s.
   Rejected; listed as the upgrade if checkpoint latency ever shows up in batch durations. (Jar checksum recorded in
   "Verified versions" so the upgrade does not need research.)

## Decision

### 1. MinIO server + client: built from source (Q8 = c)

| Item | Decision |
|---|---|
| Location | `infra/minio/Dockerfile` (+ `minio-init.sh`, `mc-local`, `lake-rw-policy.json`; scripts **baked** into the image, no bind mount, so no SELinux label is needed) |
| Build stage | `FROM golang:1.26.11-alpine3.24` (index digest `sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab`), `apk add --no-cache git`, `ENV CGO_ENABLED=0 GOTOOLCHAIN=local GOFLAGS=-trimpath MINIO_RELEASE=RELEASE MC_RELEASE=RELEASE` |
| Server source | `git clone --depth 1 --branch RELEASE.2025-10-15T17-29-55Z https://github.com/minio/minio.git`, then **assert** `git rev-parse HEAD` = `9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a` (a moved tag fails the build). Then `go build -tags kqueue -ldflags "$(go run buildscripts/gen-ldflags.go)" -o /out/minio .`, the same flags as upstream's `make build` |
| Client source | `git clone --depth 1 --branch RELEASE.2025-08-13T08-35-41Z https://github.com/minio/mc.git`, assert HEAD = `7394ce0dd2a80935aded936b09fa12cbb3cb8096`, `go build -ldflags "$(go run buildscripts/gen-ldflags.go)" -o /out/mc .` |
| Build checks | `MINIO_RELEASE=RELEASE` / `MC_RELEASE=RELEASE` make the binaries report `RELEASE.<ts>` instead of `DEVELOPMENT.<ts>` (upstream `gen-ldflags.go`). The build stage then runs `/out/minio --version \| grep -q 'RELEASE.2025-10-15T17-29-55Z'` and `/out/mc --version \| grep -q 'RELEASE.2025-08-13T08-35-41Z'` (both must also print the asserted commit id) |
| Runtime stage | `FROM alpine:3.24.4` (index digest `sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf`). It has busybox `wget` for the healthcheck and `sh` for the init script. Binaries go to `/usr/bin/minio`, `/usr/bin/mc`. Non-root user `minio` (uid/gid 1000). `mkdir -p /data && chown 1000:1000 /data` so the new named volume inherits the owner (same lesson as ADR 0004 for `spark_data`). `ENV MC_CONFIG_DIR=/tmp/.mc` (writable for uid 1000). No `ENTRYPOINT` script: `CMD ["minio", "server", "/data", "--console-address", ":9001"]` |
| Image name | `image: mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z` on the `minio` service (+ `build: ./infra/minio`). `minio-init` uses the **same** image (and `build`), so there is one build. A local tag is not `:latest` (AC1 grep) |
| Version identity (AC1) | `docker compose run --rm --no-deps -T --entrypoint minio minio --version` prints `RELEASE.2025-10-15T17-29-55Z (commit-id=9e49d5e7…)`; `… --entrypoint mc …` prints `RELEASE.2025-08-13T08-35-41Z (commit-id=7394ce0d…)` |
| Console | The embedded console on `:9001` serves (probe M2). Since the 2025 community releases it is an **object browser** (login, buckets, prefixes, objects, download). The admin screens (users/policies) were removed upstream. That is enough for F10/AC3/AC20, and users/policies are made by `mc admin` (section 2) |
| Memory | `mem_limit: 768m`, `GOMEMLIMIT=640MiB` (the Go soft limit makes the GC work harder before the cgroup limit). Probe: 198–293 MiB at light s3a load under a 512m limit, so 768m gives AC21's < 90 % room for Delta log listing bursts |
| Healthcheck | `["CMD", "wget", "-q", "-O", "/dev/null", "http://127.0.0.1:9000/minio/health/live"]`, `interval: 10s`, `timeout: 5s`, `retries: 6`, `start_period: 20s` (probe M2: `200 OK` for `/minio/health/live` and `/minio/health/ready`) |

License: MinIO and mc are AGPLv3. We run them unmodified, locally, for a course project, so no obligation is triggered.
The Dockerfile header states the source URLs and the license.

### 2. Init job `minio-init` (F2, Q7)

One-shot, the `connect-init` pattern: `depends_on: minio: service_healthy`, `restart: "on-failure:3"`,
`entrypoint: ["sh", "/usr/local/bin/minio-init.sh"]`. The script is POSIX `sh` with `set -eu` and runs these steps:

1. Validate the env. All four credentials must be set. `SPARK_S3_SECRET_KEY` and `MINIO_ROOT_PASSWORD` need ≥ 8 chars
   (MinIO rule). `SPARK_S3_ACCESS_KEY` must not equal `MINIO_ROOT_USER`. Each failure prints one line naming the
   **variable**, never the value, then `exit 2`.
2. `mc alias set local "$MINIO_URL" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null`, then `mc ready local`
   (the alias set prints no secret, and the output is discarded anyway).
3. `mc mb --ignore-existing "local/$S3_BUCKET"`.
4. Render `lake-rw-policy.json` with the bucket name into `/tmp`, then `mc admin policy create local lake-rw /tmp/…`. A
   re-run updates the policy in place (probed).
5. `mc admin user add local "$SPARK_S3_ACCESS_KEY" "$SPARK_S3_SECRET_KEY"`. A re-run is OK, and a new secret
   **rotates** it.
6. `mc admin policy attach local lake-rw --user "$SPARK_S3_ACCESS_KEY"`. A re-attach prints a message and may return
   non-zero, so the script tolerates exactly that case (`|| mc admin user info … | grep -q 'PolicyName: lake-rw'`).
7. Log one final line `minio-init ok bucket=<b> spark_user=<access key id> policy=lake-rw`. The access key **id** is not
   secret; the secret never is printed.

Policy (probed with exactly these actions: Spark/Delta/s3a read, write, list, multipart and delete all work; creating
another bucket and `mc admin info` are **denied**):

```json
{"Version":"2012-10-17","Statement":[
 {"Effect":"Allow","Action":["s3:GetBucketLocation","s3:ListBucket","s3:ListBucketMultipartUploads"],"Resource":["arn:aws:s3:::${BUCKET}"]},
 {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:AbortMultipartUpload","s3:ListMultipartUploadParts"],"Resource":["arn:aws:s3:::${BUCKET}/*"]}]}
```

The root login is used only by `minio-init`, the console (human) and the `MC` helper. Spark and gold only ever get the
scoped key.

**`MC` helper / `make lake-ls` (spec helper form, F10, AC1).** The image ships `/usr/local/bin/mc-local`:
`mc alias set local "$MINIO_URL" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && exec mc "$@"`. Therefore:

```bash
MC() { docker compose run --rm --no-deps -T --entrypoint mc-local minio-init "$@"; }
```

I rejected `MC_HOST_local=http://user:pass@minio:9000` because it puts the password into a URL, which needs URL-safe
passwords and can surface in error texts.

### 3. Spark image: jars, Delta Python, s3a + Delta configuration

**Jars** – append to `spark/jars.lock` (SHA-256 below; each `.sha1` matched Maven Central). The Dockerfile count check
goes from **5 → 9**:

| Jar | SHA-256 |
|---|---|
| `io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar` | `088e187da689a347a6a8556dcb22318e3dfcfb995d807f5e2c19b4d0a7ee9499` |
| `io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar` | `4dcc179fc4076bda5060a4038f979c53e1f5916cf04971e28f9441db390763c7` |
| `org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar` | `53f9ae03c681a30a50aa17524bd9790ab596b28481858e54efd989a826ed3a4a` |
| `com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar` (≈ 268 MiB) | `873fe7cf495126619997bec21c44de5d992544aea7e632fdc77adb1a0915bae5` |

These 4 are the complete closure. `delta-spark` → `delta-storage` + `antlr4-runtime 4.9.3` (**already in the image**,
must not be added); Spark artefacts are `provided`. `hadoop-aws` → `aws-java-sdk-bundle` (compile) + `wildfly-openssl`
(runtime, used only for TLS channel modes; we run `ssl.enabled=false`, so it is **not** added; probe ran without it) +
`hadoop-common` (`provided`, = image `hadoop-client-api/runtime-3.3.4`). `hadoop-aws` 3.3.4 = image Hadoop 3.3.4, and SDK
1.12.262 = `<aws-java-sdk.version>` in `hadoop-project-3.3.4.pom`.

New class checks in the fetch stage (like Task 4): `io/delta/sql/DeltaSparkSessionExtension.class` and `delta/tables.py`
in `delta-spark_2.12-3.2.1.jar`; `io/delta/storage/S3SingleDriverLogStore.class` in `delta-storage-3.2.1.jar`;
`org/apache/hadoop/fs/s3a/S3AFileSystem.class` in `hadoop-aws-3.3.4.jar`;
`com/amazonaws/auth/EnvironmentVariableCredentialsProvider.class` in the SDK bundle.

**Delta Python API without pip.** `delta-spark_2.12-3.2.1.jar` contains the `delta` Python package (`delta/tables.py`,
probed). Append the jar to `PYTHONPATH` (zipimport) in the Dockerfile `ENV`:
`…:/opt/spark-app:/opt/spark/jars/delta-spark_2.12-3.2.1.jar`. `from delta.tables import DeltaTable` then works in the
job, gold, tests and PySpark one-shots. ADR 0004's "no Python packages" rule stands.

**`spark/conf/spark-defaults.conf` additions.** These are read by every JVM the image starts: the job, gold, `spark-sql`,
the PySpark shell and the tests. There are no secrets in this file.

```
spark.sql.extensions                              io.delta.sql.DeltaSparkSessionExtension
spark.sql.catalog.spark_catalog                   org.apache.spark.sql.delta.catalog.DeltaCatalog
spark.hadoop.fs.s3a.endpoint                      http://minio:9000
spark.hadoop.fs.s3a.endpoint.region               us-east-1
spark.hadoop.fs.s3a.path.style.access             true
spark.hadoop.fs.s3a.connection.ssl.enabled        false
spark.hadoop.fs.s3a.aws.credentials.provider      com.amazonaws.auth.EnvironmentVariableCredentialsProvider
spark.hadoop.fs.s3a.threads.max                   16
spark.hadoop.fs.s3a.connection.maximum            32
spark.hadoop.fs.s3a.max.total.tasks               16
```

**Build addendum 2026-11-27:** also add `spark.databricks.delta.snapshotPartitions 2`. This is a Delta SQL conf that
sets how many partitions are used to build a snapshot (log replay); the key was verified in `DeltaSQLConfBase` 3.2.1.
The default of 50 is sized for a cluster. On `local[2]` the data-engineer measured a gold run at 15–16 s instead of
24–34 s, with identical results. It is not a correctness setting and does not touch checkpoints, so changing it needs
no reset.

Notes:
- The endpoint is the in-network service name, fixed like `kafka:29092`. A second stack (`-p test`) resolves its own
  `minio`.
- The thread/connection caps bound native thread memory (ADR 0004 A3). The defaults (64 threads / 96–200 connections)
  are sized for clusters.
- `extraJavaOptions` changes `-XX:MaxMetaspaceSize=256m` → **`384m`**. Probe D12: a Delta + s3a **batch** JVM already
  uses **190 MiB** of metaspace, and the streaming driver adds the Kafka/Avro/state-store classes, so 256m would be an
  OOM at the first MERGE. It is a cap, not a reservation.
- Unit tests (`make spark-test`, `--network none`) use local paths only. s3a is lazy and is never touched, and the Delta
  extension is needed by the new MERGE/gold tests anyway.

**Credentials in containers.** `spark` and `gold` get `AWS_ACCESS_KEY_ID=${SPARK_S3_ACCESS_KEY:?…}` and
`AWS_SECRET_ACCESS_KEY=${SPARK_S3_SECRET_KEY:?…}` (compose interpolation). One-shot `compose run spark …`
(`make spark-sql`, PySpark shell, AC24) inherits them from the service definition. `config.py` (job and gold) checks
that both variables are **present** when `LAKE_ROOT` starts with `s3a://`, and otherwise exits 2 naming the variable
(F12). It **never reads their values into `Config`**, so the start line cannot contain them (AC22 by construction). No
`fs.s3a.access.key`/`secret.key` anywhere in code, conf, compose or the README.

### 4. Lake and checkpoint layout, single-writer rule

```
s3a://lake/
  bronze/{customers,products,orders}/            Delta, partitioned by ingest_date, delta.appendOnly=true   (stream)
  bronze/quarantine/{customers,products,orders}/ Delta, partitioned by ingest_date, delta.appendOnly=true   (stream, lazily)
  silver/{customers,products,orders}/            Delta, unpartitioned                                     (stream, MERGE)
  gold/agg_order_flow_1m/                        Delta, unpartitioned, append                             (stream)
  gold/{dim_customer,dim_product,dim_date,fact_orders,agg_daily_sales}/  Delta, overwrite per run         (gold job)
  _checkpoints/{changes_customers,changes_products,changes_orders,order_flow_1m,order_flow_1m_console}/  (stream)
```

- `LAKE_ROOT=s3a://${S3_BUCKET:-lake}` and `CHECKPOINT_ROOT=s3a://${S3_BUCKET:-lake}/_checkpoints`. Both are fixed in
  compose and both are required (ADR 0004 §8). One checkpoint per query, never inside a table directory. The leading
  `_` keeps it out of table listings, and the Spark key's policy covers it.
- **Q3 = (a): the `spark_data` volume is removed** from compose (service and `volumes:`). Nothing is written locally
  any more. `/tmp` in the container is scratch (s3a upload buffers, `fs.s3a.fast.upload.buffer=disk` default). README
  note for existing machines: `docker volume rm mini-data-platform_spark_data` (or `down -v`). The Dockerfile's
  `/data` chown may stay (harmless) or go, at the devops-engineer's choice.
- **Single-writer rule (binding).** Delta 3.2 on `s3a://` uses `io.delta.storage.S3SingleDriverLogStore`. It is safe
  only if **at most one JVM writes a given table at any time**: two concurrent writers can both PUT
  `_delta_log/<N>.json`, and one commit is silently lost. Delta 3.2 does not use S3 conditional writes. So:
  - the streaming job is the only writer of `bronze/*`, `silver/*`, `gold/agg_order_flow_1m` and `_checkpoints/*`;
  - the gold job is the only writer of the five gold batch tables (F8);
  - `make lake-optimize` and `make spark-reset` stop **both** `spark` and `gold` first and start them afterwards;
  - `make gold` stops the gold service around its one-shot (section 6);
  - ad-hoc `spark-sql` one-shots are **read-only** by convention (README states it; `DESCRIBE HISTORY`, time travel and
    `SELECT` are reads). Reads are always safe (snapshot isolation; MinIO lists are strongly consistent);
  - AC24 writes only its own scratch prefix `s3a://lake/t5test/`.

### 5. Streaming job: creation, exactly-once, MERGE, schema evolution, order flow

**5.1 Table creation (A3).** At start-up, after the target schemas are resolved from SR (Task 4 flow) and **before**
any query starts, for each configured table `t`:
- `bronze/t`: schema = `<changes_t streaming DataFrame>.schema`. It is known before `start()` from the plan, and needs no
  data. If `not DeltaTable.isDeltaTable(spark, path)` →
  `DeltaTable.createIfNotExists(spark).location(path).addColumns(schema).partitionedBy("ingest_date").property("delta.appendOnly", "true").execute()`.
- `silver/t`: schema = the L4 silver projection applied to an empty DataFrame of that bronze schema (one function,
  shared with the handler, so create-time and MERGE-time schemas cannot drift). Same `isDeltaTable` guard, no
  partitioning, no properties.
- The order-flow queries start only after `bronze/orders` exists (it replaces `ensure_dir`).
- `bronze/quarantine/t` is created **lazily** (AC4 "only after the first quarantined row"). In the handler, when the
  quarantine frame is non-empty and the table is not yet known to exist (cached flag per table), create it with the same
  builder (`appendOnly`, `ingest_date`), then append.
- **Why the `isDeltaTable` guard and not `createIfNotExists` alone:** after an E8 column add, the existing table has
  the column at the **end** (Delta `mergeSchema`) while the code's schema has it after the business columns. A
  schema-checking create on restart could then fail and crash-loop. The guard never compares schemas of existing tables.

**5.2 Exactly-once per (query, batch) (F7, A1, A2).**
- `app_id(query, output) = f"{query.id}:{output}"`, with `output` ∈ `bronze:<t>`, `quarantine:<t>`, `silver:<t>`,
  `gold:agg_order_flow_1m`. `query.id` is the `StreamingQuery.id` from the checkpoint (never `runId`).
- **Handing the id to the handler:** the handler closes over a holder plus a `threading.Event`. The driver sets
  `holder.id = q.id` and the event right after `writeStream…start()` returns. The handler waits on the event (timeout
  120 s, then raise). The first batch can begin before `start()` returns in Python, and the wait blocks only that batch
  thread (proven pattern in probe D11).
- **Appends** (bronze, quarantine, `agg_order_flow_1m`): DataFrameWriter options `txnAppId=<app_id>`,
  `txnVersion=<batchId>`. Bronze/quarantine also get `mergeSchema=true`, keep `partitionBy("ingest_date")` and
  `coalesce(1)`. Probed D1: same version twice → one commit.
- **Silver MERGE**: on `s = batch_df.sparkSession` (the query's **cloned** session; probe D11 shows each query has its
  own and the root session is never touched), set:
  - `spark.databricks.delta.write.txnAppId=<app_id(...,"silver:<t>")>`,
  - `spark.databricks.delta.write.txnVersion=<batchId>`,
  - `spark.databricks.delta.schema.autoMerge.enabled=true`.

  Then run `DeltaTable.forPath(s, path).merge(...)` (L5 clauses, in order), and in `finally` **unset** the two txn keys.
  Delta 3.2.1 does not auto-reset `txnVersion` (`write.txnVersion.autoReset.enabled` default false). A leftover value
  would make the next unrelated write on that session be skipped. Probed D5 (replay → no second commit) and D11 (two
  concurrent queries: each table's log has only its own appId, versions 0..n in order).
- **Handler order** (unchanged from L10): persist → quarantine append → bronze append → silver MERGE → unpersist. A crash
  between bronze and silver re-runs the batch: bronze is skipped by txn, and silver runs (its txn version was not yet
  recorded).
- **Skipped-batch log line (L11 WARNING).** Optional. If implemented, compare the table version
  (`DeltaTable.forPath(s, p).history(1)`) before and after a non-empty write; equal means skipped. It must not add a
  write.
- `ingest_ts` stays in the streaming plan (ADR 0004 §5); a replay is byte-identical.

**5.3 Schema evolution (A4, L13).** Bronze: `mergeSchema=true` on append (probed D2, works on an `appendOnly` table).
Silver: `autoMerge` **only** on the `changes_*` cloned sessions (above), never session-wide in `spark-defaults.conf`,
never in the gold JVM. With `autoMerge` set, Delta merges the schema on DataFrame appends too, which would let a gold
contract break pass silently. Gold selects explicit columns and overwrites without `overwriteSchema`, so a gold schema
change fails loudly until the spec is changed. Probed D7: MERGE with autoMerge adds the new source column.

**5.4 Order-flow source (A8).** `spark.readStream.format("delta").load(<LAKE_ROOT>/bronze/orders)`. No explicit schema,
no `skipChangeCommits`/`ignoreDeletes` (the table is append-only, and `OPTIMIZE` commits are `dataChange=false`, which the
Delta source skips), default `maxFilesPerTrigger`. The S9 plan stays as is, including
`dropDuplicatesWithinWatermark(['cdc_table','order_id','cdc_lsn'])` (Debezium re-sends are logical duplicates with new
offsets). When bronze/orders gains a column (E8), the Delta source stops the query with a schema-change error, so the
driver exits 1 and restarts once. This coincides with Task 4's "new schema id → restart" and needs no extra handling.
Probed D8 (Delta stream source on s3a + s3a checkpoint + txn append).

**5.5 Config / format.** `SPARK_OUTPUT_FORMAT` now accepts only `delta` (default `delta`). The start line shows
`lake_root=s3a://lake checkpoint_root=s3a://lake/_checkpoints format=delta` and nothing else new.

### 6. Gold batch service (F6a, A6, A7)

**Process model (O4.2).**
- `gold` service: `command: ["python3", "-m", "app.gold_service"]` under the image's `tini` (no `-g`). `gold_service` is
  **stdlib only** and never imports `pyspark`.
- Each cycle runs the child `python3 -m app.gold` (the one-shot entrypoint, which also `make gold` uses) with
  `subprocess.run(..., timeout=GOLD_RUN_TIMEOUT_SEC)`. Its stdout/stderr go to the container log (the L11 lines come from
  the child).

**Schedule and non-overlap.**
- Fixed-rate start-to-start: `next_start = max(prev_start + GOLD_INTERVAL_SEC, prev_end)`. The first run starts right
  after the service starts.
- After a `skipped` run (missing source on a clean start), the next run starts after `min(60 s, GOLD_INTERVAL_SEC)`, so
  AC17's "first gold ≤ 12 min" does not depend on luck.
- One loop, one child, so overlap is impossible (F6a 2).
- `GOLD_RUN_TIMEOUT_SEC` (default 240, must be < `GOLD_INTERVAL_SEC`; otherwise exit 2): on timeout the scheduler sends
  SIGTERM, waits 15 s, then SIGKILL, and logs `gold run status=failed … error=Timeout duration_ms=…`. Delta commits are
  atomic per table, so a killed run leaves every table at its last committed version (F6a 1, AC15b).

**Child exit codes:** `0` = `status=ok` **or** `status=skipped` (F6a 5: a missing source does not fail anything, the
WARNING line tells them apart), `1` = failed, `2` = configuration error.

**Healthcheck (A7).** It is based on the run outcome the child reports. The scheduler touches
`/tmp/gold-health/started` at boot and `/tmp/gold-health/last_ok` after every child exit 0 (ok or skipped).
`app/gold_healthcheck.py` (stdlib) exits 0 iff `now − mtime(last_ok or started) ≤ 2 × GOLD_INTERVAL_SEC + 60`. So it
fails when no successful run has finished for more than 2 intervals (F6a 3); a single failed run does not flip it.
Compose: `test: ["CMD", "python3", "/opt/spark-app/app/gold_healthcheck.py"]`, `interval: 30s`, `timeout: 5s`,
`retries: 3`, `start_period: 120s`.

**Signals.** On SIGTERM the scheduler forwards SIGTERM to a running child, waits up to 20 s, SIGKILLs if needed, then
exits 0. `stop_grace_period: 40s`.

**The gold JVM.**
- `SPARK_DRIVER_MEMORY=512m`, master `local[2]` (`SPARK_MASTER` default).
- Session: the Task 4 `SESSION_CONF` (UTC, ANSI off, micros, shuffle partitions 2) plus `spark.ui.enabled=false` (no
  port, less heap).
- App name `mini-data-platform-gold`.
- The same `MALLOC_ARENA_MAX=2` comes from the image `ENV`.

**Reads and writes (A6, L9).**
- Pin each source by its latest version with `DeltaTable.forPath(spark, p).history(1)`, in the L9 order: the 3 silver
  tables, then `bronze/orders`. Then read with `versionAsOf`.
- A source that is `not DeltaTable.isDeltaTable` → `skipped` (probe D10: returns `False` for a missing path, no
  exception).
- Write each of the 5 tables as one `mode("overwrite")` Delta commit in L9 order: `dim_date`, `dim_customer`,
  `dim_product`, `fact_orders`, `agg_daily_sales`.
- No `overwriteSchema`, no `txnAppId` (a deterministic full overwrite is idempotent by construction), `coalesce(1)` per
  table.
- Every table is written every run, so there is no "skip if unchanged" logic. The cost is ≈ 1 MB per run plus old files
  until `VACUUM` (Q9).
- Probe D9: overwrite plus `versionAsOf` time travel work on s3a.

**`make gold` (O5.3):** `$(COMPOSE) stop gold`; `$(COMPOSE) run --rm --no-deps gold python3 -m app.gold`; capture
`rc`; **always** `$(COMPOSE) start gold`; `exit $rc`. The restarted service then runs once at boot (an identical
overwrite, harmless).

### 7. Memory budget and limits (N4, AC21)

| Service | `mem_limit` | Peak basis | Expected peak |
|---|---|---|---|
| postgres / simulator | – (unchanged) | Task 4 release | 55 / 29 MiB |
| kafka, schema-registry, connect, consumer | 1g / 768m / 1g / 256m (unchanged) | Task 4 release: stack 3027 − spark 1340 | ≈ 1 690 MiB together |
| **spark** | **2g** (unchanged) | Task 4 peak 1340 MiB + Delta/s3a classes (metaspace +≈ 100–150 MiB) + s3a pools (capped at 16 threads) | ≈ 1.6–1.8 GiB (≤ 88 %) |
| **minio** | **768m** (`GOMEMLIMIT=640MiB`) | probe 198–293 MiB | ≤ 450 MiB |
| **gold** | **1536m** | probe: Delta+s3a batch JVM with 512m heap = **1.08 GiB** peak; scheduler alone ≈ 20–30 MiB | ≈ 1.1 GiB during a run (≈ 72 %), ≈ 30 MiB between runs |
| minio-init | – (one-shot, exits) | – | ≈ 30 MiB for seconds |
| **Stack, gold run active** | | | **≈ 5.0 GiB ≤ 6 GB** |

Sum of the limits ≈ 7.25 GiB plus postgres/simulator. Limits are ceilings, and AC21 measures the simultaneous peak.
**Pre-approved escalations** (no new ADR needed, record the measured numbers in the release report):

- `spark` → `2560m` if its measured T5-AC21 peak is ≥ 90 % of 2g;
- `gold` `SPARK_DRIVER_MEMORY` → `640m` if a run hits a heap OOM.

Both only if the whole-stack measured peak stays ≤ 6 GB. Anything beyond that comes back to the architect. `SPARK_DRIVER_MEMORY=768m`
for the streaming job and `MALLOC_ARENA_MAX=2` stay.

### 8. Environment variables (F12, final names)

| Variable | Where | Required | Default | Note |
|---|---|---|---|---|
| `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | `.env` → minio, minio-init | yes (`:?`) | – | password ≥ 8 chars |
| `SPARK_S3_ACCESS_KEY` / `SPARK_S3_SECRET_KEY` | `.env` → minio-init (as is), spark + gold (as `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`) | yes (`:?`) | – | Q7 scoped key; secret ≥ 8 chars; ≠ root user |
| `S3_BUCKET` | `.env` → minio-init, `LAKE_ROOT`, `CHECKPOINT_ROOT` | no | `lake` | already in `.env.example` |
| `MINIO_API_HOST_PORT` / `MINIO_CONSOLE_HOST_PORT` | `.env` → compose ports | no | `9000` / `9001` | loopback only |
| `MINIO_URL` | minio-init (compose, fixed) | – | `http://minio:9000` | in-network |
| `GOMEMLIMIT` | minio (compose, fixed) | – | `640MiB` | |
| `LAKE_ROOT` | spark, gold (compose, fixed) | yes | – | `s3a://${S3_BUCKET:-lake}` |
| `CHECKPOINT_ROOT` | spark (compose, fixed) | yes | – | `s3a://${S3_BUCKET:-lake}/_checkpoints` |
| `SPARK_OUTPUT_FORMAT` | spark | no | `delta` | only `delta` valid |
| `GOLD_INTERVAL_SEC` | `.env` → gold | no | `300` | integer ≥ 30 |
| `GOLD_RUN_TIMEOUT_SEC` | gold | no | `240` | integer ≥ 30 and < `GOLD_INTERVAL_SEC` |
| `SPARK_DRIVER_MEMORY` | spark `768m`, gold `512m` (compose, fixed) | – | – | read by Spark's launcher |
| `SPARK_LOG_LEVEL`, `SPARK_MASTER` | spark, gold | no | `INFO`, `local[2]` | as ADR 0004 |

Empty string = unset (unchanged rule). An invalid value → exit 2 with one line naming the variable. `.env.example`
gets placeholders only (e.g. `SPARK_S3_ACCESS_KEY=spark-lake`, `SPARK_S3_SECRET_KEY=change-me-spark`). Rotation =
change `.env`, then `docker compose up -d minio-init spark gold` (init re-sets the secret; the jobs pick up the new env on
recreate).

### 9. Compose, Makefile, operations

- **`minio`**: `<<: *service-defaults`, `build: ./infra/minio`, `image:` per section 1, `command` from the image CMD,
  env root creds + `GOMEMLIMIT`, `volumes: [minio_data:/data]`, ports
  `127.0.0.1:${MINIO_API_HOST_PORT:-9000}:9000` and `127.0.0.1:${MINIO_CONSOLE_HOST_PORT:-9001}:9001`,
  `mem_limit: 768m`, healthcheck (section 1), `stop_grace_period: 30s`, json-file `10m × 3`. No `container_name`.
- **`minio-init`**: same `image` + `build`, `entrypoint: ["sh", "/usr/local/bin/minio-init.sh"]`,
  `depends_on: minio: service_healthy`, `restart: "on-failure:3"`, env per section 8, log rotation.
- **`spark`**: add `image: mini-data-platform-spark:task5` (and keep `build: ./spark`). Add `depends_on`:
  `minio: service_healthy`, `minio-init: service_completed_successfully` (the bucket and key exist before the JVM
  starts, so there is no in-job wait; R10). Add `LAKE_ROOT`/`CHECKPOINT_ROOT` (s3a) and `AWS_*`. **Remove** `spark_data`.
  The rest is unchanged.
- **`gold`**: `image: mini-data-platform-spark:task5` with the **identical** `build: ./spark` (one image ID for both;
  the devops-engineer verifies with `docker compose images`), `command` per section 6, the same `depends_on` as spark (not
  on `spark` itself; silver may be missing, F6a 5), env per section 8, `mem_limit: 1536m`, healthcheck per section 6,
  `stop_grace_period: 40s`, log rotation, **no ports**.
- **Volumes**: add `minio_data`, remove `spark_data`.
- **Makefile** (F11):
  - `lake-ls` → `MC tree`/`ls` on `local/lake`.
  - `spark-sql` reads Delta on s3a. No code change is needed thanks to `spark-defaults.conf`. Read-only by convention.
  - `spark-reset` → `stop spark gold`; `MC rm -r --force local/lake/bronze local/lake/silver local/lake/gold
    local/lake/_checkpoints`; `start spark gold`. It never touches the bucket or other prefixes (e.g. `t5test/`).
  - `gold` (section 6).
  - `lake-optimize` → `stop spark gold`; one `spark-sql` one-shot running `OPTIMIZE` on the 3 bronze + 3 silver tables
    and `VACUUM` (default 7-day retention) on every table; `start spark gold`. Both are probed on `appendOnly` bronze (D4).
  - `spark-test` unchanged.
- **README "Reading data from MinIO"**:
  - console at `http://localhost:9001` with the root login;
  - `MC` / `make lake-ls`;
  - `make spark-sql` with `DESCRIBE HISTORY` and `VERSION AS OF`;
  - a PySpark shell via `docker compose run --rm --no-deps spark pyspark` (or `python3 -i` with `build_session`);
  - **optional host snippet (Q6)**, pinned `pip install "deltalake==1.6.6"` (Python ≥ 3.11). Storage options:
    `AWS_ENDPOINT_URL=http://localhost:9000`, `AWS_REGION=us-east-1`, `AWS_ALLOW_HTTP=true` plus the Spark key. It must
    query through `deltalake.QueryBuilder` (DataFusion SQL). Probe D13: `to_pyarrow_table()` / `to_pyarrow_dataset()`
    print the right result but then **abort at interpreter exit** (`terminate called without an active exception`,
    exit 134) in both 1.6.6 and 1.7.0, which would fail AC20's "runs verbatim". `QueryBuilder` exits cleanly.

### 10. File ownership for Build (parallel, no shared file)

| Owner | Files |
|---|---|
| data-engineer | `spark/app/*.py`: `config.py`, `writer.py`, `job.py`, `main.py`, the new silver MERGE module, `gold.py`, `gold_service.py`, `gold_healthcheck.py`; `spark/tests/*` (AC23 cases incl. txn replay → one commit, `isDeltaTable` guard, gold determinism) |
| devops-engineer | `infra/minio/*` (Dockerfile, `minio-init.sh`, `mc-local`, `lake-rw-policy.json`), `spark/Dockerfile`, `spark/jars.lock`, `spark/conf/spark-defaults.conf`, `docker-compose.yml`, `.env.example`, `Makefile`, `infra/smoke_test.sh` (`T5-` section, `T4-` paths), `README.md` |

Interface between them: env names (section 8), entrypoints `python3 -m app` / `python3 -m app.gold_service` /
`python3 -m app.gold`, the health files (`/tmp/spark-health/*` unchanged, `/tmp/gold-health/{started,last_ok}`) and the
L11 log lines.

## Verified versions

All checked on 2026-11-27.

| Component | Version / tag | Source (link) |
|---|---|---|
| Official MinIO images (rejected) | `minio/minio:RELEASE.2025-09-07T16-13-09Z`, `minio/mc:RELEASE.2025-08-13T08-35-41Z`, `minio/minio:RELEASE.2024-12-07T00-00-00Z`: `docker manifest inspect` → `denied`; Hub API repo → **404**. `quay.io/minio/{minio,mc}` tags → `no such manifest`, API `401` | https://hub.docker.com/v2/repositories/minio/minio/ ; https://quay.io/repository/minio/minio |
| Chainguard (rejected) | `cgr.dev/chainguard/minio:latest` pulls (`sha256:b288eaa7…`); version tag `:2025.10.15` → not found (free tier = `latest` only) | https://www.chainguard.dev/unchained/secure-and-free-minio-chainguard-containers |
| MinIO server source | `RELEASE.2025-10-15T17-29-55Z` = commit `9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a`, last release; repo **archived**; `go 1.24.0`, toolchain `go1.24.8` | https://github.com/minio/minio/releases/tag/RELEASE.2025-10-15T17-29-55Z |
| mc source | `RELEASE.2025-08-13T08-35-41Z` = commit `7394ce0dd2a80935aded936b09fa12cbb3cb8096`, last release; repo **archived**; `go 1.23.0` | https://github.com/minio/mc/releases/tag/RELEASE.2025-08-13T08-35-41Z |
| Go build image | `golang:1.26.11-alpine3.24`, index digest `sha256:ecb67f987aa1a57794c91d19ade7ae0209f2f0f5496aaef9e6ae85ddf92d02ab` (pushed 2026-11-16; Go 1.26 is a supported line, 1.27.4 exists) | https://hub.docker.com/_/golang/tags?name=1.26.11-alpine3.24 |
| MinIO runtime base | `alpine:3.24.4`, index digest `sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf` (amd64, arm64, …) | https://hub.docker.com/_/alpine/tags?name=3.24.4 |
| Spark image | unchanged `spark:3.5.9-scala2.12-java17-python3-ubuntu`, digest still `sha256:8901b8427694267ed719f27aa1498815dbd3573efb3cde447246fbff29d07272` | ADR 0004 |
| Delta ↔ Spark | table: "3.2.x \| 3.5.x" (also 3.3.x \| 3.5.x) | https://docs.delta.io/latest/releases.html |
| delta-spark_2.12 | `3.2.1` (versions 3.2.0, 3.2.1, 3.3.0–3.3.3 exist), sha256 `088e187da689a347a6a8556dcb22318e3dfcfb995d807f5e2c19b4d0a7ee9499`, `.sha1` matched; pom: `delta-storage 3.2.1`, `antlr4-runtime 4.9.3`, Spark 3.5.3 `provided`; contains `delta/*.py`; `DeltaSQLConfBase` has `write.txnAppId`, `write.txnVersion`, `write.txnVersion.autoReset.enabled` (default false) | https://repo1.maven.org/maven2/io/delta/delta-spark_2.12/3.2.1/ |
| delta-storage | `3.2.1`, sha256 `4dcc179fc4076bda5060a4038f979c53e1f5916cf04971e28f9441db390763c7`, `.sha1` matched | https://repo1.maven.org/maven2/io/delta/delta-storage/3.2.1/ |
| hadoop-aws | `3.3.4` (= image `hadoop-client-api-3.3.4`), sha256 `53f9ae03c681a30a50aa17524bd9790ab596b28481858e54efd989a826ed3a4a`, `.sha1` matched; pom deps: SDK bundle (compile), `wildfly-openssl` (runtime, TLS only) | https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/ |
| aws-java-sdk-bundle | `1.12.262` (= `aws-java-sdk.version` in `hadoop-project-3.3.4.pom`), sha256 `873fe7cf495126619997bec21c44de5d992544aea7e632fdc77adb1a0915bae5`, `.sha1` matched, 280 645 251 bytes | https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/ |
| spark-hadoop-cloud_2.12 (not used, O8 upgrade) | `3.5.9`, sha256 `961b0196f7e4d088bdc8de5c7708d60ddacbab20a0f298d6841d6fd408104793`, `.sha1` matched | https://repo1.maven.org/maven2/org/apache/spark/spark-hadoop-cloud_2.12/3.5.9/ |
| Delta idempotent writes | `txnAppId`/`txnVersion` DataFrameWriter options, "Available in Delta Lake 2.0.0 and above"; new checkpoint ⇒ new appId | https://docs.delta.io/latest/delta-streaming.html#idempotent-table-writes-in-foreachbatch |
| deltalake (host, optional) | `1.6.6` (latest 1.7.0 released 2026-11-23, too fresh; both show the same pyarrow exit abort), requires Python ≥ 3.11; tested with `pyarrow 26.0.1` | https://pypi.org/project/deltalake/1.6.6/ |

## 11. Rulings on A1–A8

| # | Ruling |
|---|---|
| A1 | **`StreamingQuery.id` + `:` + output** (O6.2, section 5.2). A deleted checkpoint ⇒ new id ⇒ writes proceed (never a silent skip). The "delete tables and checkpoints together" rule stays as runbook hygiene (`make spark-reset`), but it is no longer load-bearing for data safety |
| A2 | **Verified: Delta 3.2.1 applies `spark.databricks.delta.write.txnAppId/txnVersion` to MERGE** (D5: same version twice → one MERGE commit; the log carries `{"txn":{"appId":…,"version":…}}`). Set on `batch_df.sparkSession` (the query's clone, D11), always unset in `finally` (no auto-reset in 3.2.1). The L5 guard stays as defence in depth |
| A3 | **Create at start-up with an `isDeltaTable` guard** (bronze + silver from the plan's schema; quarantine lazily on first rows; order-flow queries start after `bronze/orders` exists), section 5.1 |
| A4 | **Bronze `mergeSchema=true` per append; silver `autoMerge` on the `changes_*` cloned sessions only; gold never** (section 5.3). Not session-wide in `spark-defaults.conf` |
| A5 | **Verified compatible:** on a `delta.appendOnly=true` table, `mergeSchema` append ✓ (D2), `OPTIMIZE` ✓ (commit `OPTIMIZE`), `VACUUM` ✓ (D4), `DELETE` rejected with `DELTA_CANNOT_MODIFY_APPEND_ONLY` (D3). `make lake-optimize` includes bronze. Note for AC8: after a manual `lake-optimize`, bronze history contains `OPTIMIZE` (AC8 already allows "unless run by hand") |
| A6 | **Full overwrite per table per run, L9 write order and pinned read order, no skip-if-unchanged** (section 6) |
| A7 | **Healthcheck on the reported outcome (`ok`/`skipped` within 2 intervals + 60 s); non-overlap by a single sequential scheduler; `make gold` stops the service around its one-shot** (section 6) |
| A8 | **Accepted as modelled:** Delta streaming source on `bronze/orders`, no schema, no `skipChangeCommits`; S9 dedup stays (section 5.4) |

## 12. Probe results (2026-11-27)

Throwaway containers on a private network (`t5probe`), nothing touched the running stack. I removed them afterwards.

| # | Check | Result |
|---|---|---|
| M1 | Build `minio` + `mc` from the pinned tags with `golang:1.26.11-alpine3.24`, commit SHA asserted | OK in 1 min 42 s (cold), runtime image 208 MB; `minio version DEVELOPMENT.2025-10-15T17-29-55Z (commit-id=9e49d5e7…)`, `Runtime: go1.26.11` (the `RELEASE.` prefix needs `MINIO_RELEASE=RELEASE`, section 1) |
| M2 | Server `minio server /data --console-address :9001`, `-m 512m` | `/minio/health/live` 200, `/minio/health/ready` 200, console HTML on `:9001`; idle 198–293 MiB |
| M3 | Init sequence, each command run **twice** | `mc mb --ignore-existing` ✓✓, `mc admin policy create` ✓✓, `mc admin user add` ✓✓, `mc admin policy attach` ✓✓ (message, user shows `PolicyName: lake-rw`) |
| M4 | Scoped key | put/list/remove in `lake` ✓; `mc mb sp/other` → `Access Denied`; `mc admin info` → `Access Denied` |
| D0 | s3a with `EnvironmentVariableCredentialsProvider`, scoped key, path style, no SSL, `endpoint.region=us-east-1`, the 4 jars on Spark 3.5.9 | every Delta operation below succeeded against MinIO; no `ClassNotFound`/`NoSuchMethod`; no wildfly needed |
| D1 | `createIfNotExists` (+ `appendOnly`, `ingest_date`) twice, then the same append twice with `txnAppId=q1:bronze, txnVersion=0` | 1 row; history `CREATE TABLE`, `WRITE` (one write commit) |
| D2 | `mergeSchema=true` append with a new column on the `appendOnly` table | column added at the end |
| D3 | `DELETE` on `appendOnly` | rejected `DELTA_CANNOT_MODIFY_APPEND_ONLY` |
| D4 | `OPTIMIZE`, `VACUUM` on `appendOnly` | both OK; history gains `OPTIMIZE` |
| D5 | MERGE with SQL confs `write.txnAppId=q1:silver`, `txnVersion=0` twice, then `1` | history `CREATE TABLE`, `MERGE`, `MERGE` (the duplicate skipped); the log has `txn` actions for versions 0 and 1 |
| D6 | No-op MERGE (guard false) without txn confs | **one new (empty) commit**, which is why A2 uses the txn confs |
| D7 | MERGE with `schema.autoMerge.enabled=true` and a new source column | column added |
| D8 | Delta streaming source on the `appendOnly` table → `foreachBatch` txn append, checkpoint on `s3a://`, `availableNow` | OK; 2 rows; `query.id` available |
| D9 | `overwrite` twice + `versionAsOf 0` | 7 rows now, 5 rows at version 0 |
| D10 | `DeltaTable.isDeltaTable` on a missing path | `False`, no exception |
| D11 | Two concurrent `foreachBatch` queries (rate source, 1 s trigger), each setting txn confs on `batch_df.sparkSession` + 0.3 s sleep before MERGE, 20 s | each query on its own session (≠ root, ≠ each other); each target's log holds **only its own** appId, versions 0..5 in order; root session conf untouched |
| D12 | Memory of a Delta+s3a batch JVM (`SPARK_DRIVER_MEMORY=512m`, `MALLOC_ARENA_MAX=2`, `-m 2g`) | container peak **1.08 GiB**; heap 216 MiB used of 512 MiB; **metaspace 190 MiB** used; 341 JVM threads (with s3a caps) |
| D13 | Host-style `deltalake` read of the Spark-written tables (scoped key) | 1.6.6 and 1.7.0 read every table (protocol reader 1 / writer 2). `QueryBuilder` SQL exits 0; the pyarrow paths abort at interpreter exit (134) |

## 13. Notes for other roles (non-blocking)

| # | For | Note |
|---|---|---|
| N-A1 | analyst (AC1) | MinIO is now a **local build** (O1). AC1's "release tags (and digests)" becomes: `docker compose config --images \| grep -i minio` → `mini-data-platform-minio:RELEASE.2025-10-15T17-29-55Z`, plus the two `--version` commands of section 1 printing the pinned releases and commit ids |
| N-A2 | analyst (block 5 helpers) | `MC() { docker compose run --rm --no-deps -T --entrypoint mc-local minio-init "$@"; }` (section 2) |
| N-A3 | analyst (AC11/AC15b/AC25) | `make gold` = stop service → one-shot → start service (section 6). A skipped one-shot exits 0 (the WARNING line tells it apart). AC15b "kill the one-shot container" still works |
| N-D1 | data-engineer | Python 3.10 rules from ADR 0004 still apply to `gold*.py` |

## Consequences

**Easier:**
- A clean machine builds everything it needs from pinned sources and checksums. No registry for MinIO, no `--packages`,
  no internet at container start (AC17).
- Exactly-once into bronze, quarantine, silver and `agg_order_flow_1m` with stock Delta features. `SELECT DISTINCT` is
  no longer needed after a kill.
- Credentials cannot leak through the job's config or Spark conf, because they live only in the process env.
- Gold costs memory only while it runs, and each run starts from a clean JVM.

**Harder / watch out:**
- **MinIO is archived upstream: no further security fixes.** Accepted for a single-user laptop demo: loopback-only
  ports, synthetic data, scoped Spark key. The Go stdlib is current (Go 1.26.11 toolchain). Re-evaluate in Task 6 or
  whenever a CVE affects the S3 API path we use. The fallback is a maintained S3 server, but that changes the course
  baseline and needs the Head of Data.
- The MinIO build needs GitHub and `proxy.golang.org` at **build** time (≈ 2 min cold, cached after). If GitHub ever
  deletes the archived repos, `git clone` fails; then build from a vendored source tarball or move to a maintained
  server (new ADR).
- **Single writer per Delta table** (section 4) is a hard operating rule. Breaking it (e.g. `make gold` running beside the
  service, an `UPDATE` from a one-shot `spark-sql` while the job runs) can lose commits silently.
- The txn confs on the MERGE session **must** be unset in `finally`; a leftover `txnVersion` skips later writes.
- The image grows by ≈ 290 MB (the AWS SDK bundle).
- Metaspace cap raised to 384m; the streaming job's memory must be re-measured (AC21), with escalations pre-approved in
  section 7.
- A Delta schema change on `bronze/orders` restarts the driver once (section 5.4), the same as Task 4's new-id restart.
- Small files and growing `_delta_log`: manual `make lake-optimize` (Q9). Gold overwrites add ≈ 288 versions/day per
  table until `VACUUM`.

**Builders must follow:** sections 1–10 exactly: the source pins and commit asserts, the 9-jar lock, the
`spark-defaults.conf` block, the credentials provider (no keys in conf), the table creation guard, the app id from
`query.id`, txn confs on `batch_df.sparkSession` with `finally`-unset, the gold scheduler model, the memory limits, the
env names, the compose blocks and the ownership split.

**Rollback:** Tasks 1–3 are untouched. Reverting the Task 5 branch restores the Task 4 Parquet job (the `spark_data`
volume is recreated empty, and the stream re-reads Kafka from `earliest`). `minio_data` can then be removed with
`docker volume rm`.
