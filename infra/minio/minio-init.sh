#!/bin/sh
# minio-init.sh – one-shot init of the lake (spec F2, ADR 0005 section 2), run by the `minio-init` compose service
# after `minio` is healthy. Idempotent: every step may run again on an existing volume and still exits 0.
#   1. validate the env (one line naming the VARIABLE on error, never its value; exit 2)
#   2. alias `local` with the root login, wait until the server is ready
#   3. bucket ${S3_BUCKET:-lake}                                 (mc mb --ignore-existing)
#   4. policy `lake-rw` = read/write/list/multipart/delete on that bucket only (re-create = update in place)
#   5. Spark user SPARK_S3_ACCESS_KEY                            (re-add = OK; a new secret rotates it)
#   6. attach `lake-rw` to the Spark user                         (already attached = OK)
# Secrets never reach stdout/stderr: mc output that could echo arguments is discarded, our own lines name only the
# bucket, the policy and the access key ID (an ID, not a secret).
set -eu

POLICY_TEMPLATE=/usr/local/share/minio/lake-rw-policy.json
POLICY_NAME=lake-rw
S3_BUCKET="${S3_BUCKET:-lake}"
MINIO_URL="${MINIO_URL:-http://minio:9000}"
READY_TIMEOUT_SEC="${MINIO_INIT_READY_TIMEOUT_SEC:-120}"

log() { echo "minio-init $*"; }
die() { echo "minio-init error: $1" >&2; exit "${2:-1}"; }

# The alias config holds the root secret; remove it on every exit (compose also puts /tmp on a tmpfs).
cleanup() { rm -rf "${MC_CONFIG_DIR:-/tmp/.mc}" "${TMPDIR:-/tmp}/lake-rw-policy.json"; }
trap cleanup EXIT

# ---- 1. environment ------------------------------------------------------------------------------------------------
for v in MINIO_ROOT_USER MINIO_ROOT_PASSWORD SPARK_S3_ACCESS_KEY SPARK_S3_SECRET_KEY; do
    eval "val=\${$v:-}"
    # shellcheck disable=SC2154  # set by the eval above
    [ -n "$val" ] || die "$v is not set (see .env.example)" 2
done
# MinIO rejects secrets shorter than 8 characters and access keys shorter than 3.
[ "${#MINIO_ROOT_PASSWORD}" -ge 8 ] || die "MINIO_ROOT_PASSWORD must have at least 8 characters" 2
[ "${#SPARK_S3_SECRET_KEY}" -ge 8 ] || die "SPARK_S3_SECRET_KEY must have at least 8 characters" 2
[ "${#SPARK_S3_ACCESS_KEY}" -ge 3 ] || die "SPARK_S3_ACCESS_KEY must have at least 3 characters" 2
[ "$SPARK_S3_ACCESS_KEY" != "$MINIO_ROOT_USER" ] || die "SPARK_S3_ACCESS_KEY must differ from MINIO_ROOT_USER" 2
# S3 bucket naming rules (lower case, digits, dot, dash; 3-63 chars). Also keeps the sed below safe.
printf '%s' "$S3_BUCKET" | grep -Eq '^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$' || die "S3_BUCKET is not a valid bucket name" 2

# ---- 2. alias + readiness ------------------------------------------------------------------------------------------
mc alias set local "$MINIO_URL" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null 2>&1 \
    || die "cannot configure the mc alias for $MINIO_URL (server down or wrong MINIO_ROOT_USER / MINIO_ROOT_PASSWORD)"
# `mc ready` waits until the server accepts requests; bounded so a broken server fails the job (restart on-failure).
timeout "$READY_TIMEOUT_SEC" mc ready local >/dev/null 2>&1 || die "MinIO at $MINIO_URL not ready after ${READY_TIMEOUT_SEC}s"
log "server ready url=$MINIO_URL"

# ---- 3. bucket -----------------------------------------------------------------------------------------------------
if mc stat "local/$S3_BUCKET" >/dev/null 2>&1; then
    log "bucket $S3_BUCKET already exists"
else
    mc mb --ignore-existing "local/$S3_BUCKET" >/dev/null || die "cannot create bucket $S3_BUCKET"
    log "bucket $S3_BUCKET created"
fi

# ---- 4. policy -----------------------------------------------------------------------------------------------------
policy_file="${TMPDIR:-/tmp}/lake-rw-policy.json"
sed "s/\${BUCKET}/$S3_BUCKET/g" "$POLICY_TEMPLATE" >"$policy_file"
mc admin policy create local "$POLICY_NAME" "$policy_file" >/dev/null || die "cannot create policy $POLICY_NAME"
log "policy $POLICY_NAME created/updated (bucket $S3_BUCKET only)"

# ---- 5. Spark user -------------------------------------------------------------------------------------------------
# stdout/stderr discarded: mc echoes the command arguments in some error texts, and one of them is the secret.
mc admin user add local "$SPARK_S3_ACCESS_KEY" "$SPARK_S3_SECRET_KEY" >/dev/null 2>&1 \
    || die "cannot create/update user $SPARK_S3_ACCESS_KEY"
log "user $SPARK_S3_ACCESS_KEY created/updated"

# ---- 6. attach -----------------------------------------------------------------------------------------------------
# A re-attach exits non-zero ("policy change is already in effect"); that is success if the policy is attached.
if mc admin policy attach local "$POLICY_NAME" --user "$SPARK_S3_ACCESS_KEY" >/dev/null 2>&1; then
    log "policy $POLICY_NAME attached to $SPARK_S3_ACCESS_KEY"
elif mc admin user info local "$SPARK_S3_ACCESS_KEY" 2>/dev/null | grep -Eq "^PolicyName: *(.*,)?$POLICY_NAME(,|\$)"; then
    log "policy $POLICY_NAME already attached to $SPARK_S3_ACCESS_KEY"
else
    die "cannot attach policy $POLICY_NAME to $SPARK_S3_ACCESS_KEY"
fi

log "ok bucket=$S3_BUCKET spark_user=$SPARK_S3_ACCESS_KEY policy=$POLICY_NAME"
