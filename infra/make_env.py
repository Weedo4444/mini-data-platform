#!/usr/bin/env python3
"""`make env`: create .env from .env.example with random secrets and random MinIO access keys (ADR 0006 section 5,
changed by ADR 0007 section 7).

- New .env: all generated keys get random values, every other line of .env.example stays byte-identical.
- Existing .env: never changes a line. Generated keys that have no active `KEY=` line (e.g. the Task 7 dashboard keys
  after `git pull`) are APPENDED with random values in one write (O_APPEND, no truncate, no chmod), so the old bytes
  stay an exact prefix of the file. Nothing missing = file untouched. Plus a key-name warning for placeholder values.
- Generated keys: 4 secrets of 32 [A-Za-z0-9]; MINIO_ROOT_USER = admin-<14>, SPARK_S3_ACCESS_KEY = spark-<14>,
  DASHBOARD_S3_ACCESS_KEY = dash-<14> (random access keys remove the precondition of CVE-2026-41145 / CVE-2026-40344;
  the prefixes keep the three IDs different, which minio-init requires). Alphanumerics only, so no quoting issue in
  compose, JDBC or mc.
- Only the value after the first `=` of those keys changes; every other line of .env.example stays byte-identical.
- Written with O_CREAT|O_EXCL and mode 0600: atomic never-overwrite, and the mode does not depend on the umask.
- Output: file name, mode and key NAMES only. A value is never printed.

Stdlib only, Python >= 3.9. Usage: python3 infra/make_env.py [--dir DIR]  (DIR defaults to the repository root)
"""
from __future__ import annotations

import argparse
import os
import secrets
import string
import sys
from datetime import date
from pathlib import Path

ALPHABET = string.ascii_letters + string.digits
# key -> (prefix, number of random characters)
GENERATED: dict[str, tuple[str, int]] = {
    "POSTGRES_PASSWORD": ("", 32),
    "MINIO_ROOT_PASSWORD": ("", 32),
    "SPARK_S3_SECRET_KEY": ("", 32),
    "MINIO_ROOT_USER": ("admin-", 14),
    "SPARK_S3_ACCESS_KEY": ("spark-", 14),
    # Task 7 (ADR 0007 section 7): the dashboard's gold-only read key. Order = order of an appended block and of the
    # `appended:` line (T7-AC18 expects the access key first).
    "DASHBOARD_S3_ACCESS_KEY": ("dash-", 14),
    "DASHBOARD_S3_SECRET_KEY": ("", 32),
}
# The Task 6 keys: if one of them is appended to an existing .env, a running stack still uses its old value.
TASK6_KEYS = ("POSTGRES_PASSWORD", "MINIO_ROOT_PASSWORD", "SPARK_S3_SECRET_KEY", "MINIO_ROOT_USER", "SPARK_S3_ACCESS_KEY")
PREFIX = "make env:"


def random_value(prefix: str, n: int) -> str:
    return prefix + "".join(secrets.choice(ALPHABET) for _ in range(n))


def split_key(line: str) -> str | None:
    """Key of an active `KEY=value` line, else None (comments, blanks, commented-out keys)."""
    if "=" not in line or line.lstrip().startswith("#"):
        return None
    return line.split("=", 1)[0].strip()


def read_values(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        key = split_key(line)
        if key is not None:
            values[key] = line.split("=", 1)[1].strip()
    return values


def append_missing(target: Path, current: dict[str, str]) -> int:
    """Append the generated keys that have no active line in .env; never change an existing byte (T7-AC18)."""
    missing = [k for k in GENERATED if k not in current]
    if not missing:
        print(f"{PREFIX} .env exists, kept unchanged")
        return 0
    try:
        with target.open("rb") as fh:
            size = fh.seek(0, os.SEEK_END)
            if size:
                fh.seek(-1, os.SEEK_END)
            ends_with_newline = size == 0 or fh.read(1) == b"\n"
    except OSError as exc:
        print(f"{PREFIX} ERROR: cannot read .env ({type(exc).__name__}); nothing appended", file=sys.stderr)
        return 1
    lines = [f"# --- appended by make env {date.today().isoformat()}: generated keys that were missing ---\n"]
    lines += [f"{k}={random_value(*GENERATED[k])}\n" for k in missing]
    buf = ("" if ends_with_newline else "\n") + "".join(lines)
    # O_APPEND without O_CREAT/O_TRUNC: the old content stays an exact prefix, the file is never re-created, and the
    # mode is left as it is (600 for every file `make env` created). One write call = one buffer.
    try:
        fd = os.open(target, os.O_WRONLY | os.O_APPEND)
    except OSError as exc:
        print(f"{PREFIX} ERROR: cannot open .env for appending ({type(exc).__name__}); nothing appended",
              file=sys.stderr)
        return 1
    try:
        data = buf.encode("utf-8")
        written = os.write(fd, data)
        if written != len(data):
            print(f"{PREFIX} ERROR: short write to .env ({written} of {len(data)} bytes); check the file end",
                  file=sys.stderr)
            return 1
        os.fsync(fd)
    finally:
        os.close(fd)
    print(f"{PREFIX} .env exists, appended: {' '.join(missing)}")
    for key in missing:
        if key in TASK6_KEYS:
            print(f"{PREFIX} WARNING: {key} was missing and got a new random value; "
                  f"an existing stack still uses the old one")
    return 0


def update_existing(target: Path, placeholders: dict[str, str]) -> int:
    try:
        current = read_values(target)
    except (OSError, UnicodeDecodeError) as exc:
        # Unreadable = we cannot tell what is missing; appending blindly could duplicate a key. Change nothing.
        print(f"{PREFIX} ERROR: cannot read .env ({type(exc).__name__}); nothing appended", file=sys.stderr)
        return 1
    rc = append_missing(target, current)
    for key in GENERATED:
        if key in current and key in placeholders and current[key] == placeholders[key]:
            print(f"{PREFIX} WARNING: {key} still has the placeholder value from .env.example "
                  f"(replace it by hand; see README 'Upgrading an existing stack')")
    return rc


def main() -> int:
    ap = argparse.ArgumentParser(description="Create .env from .env.example with random secrets; on an existing "
                                             ".env only append missing generated keys (never changes a line).")
    ap.add_argument("--dir", default=str(Path(__file__).resolve().parent.parent),
                    help="directory holding .env.example and the .env to create (default: repository root)")
    args = ap.parse_args()
    root = Path(args.dir)
    example, target = root / ".env.example", root / ".env"

    if not example.is_file():
        print(f"{PREFIX} ERROR: {example} not found", file=sys.stderr)
        return 1
    placeholders = read_values(example)

    if target.exists():
        return update_existing(target, placeholders)

    raw = example.read_bytes().decode("utf-8")
    out: list[str] = []
    done: list[str] = []
    for line in raw.splitlines(keepends=True):
        key = split_key(line)
        if key in GENERATED and key not in done:
            body = line.rstrip("\r\n")
            eol = line[len(body):]
            prefix, n = GENERATED[key]
            out.append(body.split("=", 1)[0] + "=" + random_value(prefix, n) + eol)
            done.append(key)
        else:
            out.append(line)
    missing = [k for k in GENERATED if k not in done]
    if missing:
        print(f"{PREFIX} ERROR: .env.example lacks the keys {' '.join(missing)}; .env not created", file=sys.stderr)
        return 1

    try:
        fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:  # created by someone else since the check above: still never overwrite
        print(f"{PREFIX} .env exists, kept unchanged")
        return 0
    try:
        # O_CREAT applies `mode & ~umask`; fchmod makes it exactly 600 whatever the umask.
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as fh:
            fh.write("".join(out))
    except BaseException:
        target.unlink(missing_ok=True)  # never leave a half-written .env behind
        raise
    mode = oct(target.stat().st_mode & 0o777)[2:]
    print(f"{PREFIX} created .env (mode {mode}) from .env.example with random values for: {' '.join(done)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
