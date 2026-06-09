#!/usr/bin/env python3
"""
Sync the latest inventory CSV from the upstream FTP feed to the SiteGround FTP
where the WP "FTP Stock Updater" plugin reads from.

Designed to be paranoid: NEVER push a file that could wipe out live stock.
Multiple gates abort the push before it reaches the destination.
"""

import csv
import hashlib
import io
import os
import sys
from datetime import datetime, timezone
from ftplib import FTP, error_perm

# ---- Config from env / GH Secrets ----
SRC_HOST = os.environ["SRC_FTP_HOST"]
SRC_USER = os.environ["SRC_FTP_USER"]
SRC_PASS = os.environ["SRC_FTP_PASS"]
SRC_DIR  = os.environ.get("SRC_FTP_DIR", "/Ftpfiles/Jewlry Inv")

DST_HOST = os.environ["DST_FTP_HOST"]
DST_USER = os.environ["DST_FTP_USER"]
DST_PASS = os.environ["DST_FTP_PASS"]
DST_DIR  = os.environ.get("DST_FTP_DIR", "/")

# Safety floors — tune via env
MIN_ROWS         = int(os.environ.get("MIN_ROWS", "1500"))
MIN_BYTES        = int(os.environ.get("MIN_BYTES", "5000"))
MIN_IN_STOCK_PCT = float(os.environ.get("MIN_IN_STOCK_PCT", "0.5"))
MIN_KJ_PREFIX_PCT = float(os.environ.get("MIN_KJ_PREFIX_PCT", "0.9"))
EXPECTED_HEADER  = "SKU,Stock"
DRY_RUN          = os.environ.get("DRY_RUN", "").lower() in ("1", "true", "yes")


def log(msg):
    print(f"[{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%SZ')}] {msg}", flush=True)


def die(msg, code=1):
    print(f"::error::ABORT: {msg}", file=sys.stderr, flush=True)
    sys.exit(code)


def pick_latest_csv(ftp):
    """Find the most recently modified .csv in SRC_DIR. Falls back if MLSD unsupported."""
    ftp.cwd(SRC_DIR)
    files = []

    # Try MLSD first (gives modify time directly)
    try:
        for name, facts in ftp.mlsd():
            if name.lower().endswith(".csv") and facts.get("type") == "file":
                files.append((facts.get("modify", "0"), name))
    except (error_perm, AttributeError):
        # Fallback: NLST + MDTM per file
        log("MLSD unsupported, falling back to NLST + MDTM")
        for name in ftp.nlst():
            if not name.lower().endswith(".csv"):
                continue
            try:
                resp = ftp.sendcmd(f"MDTM {name}")
                modify = resp.split()[-1]
            except error_perm:
                modify = "0"
            files.append((modify, name))

    if not files:
        die(f"No .csv files found in {SRC_DIR}")

    files.sort(reverse=True)  # newest first
    latest_mtime, latest_name = files[0]
    log(f"Source has {len(files)} CSV(s); latest: {latest_name} (mtime={latest_mtime})")
    return latest_name


def download(ftp, filename):
    buf = io.BytesIO()
    ftp.retrbinary(f"RETR {filename}", buf.write)
    return buf.getvalue()


def safety_checks(data, filename):
    """Run a battery of checks. Any failure aborts the push."""
    # 1) Size
    if len(data) < MIN_BYTES:
        die(f"File too small: {len(data)} bytes < MIN_BYTES={MIN_BYTES}")

    # 2) Decode (handle UTF-8 BOM)
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError as e:
        die(f"Cannot decode as UTF-8: {e}")

    # 3) Header
    lines = text.splitlines()
    if not lines:
        die("File has no lines")
    first = lines[0].strip().replace('"', '')
    if first != EXPECTED_HEADER:
        die(f"Unexpected header: {first!r} (expected {EXPECTED_HEADER!r})")

    # 4) Parse rows
    rows = list(csv.DictReader(io.StringIO(text)))
    if len(rows) < MIN_ROWS:
        die(f"Row count too low: {len(rows)} < MIN_ROWS={MIN_ROWS}")

    # 5) Every row must have a SKU
    missing_sku = sum(1 for r in rows if not (r.get("SKU") or "").strip())
    if missing_sku:
        die(f"{missing_sku} rows have empty SKU")

    # 6) Stock values must be int or blank
    bad_stock = []
    for i, r in enumerate(rows, 2):  # line 2 = first data row
        s = (r.get("Stock") or "").strip()
        if s and not s.lstrip("-").isdigit():
            bad_stock.append(i)
    if bad_stock:
        die(f"{len(bad_stock)} rows have non-integer Stock (first at line {bad_stock[0]})")

    # 7) At least N% of rows must have Stock > 0 — guards against mass zero-out
    in_stock = sum(
        1 for r in rows
        if (r.get("Stock") or "").strip().isdigit() and int(r["Stock"]) > 0
    )
    pct = in_stock / len(rows)
    if pct < MIN_IN_STOCK_PCT:
        die(
            f"Only {in_stock}/{len(rows)} ({pct:.1%}) rows have Stock > 0; "
            f"floor is {MIN_IN_STOCK_PCT:.0%}. Refusing to push (likely bad feed)."
        )

    # 8) SKU prefix sanity — Kira SKUs start with KJ
    kj = sum(1 for r in rows if r["SKU"].upper().startswith("KJ"))
    kj_pct = kj / len(rows)
    if kj_pct < MIN_KJ_PREFIX_PCT:
        die(f"Only {kj}/{len(rows)} ({kj_pct:.1%}) SKUs start with 'KJ' — unexpected format")

    log(
        f"Safety checks PASSED: {len(rows)} rows, {len(data)} bytes, "
        f"{in_stock} in stock ({pct:.1%}), {kj} KJ-prefixed ({kj_pct:.1%})"
    )
    return len(rows)


def upload(filename, data):
    if DRY_RUN:
        log(f"[DRY_RUN] Would upload {filename} ({len(data)} bytes) to {DST_HOST}:{DST_DIR}")
        return
    with FTP(DST_HOST, timeout=60) as ftp:
        ftp.login(DST_USER, DST_PASS)
        if DST_DIR and DST_DIR not in ("/", ""):
            ftp.cwd(DST_DIR)
        ftp.storbinary(f"STOR {filename}", io.BytesIO(data))
    log(f"Uploaded {filename} ({len(data)} bytes) to {DST_HOST}:{DST_DIR}")


def main():
    log(f"Starting inventory sync (DRY_RUN={DRY_RUN})")

    with FTP(SRC_HOST, timeout=60) as ftp:
        ftp.login(SRC_USER, SRC_PASS)
        latest = pick_latest_csv(ftp)
        data = download(ftp, latest)

    sha = hashlib.sha256(data).hexdigest()[:12]
    log(f"Downloaded {latest}: {len(data)} bytes, sha256={sha}")

    rows = safety_checks(data, latest)
    upload(latest, data)

    log(f"Done. Synced {latest} ({rows} rows).")


if __name__ == "__main__":
    main()
