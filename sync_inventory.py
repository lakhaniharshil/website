#!/usr/bin/env python3
"""
Sync latest inventory feed from upstream FTP -> SiteGround FTP for WP Stock Updater.

Pipeline:
  1. Download newest *.csv from source FTP (11-col raw ERP format)
  2. Validate source format
  3. Filter to known SKUs from known_skus.txt (allowlist)
  4. Sum Quantity OH across Loc Codes per SKU
  5. Validate output
  6. Upload 2-col SKU,Stock file to SiteGround FTP

Designed to NEVER push a bad file. Multiple gates abort before upload.
"""

import csv
import hashlib
import io
import os
import sys
from collections import defaultdict
from datetime import datetime, timezone
from ftplib import FTP, error_perm

# ---- Config ----
SRC_HOST = os.environ["SRC_FTP_HOST"]
SRC_USER = os.environ["SRC_FTP_USER"]
SRC_PASS = os.environ["SRC_FTP_PASS"]
SRC_DIR  = os.environ.get("SRC_FTP_DIR", "/Ftpfiles/Jewlry Inv")

DST_HOST = os.environ["DST_FTP_HOST"]
DST_USER = os.environ["DST_FTP_USER"]
DST_PASS = os.environ["DST_FTP_PASS"]
DST_DIR  = os.environ.get("DST_FTP_DIR", "/")

KNOWN_SKUS_FILE = os.environ.get("KNOWN_SKUS_FILE", "known_skus.txt")

# Source-side gates
MIN_SRC_BYTES    = int(os.environ.get("MIN_SRC_BYTES", "50000"))
MIN_SRC_ROWS     = int(os.environ.get("MIN_SRC_ROWS", "1500"))

# Output-side gates
MIN_OUT_ROWS     = int(os.environ.get("MIN_OUT_ROWS", "1500"))
MIN_MATCH_PCT    = float(os.environ.get("MIN_MATCH_PCT", "0.7"))   # 70% of known SKUs must appear
MIN_IN_STOCK_PCT = float(os.environ.get("MIN_IN_STOCK_PCT", "0.4"))

# Expected source header (substring match, since column order/spacing could vary slightly)
SRC_REQUIRED_COLS = ["Item#", "Quantity OH"]
DST_FILENAME      = os.environ.get("DST_FILENAME", "")  # blank = use source filename
DRY_RUN           = os.environ.get("DRY_RUN", "").lower() in ("1", "true", "yes")


def log(msg):
    print(f"[{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%SZ')}] {msg}", flush=True)


def die(msg, code=1):
    print(f"::error::ABORT: {msg}", file=sys.stderr, flush=True)
    sys.exit(code)


def load_known_skus():
    """Load allowlist of SKUs that exist on the WP site."""
    if not os.path.exists(KNOWN_SKUS_FILE):
        die(f"Allowlist file not found: {KNOWN_SKUS_FILE}")
    with open(KNOWN_SKUS_FILE, encoding="utf-8") as f:
        skus = {line.strip() for line in f if line.strip() and not line.startswith("#")}
    if len(skus) < 100:
        die(f"Allowlist suspiciously small ({len(skus)} SKUs)")
    log(f"Loaded {len(skus)} known SKUs from {KNOWN_SKUS_FILE}")
    return skus


def pick_latest_csv(ftp):
    ftp.cwd(SRC_DIR)
    files = []
    try:
        for name, facts in ftp.mlsd():
            if name.lower().endswith(".csv") and facts.get("type") == "file":
                files.append((facts.get("modify", "0"), name))
    except (error_perm, AttributeError):
        log("MLSD unsupported, falling back to NLST + MDTM")
        for name in ftp.nlst():
            if not name.lower().endswith(".csv"):
                continue
            try:
                modify = ftp.sendcmd(f"MDTM {name}").split()[-1]
            except error_perm:
                modify = "0"
            files.append((modify, name))

    if not files:
        die(f"No .csv files found in {SRC_DIR}")
    files.sort(reverse=True)
    latest_mtime, latest_name = files[0]
    log(f"Source has {len(files)} CSV(s); latest: {latest_name} (mtime={latest_mtime})")
    return latest_name


def download(ftp, filename):
    buf = io.BytesIO()
    ftp.retrbinary(f"RETR {filename}", buf.write)
    return buf.getvalue()


def parse_source(data):
    """Parse source CSV, return list of (item_sku, quantity_int) tuples."""
    if len(data) < MIN_SRC_BYTES:
        die(f"Source file too small: {len(data)} < {MIN_SRC_BYTES}")

    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        try:
            text = data.decode("latin-1")
            log("WARN: source not UTF-8, decoded as latin-1")
        except Exception as e:
            die(f"Cannot decode source: {e}")

    reader = csv.DictReader(io.StringIO(text))
    fieldnames = reader.fieldnames or []
    log(f"Source columns: {fieldnames}")

    for col in SRC_REQUIRED_COLS:
        if col not in fieldnames:
            die(f"Source missing required column: {col!r} (got {fieldnames})")

    rows = []
    bad_qty = 0
    for i, row in enumerate(reader, 2):
        sku = (row.get("Item#") or "").strip()
        if not sku:
            continue
        qty_raw = (row.get("Quantity OH") or "").strip()
        if not qty_raw:
            qty = 0
        else:
            try:
                # Handle "1.0" etc by going through float
                qty = int(float(qty_raw))
            except ValueError:
                bad_qty += 1
                continue
        rows.append((sku, qty))

    if bad_qty:
        log(f"WARN: {bad_qty} rows had non-numeric Quantity OH (skipped)")

    if len(rows) < MIN_SRC_ROWS:
        die(f"Source row count too low: {len(rows)} < {MIN_SRC_ROWS}")

    log(f"Parsed {len(rows)} usable rows from source")
    return rows


def transform(src_rows, known_skus):
    """Filter to known SKUs and sum quantities across Loc Codes."""
    totals = defaultdict(int)
    matched_rows = 0
    for sku, qty in src_rows:
        if sku in known_skus:
            totals[sku] += qty
            matched_rows += 1

    log(
        f"Match: {matched_rows} source rows -> {len(totals)} distinct SKUs "
        f"({len(totals)}/{len(known_skus)} = {len(totals)/len(known_skus):.1%} of allowlist)"
    )
    return totals


def validate_output(totals, known_skus):
    if len(totals) < MIN_OUT_ROWS:
        die(f"Output row count too low: {len(totals)} < {MIN_OUT_ROWS}")

    match_pct = len(totals) / len(known_skus)
    if match_pct < MIN_MATCH_PCT:
        die(
            f"Only {len(totals)}/{len(known_skus)} ({match_pct:.1%}) of allowlist SKUs "
            f"appear in source; floor is {MIN_MATCH_PCT:.0%}. Refusing to push."
        )

    in_stock = sum(1 for q in totals.values() if q > 0)
    pct = in_stock / len(totals)
    if pct < MIN_IN_STOCK_PCT:
        die(
            f"Only {in_stock}/{len(totals)} ({pct:.1%}) SKUs have Stock > 0; "
            f"floor is {MIN_IN_STOCK_PCT:.0%}. Refusing to push."
        )

    log(f"Output checks PASSED: {len(totals)} rows, {in_stock} in stock ({pct:.1%})")


def build_output_csv(totals, known_skus):
    """Emit SKU,Stock CSV. Include ALL known SKUs; missing ones get blank Stock
    (matches the pattern in the existing WP file where 221 SKUs have blank Stock)."""
    buf = io.StringIO()
    buf.write("\ufeff")  # UTF-8 BOM (matches existing WP file format)
    writer = csv.writer(buf, lineterminator="\r\n")
    writer.writerow(["SKU", "Stock"])
    for sku in sorted(known_skus):
        stock = totals.get(sku)
        writer.writerow([sku, "" if stock is None else stock])
    return buf.getvalue().encode("utf-8")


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

    known_skus = load_known_skus()

    with FTP(SRC_HOST, timeout=60) as ftp:
        ftp.login(SRC_USER, SRC_PASS)
        src_filename = pick_latest_csv(ftp)
        data = download(ftp, src_filename)

    log(f"Downloaded {src_filename}: {len(data)} bytes, sha256={hashlib.sha256(data).hexdigest()[:12]}")

    src_rows = parse_source(data)
    totals = transform(src_rows, known_skus)
    validate_output(totals, known_skus)

    out_data = build_output_csv(totals, known_skus)
    out_filename = DST_FILENAME or src_filename
    log(f"Built output: {len(out_data)} bytes, sha256={hashlib.sha256(out_data).hexdigest()[:12]}")

    upload(out_filename, out_data)

    log(f"Done. Synced {len(totals)}/{len(known_skus)} SKUs as {out_filename}.")


if __name__ == "__main__":
    main()
