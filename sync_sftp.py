#!/usr/bin/env python3
"""
Sync latest inventory feed from upstream FTP -> sftpcloud.io.
Same transform and safety gates as sync_inventory.py, but uploads via SFTP only.
"""

import csv
import hashlib
import io
import os
import sys
from collections import defaultdict
from datetime import datetime, timezone
from ftplib import FTP, error_perm

# ---- Source ----
SRC_HOST = os.environ["SRC_FTP_HOST"]
SRC_USER = os.environ["SRC_FTP_USER"]
SRC_PASS = os.environ["SRC_FTP_PASS"]
SRC_DIR  = os.environ.get("SRC_FTP_DIR", "/Ftpfiles/Jewlry Inv")

# ---- SFTP destination ----
SFTP_HOST = os.environ["SFTP2_HOST"]
SFTP_USER = os.environ["SFTP2_USER"]
SFTP_PASS = os.environ["SFTP2_PASS"]
SFTP_DIR  = os.environ.get("SFTP2_DIR", "/")

KNOWN_SKUS_FILE = os.environ.get("KNOWN_SKUS_FILE", "known_skus.txt")

MIN_SRC_BYTES    = int(os.environ.get("MIN_SRC_BYTES", "50000"))
MIN_SRC_ROWS     = int(os.environ.get("MIN_SRC_ROWS", "1000"))
MIN_OUT_ROWS     = int(os.environ.get("MIN_OUT_ROWS", "1000"))
MIN_MATCH_PCT    = float(os.environ.get("MIN_MATCH_PCT", "0.4"))
MIN_IN_STOCK_PCT = float(os.environ.get("MIN_IN_STOCK_PCT", "0.3"))

SRC_REQUIRED_COLS = ["Item#", "Quantity OH"]
DST_FILENAME      = os.environ.get("DST_FILENAME", "")
DRY_RUN           = os.environ.get("DRY_RUN", "").lower() in ("1", "true", "yes")


def log(msg):
    print(f"[{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%SZ')}] {msg}", flush=True)


def die(msg, code=1):
    print(f"::error::ABORT: {msg}", file=sys.stderr, flush=True)
    sys.exit(code)


def load_known_skus():
    if not os.path.exists(KNOWN_SKUS_FILE):
        die(f"Allowlist file not found: {KNOWN_SKUS_FILE}")
    with open(KNOWN_SKUS_FILE, encoding="utf-8") as f:
        skus = {line.strip() for line in f if line.strip() and not line.startswith("#")}
    if len(skus) < 100:
        die(f"Allowlist suspiciously small ({len(skus)} SKUs)")
    log(f"Loaded {len(skus)} known SKUs")
    return skus


def pick_latest_csv(ftp):
    ftp.cwd(SRC_DIR)
    files = []
    try:
        for name, facts in ftp.mlsd():
            if name.lower().endswith(".csv") and facts.get("type") == "file":
                files.append((facts.get("modify", "0"), name))
    except (error_perm, AttributeError):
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
    log(f"Latest source CSV: {latest_name} (mtime={latest_mtime})")
    return latest_name


def download(ftp, filename):
    buf = io.BytesIO()
    ftp.retrbinary(f"RETR {filename}", buf.write)
    return buf.getvalue()


def parse_source(data):
    if len(data) < MIN_SRC_BYTES:
        die(f"Source file too small: {len(data)} < {MIN_SRC_BYTES}")
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = data.decode("latin-1")
        log("WARN: source decoded as latin-1")
    reader = csv.DictReader(io.StringIO(text))
    fieldnames = reader.fieldnames or []
    for col in SRC_REQUIRED_COLS:
        if col not in fieldnames:
            die(f"Source missing required column: {col!r}")
    rows = []
    for row in reader:
        sku = (row.get("Item#") or "").strip()
        if not sku:
            continue
        qty_raw = (row.get("Quantity OH") or "").strip()
        try:
            qty = int(float(qty_raw)) if qty_raw else 0
        except ValueError:
            continue
        rows.append((sku, qty))
    if len(rows) < MIN_SRC_ROWS:
        die(f"Source row count too low: {len(rows)} < {MIN_SRC_ROWS}")
    log(f"Parsed {len(rows)} usable rows")
    return rows


def transform(src_rows, known_skus):
    totals = defaultdict(int)
    for sku, qty in src_rows:
        if sku in known_skus:
            totals[sku] += qty
    log(f"Matched {len(totals)}/{len(known_skus)} SKUs ({len(totals)/len(known_skus):.1%})")
    return totals


def validate_output(totals, known_skus):
    if len(totals) < MIN_OUT_ROWS:
        die(f"Output row count too low: {len(totals)} < {MIN_OUT_ROWS}")
    match_pct = len(totals) / len(known_skus)
    if match_pct < MIN_MATCH_PCT:
        die(f"Match pct too low: {match_pct:.1%} < {MIN_MATCH_PCT:.0%}")
    in_stock = sum(1 for q in totals.values() if q > 0)
    pct = in_stock / len(totals)
    if pct < MIN_IN_STOCK_PCT:
        die(f"In-stock pct too low: {pct:.1%} < {MIN_IN_STOCK_PCT:.0%}")
    log(f"Checks PASSED: {len(totals)} rows, {in_stock} in stock ({pct:.1%})")


def build_output_csv(totals, known_skus):
    buf = io.StringIO()
    buf.write("\ufeff")
    writer = csv.writer(buf, lineterminator="\r\n")
    writer.writerow(["SKU", "Stock"])
    for sku in sorted(known_skus):
        stock = totals.get(sku)
        writer.writerow([sku, "" if stock is None else stock])
    return buf.getvalue().encode("utf-8")


def upload_sftp(filename, data):
    if DRY_RUN:
        log(f"[DRY_RUN] Would SFTP-upload {filename} ({len(data)} bytes) to {SFTP_HOST}:{SFTP_DIR}")
        return
    import paramiko
    transport = paramiko.Transport((SFTP_HOST, 22))
    try:
        transport.connect(username=SFTP_USER, password=SFTP_PASS)
        sftp = paramiko.SFTPClient.from_transport(transport)
        try:
            if SFTP_DIR and SFTP_DIR not in ("/", ""):
                sftp.chdir(SFTP_DIR)
            with sftp.open(filename, "wb") as f:
                f.write(data)
        finally:
            sftp.close()
    finally:
        transport.close()
    log(f"SFTP-uploaded {filename} to {SFTP_HOST}:{SFTP_DIR}")


def main():
    log(f"Starting SFTP-only sync (DRY_RUN={DRY_RUN})")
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
    upload_sftp(out_filename, out_data)
    log(f"Done. Pushed {len(totals)} SKUs as {out_filename} to sftpcloud.")


if __name__ == "__main__":
    main()
