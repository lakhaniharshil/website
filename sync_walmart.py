#!/usr/bin/env python3
"""
Sync on-hand quantities from the Kira inventory feed -> Walmart Marketplace.

Pipeline:
  1. Download the SKU,Quantity feed (INVENTORY_FEED_URL)
  2. Pull every item listed on the Walmart seller account (GET /v3/items)
  3. For each Walmart SKU: quantity = feed quantity, or 0 if the SKU is not
     in the feed (the feed only lists in-stock SKUs)
  4. Gates: abort if the feed looks broken or too few Walmart SKUs match
  5. Submit one bulk inventory feed (POST /v3/feeds?feedType=inventory)

Only SKUs already listed on Walmart are touched. Nothing is created.
Writes happen only when LIVE=true; otherwise it reports what it would do.
"""

import base64
import csv
import io
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime, timezone

# ---- Config ----
FEED_URL      = os.environ["INVENTORY_FEED_URL"]
CLIENT_ID     = os.environ["WALMART_CLIENT_ID"]
CLIENT_SECRET = os.environ["WALMART_CLIENT_SECRET"]

API = os.environ.get("WALMART_API_BASE", "https://marketplace.walmartapis.com")
SVC_NAME = "Walmart Marketplace"

LIVE = os.environ.get("LIVE", "").lower() in ("1", "true", "yes")

# Gates
MIN_FEED_ROWS = int(os.environ.get("MIN_FEED_ROWS", "1500"))
MIN_MATCH_PCT = float(os.environ.get("MIN_MATCH_PCT", "0.5"))  # share of Walmart SKUs found in feed

# Optional: cap what Walmart sees, and hold back a buffer per SKU
MAX_QTY = int(os.environ.get("MAX_QTY", "0"))      # 0 = no cap
BUFFER  = int(os.environ.get("QTY_BUFFER", "0"))   # subtract from feed qty, floor 0
LOW_STOCK_ZERO = int(os.environ.get("LOW_STOCK_ZERO", "2"))  # feed qty at or below this -> 0 on Walmart

SKIP_LIFECYCLE = {"RETIRED", "ARCHIVED"}

OOS_FILE = os.environ.get("WALMART_OOS_FILE", "walmart_oos_skus.txt")


def load_permanent_oos():
    """SKUs forced to 0 on Walmart no matter what the feed says."""
    if not os.path.exists(OOS_FILE):
        return set()
    with open(OOS_FILE, encoding="utf-8") as f:
        return {ln.strip().upper() for ln in f if ln.strip() and not ln.startswith("#")}


def log(msg):
    print(f"[{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%SZ')}] {msg}", flush=True)


def die(msg, code=1):
    print(f"::error::ABORT: {msg}", file=sys.stderr, flush=True)
    sys.exit(code)


def http(method, url, headers=None, data=None, timeout=60, retries=3):
    for attempt in range(1, retries + 1):
        req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            body = e.read().decode("utf-8", "replace")[:500]
            if e.code in (429, 500, 502, 503, 504) and attempt < retries:
                log(f"WARN: HTTP {e.code} on {method} {url.split('?')[0]}, retry {attempt}")
                time.sleep(5 * attempt)
                continue
            die(f"HTTP {e.code} on {method} {url.split('?')[0]}: {body}")
        except urllib.error.URLError as e:
            if attempt < retries:
                time.sleep(5 * attempt)
                continue
            die(f"Network error on {method} {url.split('?')[0]}: {e.reason}")


# ---- Source feed ----
def load_feed():
    raw = http("GET", FEED_URL, headers={"User-Agent": "kira-walmart-sync"})
    text = raw.decode("utf-8-sig")
    reader = csv.DictReader(io.StringIO(text))
    if not reader.fieldnames or "SKU" not in reader.fieldnames or "Quantity" not in reader.fieldnames:
        die(f"Feed header unexpected: {reader.fieldnames}")
    stock = {}
    bad = 0
    for row in reader:
        sku = (row.get("SKU") or "").strip()
        if not sku:
            continue
        try:
            qty = int(float((row.get("Quantity") or "0").strip() or 0))
        except ValueError:
            bad += 1
            continue
        stock[sku] = stock.get(sku, 0) + max(qty, 0)
    if bad:
        log(f"WARN: {bad} feed rows had non-numeric quantity (skipped)")
    if len(stock) < MIN_FEED_ROWS:
        die(f"Feed row count too low: {len(stock)} < {MIN_FEED_ROWS}")
    log(f"Feed: {len(stock)} SKUs, {sum(stock.values())} units")
    return stock


# ---- Walmart ----
def wm_headers(token=None):
    h = {
        "WM_SVC.NAME": SVC_NAME,
        "WM_QOS.CORRELATION_ID": str(uuid.uuid4()),
        "Accept": "application/json",
    }
    if token:
        h["WM_SEC.ACCESS_TOKEN"] = token
    return h


def get_token():
    basic = base64.b64encode(f"{CLIENT_ID}:{CLIENT_SECRET}".encode()).decode()
    h = wm_headers()
    h["Authorization"] = f"Basic {basic}"
    h["Content-Type"] = "application/x-www-form-urlencoded"
    out = json.loads(http("POST", f"{API}/v3/token", headers=h, data=b"grant_type=client_credentials"))
    token = out.get("access_token")
    if not token:
        die("Walmart token response had no access_token")
    return token


def list_walmart_skus(token):
    """Every SKU on the seller account, except retired/archived."""
    skus, skipped = {}, 0
    cursor = "*"
    while cursor:
        q = urllib.parse.urlencode({"limit": 200, "nextCursor": cursor})
        page = json.loads(http("GET", f"{API}/v3/items?{q}", headers=wm_headers(token)))
        items = page.get("ItemResponse") or []
        for it in items:
            sku = (it.get("sku") or "").strip()
            if not sku:
                continue
            if (it.get("lifecycleStatus") or "").upper() in SKIP_LIFECYCLE:
                skipped += 1
                continue
            skus[sku] = it.get("publishedStatus") or ""
        nxt = page.get("nextCursor")
        cursor = nxt if (nxt and items and nxt != cursor) else None
    log(f"Walmart: {len(skus)} listed SKUs ({skipped} retired/archived skipped)")
    if not skus:
        die("Walmart returned no items")
    return skus


def f_version(sku):
    """The F-suffixed variant of a SKU: trailing letter swapped for F, or F appended."""
    if sku and sku[-1].isalpha():
        return sku[:-1] + "F" if sku[-1].upper() != "F" else None
    return sku + "F"


def plan(walmart_skus, stock):
    updates, missing = {}, []
    oos = load_permanent_oos()
    if oos:
        log(f"Permanent OOS list: {len(oos)} SKU(s)")
    for sku in sorted(walmart_skus):
        alt_f = f_version(sku)
        if sku.upper() in oos or (sku not in stock and alt_f and alt_f.upper() in oos):
            log(f"Permanent OOS: {sku} -> 0")
            updates[sku] = 0
            continue
        src = sku if sku in stock else None
        if src is None:
            alt = f_version(sku)
            if alt and alt in stock:
                src = alt
                log(f"F-version: {sku} -> {alt} (qty {stock[alt]})")
        if src is not None:
            qty = max(stock[src] - BUFFER, 0)
            if qty <= LOW_STOCK_ZERO:
                if qty:
                    log(f"Low stock: {sku} has {qty} -> 0")
                qty = 0
            if MAX_QTY:
                qty = min(qty, MAX_QTY)
        else:
            qty = 0
            missing.append(sku)
            log(f"No match: {sku} -> 0")
        updates[sku] = qty
    matched = len(updates) - len(missing)
    pct = matched / len(updates)
    log(f"Match: {matched}/{len(updates)} Walmart SKUs found in feed ({pct:.1%}); "
        f"{len(missing)} not in feed -> 0")
    if pct < MIN_MATCH_PCT:
        die(f"Only {pct:.1%} of Walmart SKUs are in the feed; floor is {MIN_MATCH_PCT:.0%}. "
            f"Refusing to push (SKU naming mismatch or broken feed?). "
            f"Sample unmatched: {missing[:10]}")
    return updates, missing


def submit(token, updates):
    payload = json.dumps({
        "InventoryHeader": {"version": "1.4"},
        "Inventory": [
            {"sku": sku, "quantity": {"unit": "EACH", "amount": qty}}
            for sku, qty in updates.items()
        ],
    }).encode()
    boundary = uuid.uuid4().hex
    body = (
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="file"; filename="inventory.json"\r\n'
        "Content-Type: application/json\r\n\r\n"
    ).encode() + payload + f"\r\n--{boundary}--\r\n".encode()
    h = wm_headers(token)
    h["Content-Type"] = f"multipart/form-data; boundary={boundary}"
    out = json.loads(http("POST", f"{API}/v3/feeds?feedType=inventory", headers=h, data=body, timeout=120))
    feed_id = out.get("feedId")
    if not feed_id:
        die(f"Walmart did not return a feedId: {out}")
    log(f"Submitted inventory feed {feed_id} ({len(updates)} SKUs)")
    return feed_id


def wait_for_feed(token, feed_id, max_wait=240):
    url = f"{API}/v3/feeds/{urllib.parse.quote(feed_id, safe='')}?includeDetails=false"
    deadline = time.time() + max_wait
    st = {}
    while time.time() < deadline:
        time.sleep(float(os.environ.get("FEED_POLL_SECS","20")))
        st = json.loads(http("GET", url, headers=wm_headers(token)))
        status = st.get("feedStatus")
        log(f"Feed status: {status} received={st.get('itemsReceived')} "
            f"ok={st.get('itemsSucceeded')} failed={st.get('itemsFailed')}")
        if status in ("PROCESSED", "ERROR"):
            break
    if st.get("feedStatus") == "ERROR":
        die(f"Walmart rejected feed {feed_id}")
    if st.get("itemsFailed"):
        print(f"::warning::{st['itemsFailed']} SKUs failed in feed {feed_id}", flush=True)
    return st


def write_summary(updates, missing, stock, feed_status):
    path = os.environ.get("GITHUB_STEP_SUMMARY")
    lines = [
        f"## Walmart inventory sync ({'LIVE' if LIVE else 'DRY RUN'})",
        f"- Feed SKUs: {len(stock)}",
        f"- Walmart SKUs: {len(updates)}",
        f"- Matched to feed: {len(updates) - len(missing)}",
        f"- In stock after sync: {sum(1 for q in updates.values() if q > 0)}",
        f"- Not in feed, set to 0: {len(missing)}",
    ]
    if feed_status:
        lines.append(f"- Walmart feed: {feed_status.get('feedStatus')} "
                     f"(ok {feed_status.get('itemsSucceeded')}, failed {feed_status.get('itemsFailed')})")
    if missing:
        lines += ["", "<details><summary>Walmart SKUs not in feed</summary>", "", "```"]
        lines += missing
        lines += ["```", "</details>"]
    text = "\n".join(lines) + "\n"
    if path:
        with open(path, "a", encoding="utf-8") as f:
            f.write(text)
    else:
        print(text)


def main():
    log(f"Starting Walmart inventory sync (LIVE={LIVE})")
    stock = load_feed()
    token = get_token()
    walmart_skus = list_walmart_skus(token)
    updates, missing = plan(walmart_skus, stock)

    feed_status = None
    if LIVE:
        feed_id = submit(token, updates)
        feed_status = wait_for_feed(token, feed_id)
    else:
        log(f"[DRY RUN] Would push {len(updates)} SKUs "
            f"({sum(1 for q in updates.values() if q > 0)} in stock, {len(missing)} zeroed)")

    write_summary(updates, missing, stock, feed_status)
    log("Done.")


if __name__ == "__main__":
    main()
