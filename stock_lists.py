"""Live stock universes for RedScan — options-enabled (F&O) NSE stocks only.

Nothing here is a hard-coded symbol list. Every list is downloaded from the
exchange at runtime:

* F&O universe   -> NSE daily contract master
                    nsearchives.nseindia.com/content/fo/NSE_FO_contract_DDMMYYYY.csv.gz
                    (replaces fo_mktlots.csv, which NSE discontinued on
                    15 Apr 2024 — circular NSE/FAOP/61157). A stock is
                    options-enabled when it has OPTSTK contracts.
* Company names  -> NSE EQUITY_L.csv (optional; symbol is used if missing)
* Index members  -> niftyindices.com constituent CSVs, intersected with the
                    F&O universe so every index view is options-enabled too.

Caching: each list is cached in memory for CACHE_TTL seconds and also written
to disk. If NSE is unreachable we serve the last good copy (memory first,
then disk). If there has never been a successful fetch we raise
StockListUnavailable — we never invent a list.
"""

import csv
import gzip
import io
import json
import os
import sys
import tempfile
import threading
import time
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import certifi
import requests

IST = ZoneInfo("Asia/Kolkata")
CACHE_TTL = 6 * 60 * 60  # 6 hours
CONTRACT_LOOKBACK_DAYS = 10  # weekends + holidays: walk back to last trading day
MIN_FNO_STOCKS = 100  # sanity check: NSE has ~200+ option stocks

FO_CONTRACT_URL = "https://nsearchives.nseindia.com/content/fo/NSE_FO_contract_{ddmmyyyy}.csv.gz"
EQUITY_LIST_URL = "https://nsearchives.nseindia.com/content/equities/EQUITY_L.csv"
NIFTY_INDEX_URL = "https://www.niftyindices.com/IndexConstituent/{file}.csv"

# Scan universes offered to the UI. These are *sources*, not stock lists:
# "fno" is the whole options-enabled universe; the others are live index
# constituent files filtered down to options-enabled stocks.
UNIVERSES = {
    "fno": {"label": "All F&O Stocks", "index_file": None},
    "nifty50": {"label": "Nifty 50 (F&O)", "index_file": "ind_nifty50list"},
    "banknifty": {"label": "Nifty Bank (F&O)", "index_file": "ind_niftybanklist"},
    "nifty100": {"label": "Nifty 100 (F&O)", "index_file": "ind_nifty100list"},
}

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Accept": "*/*",
    "Accept-Language": "en-US,en;q=0.9",
}

_session = requests.Session()
_session.verify = certifi.where()
_lock = threading.Lock()
_memory = {}  # cache key -> {"data": ..., "fetched_at": float}
_failures = {}  # cache key -> (failed_at, reason)
FAILURE_BACKOFF = 60  # seconds before retrying a source that just failed


class StockListUnavailable(RuntimeError):
    """Raised when a live list can't be fetched and no cached copy exists."""


def log(msg):
    print(f"[RedScan] {msg}", file=sys.stderr, flush=True)


def _http_get(url, timeout=20):
    """Single network entry point (patched in tests)."""
    resp = _session.get(url, headers=HEADERS, timeout=timeout)
    resp.raise_for_status()
    return resp.content


def cache_dir():
    path = os.getenv("REDSCAN_CACHE_DIR") or os.path.join(tempfile.gettempdir(), "redscan_cache")
    os.makedirs(path, exist_ok=True)
    return path


def _disk_path(key):
    return os.path.join(cache_dir(), f"{key}.json")


def _write_disk(key, data):
    try:
        tmp = _disk_path(key) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"fetched_at": time.time(), "data": data}, fh)
        os.replace(tmp, _disk_path(key))
    except OSError as e:
        log(f"could not write disk cache for {key}: {e}")


def _read_disk(key):
    try:
        with open(_disk_path(key), encoding="utf-8") as fh:
            return json.load(fh)["data"]
    except (OSError, ValueError, KeyError):
        return None


def clear_memory_cache():
    with _lock:
        _memory.clear()
        _failures.clear()


def _cached(key, fetch):
    """Return (data, source). source: live | cache | stale-cache | disk-cache."""
    now = time.time()
    with _lock:
        entry = _memory.get(key)
    if entry and now - entry["fetched_at"] < CACHE_TTL:
        return entry["data"], "cache"

    with _lock:
        last_fail = _failures.get(key)
    recently_failed = last_fail and now - last_fail[0] < FAILURE_BACKOFF

    try:
        if recently_failed:
            # Don't make every request wait on a source that just timed out.
            raise RuntimeError(f"recent failure, retrying after backoff ({last_fail[1]})")
        data = fetch()
    except Exception as e:  # network, parse, sanity-check failures
        if not recently_failed:
            with _lock:
                _failures[key] = (now, str(e))
        log(f"live fetch for '{key}' failed: {e}")
        if entry:
            return entry["data"], "stale-cache"
        disk = _read_disk(key)
        if disk:
            with _lock:
                _memory[key] = {"data": disk, "fetched_at": now - CACHE_TTL}  # stays stale
            return disk, "disk-cache"
        raise StockListUnavailable(f"Could not load '{key}' from NSE and no cached copy exists: {e}")

    with _lock:
        _memory[key] = {"data": data, "fetched_at": now}
        _failures.pop(key, None)
    _write_disk(key, data)
    return data, "live"


def _decode(content):
    if content[:2] == b"\x1f\x8b":
        content = gzip.decompress(content)
    text = content.decode("utf-8", errors="ignore")
    head = text.lstrip()[:200].lower()
    if head.startswith("<!doctype") or head.startswith("<html"):
        raise ValueError("received an HTML page instead of CSV (blocked or moved)")
    return text


def parse_fo_contract(text):
    """Return sorted underlying symbols that have stock options (OPTSTK)."""
    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if not header or "FinInstrmNm" not in header or "TckrSymb" not in header:
        raise ValueError("unexpected F&O contract file header")
    kind_i = header.index("FinInstrmNm")
    sym_i = header.index("TckrSymb")
    symbols = set()
    for row in reader:
        if len(row) <= max(kind_i, sym_i):
            continue
        if row[kind_i].strip() != "OPTSTK":
            continue
        sym = row[sym_i].strip().upper()
        if sym and "NSETEST" not in sym:
            symbols.add(sym)
    return sorted(symbols)


def _today():
    """Current date in IST (patched in tests)."""
    return datetime.now(IST).date()


def _fetch_fno_symbols(today=None):
    today = today or _today()
    errors = []
    for back in range(CONTRACT_LOOKBACK_DAYS):
        day = today - timedelta(days=back)
        url = FO_CONTRACT_URL.format(ddmmyyyy=day.strftime("%d%m%Y"))
        try:
            symbols = parse_fo_contract(_decode(_http_get(url, timeout=30)))
        except Exception as e:
            errors.append(f"{day:%d-%b}: {e}")
            continue
        if len(symbols) < MIN_FNO_STOCKS:
            errors.append(f"{day:%d-%b}: only {len(symbols)} option stocks")
            continue
        log(f"F&O universe: {len(symbols)} option stocks from contract file of {day:%d %b %Y}")
        return {"symbols": symbols, "asOf": day.isoformat()}
    raise ValueError("no usable F&O contract file in last "
                     f"{CONTRACT_LOOKBACK_DAYS} days ({'; '.join(errors[-3:])})")


def _fetch_equity_names():
    reader = csv.reader(io.StringIO(_decode(_http_get(EQUITY_LIST_URL))))
    header = [h.strip().upper() for h in next(reader, [])]
    if "SYMBOL" not in header or "NAME OF COMPANY" not in header:
        raise ValueError("unexpected EQUITY_L.csv header")
    s_i, n_i = header.index("SYMBOL"), header.index("NAME OF COMPANY")
    names = {}
    for row in reader:
        if len(row) > max(s_i, n_i) and row[s_i].strip():
            names[row[s_i].strip().upper()] = row[n_i].strip()
    if len(names) < 500:
        raise ValueError(f"EQUITY_L.csv had only {len(names)} rows")
    return names


def _fetch_index_symbols(index_file):
    reader = csv.reader(io.StringIO(_decode(_http_get(NIFTY_INDEX_URL.format(file=index_file)))))
    header = [h.strip().lower() for h in next(reader, [])]
    if "symbol" not in header:
        raise ValueError(f"unexpected header in {index_file}.csv")
    s_i = header.index("symbol")
    symbols = sorted({row[s_i].strip().upper() for row in reader if len(row) > s_i and row[s_i].strip()})
    if not symbols:
        raise ValueError(f"{index_file}.csv had no symbols")
    return symbols


def get_fno_stocks():
    """All options-enabled NSE stocks as ([{"s","n"}], source, as_of)."""
    fno, source = _cached("fno_symbols", _fetch_fno_symbols)
    try:
        names, _ = _cached("equity_names", _fetch_equity_names)
    except StockListUnavailable:
        names = {}  # names are cosmetic; fall back to the symbol
    stocks = [{"s": s, "n": names.get(s, s)} for s in fno["symbols"]]
    return stocks, source, fno.get("asOf")


def get_universe(key):
    """Stocks for a universe key, always restricted to the F&O universe.

    Returns (label, stocks, source, as_of). Raises KeyError for unknown keys
    and StockListUnavailable when the list can't be loaded.
    """
    spec = UNIVERSES[key]
    stocks, source, as_of = get_fno_stocks()
    if spec["index_file"]:
        members, idx_source = _cached(f"index_{key}", lambda: _fetch_index_symbols(spec["index_file"]))
        members = set(members)
        stocks = [st for st in stocks if st["s"] in members]
        if idx_source != "live" and source == "live":
            source = idx_source
    return spec["label"], stocks, source, as_of


def list_universes():
    """Universe metadata for the UI dropdown. Skips index views that fail."""
    stocks, source, as_of = get_fno_stocks()  # raises if F&O list unavailable
    out = [{"key": "fno", "label": UNIVERSES["fno"]["label"], "count": len(stocks),
            "source": source, "asOf": as_of}]
    for key in UNIVERSES:
        if key == "fno":
            continue
        try:
            label, members, src, _ = get_universe(key)
        except StockListUnavailable as e:
            log(f"index '{key}' unavailable: {e}")
            continue
        out.append({"key": key, "label": label, "count": len(members), "source": src, "asOf": as_of})
    return out
