"""
RedScan Backend — NSE F&O (options-enabled) Red Candle Staircase Screener
-------------------------------------------------------------------------
Fetches daily OHLC data from Yahoo Finance (server-to-server, no CORS issues)
and returns options-enabled NSE stocks whose latest N+ daily candles form a
DESCENDING STAIRCASE of red candles (each red body lower than the previous).

Pattern definition:
- Each candle is RED (close < open)
- Each subsequent candle's open AND close are both lower than the previous
  candle's open AND close.

Stock universe: ONLY options-enabled (F&O) NSE stocks. Lists are fetched live
from NSE at runtime — see stock_lists.py. There are no hard-coded symbol lists.

Endpoints:
  GET /                 -> health check
  GET /api/indices      -> available universes (live counts)
  GET /api/fno-list     -> the live F&O stock list (debug)
  GET /api/scan         -> run the scan
      query params:
        index  = fno | nifty50 | banknifty | nifty100   (default fno)
        minRed = minimum candles in the staircase pattern (default 3)
"""

from flask import Flask, jsonify, request
import requests
import certifi
import sys
from datetime import datetime, timezone
import time
from concurrent.futures import ThreadPoolExecutor, as_completed

import stock_lists
from stock_lists import StockListUnavailable

app = Flask(__name__)

# Force requests to use certifi's CA bundle explicitly (avoids SSL CA-path
# issues on minimal container images).
SESSION = requests.Session()
SESSION.verify = certifi.where()


@app.after_request
def add_cors_headers(response):
    """Allow requests from any frontend (GitHub Pages, etc.) without needing flask-cors."""
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Methods"] = "GET, OPTIONS"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type"
    return response


def log(msg):
    """Print to stderr so it shows up in Render/hosting logs immediately."""
    print(f"[RedScan] {msg}", file=sys.stderr, flush=True)


YAHOO_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                  "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
}

# Concurrent Yahoo fetches. Modest so free-tier hosts don't get OOM-killed.
ALLSTOCKS_MAX_WORKERS = 8

def yahoo_symbol(sym: str, suffix: str = ".NS") -> str:
    """Convert internal symbol to a Yahoo Finance ticker for the given exchange suffix."""
    return sym.replace("&", "%26") + suffix


def fetch_candles(sym: str, days: int = 15, suffix: str = ".NS"):
    """Fetch daily OHLC candles for a symbol from Yahoo Finance.

    suffix=".NS" for NSE-listed symbols (the only exchange RedScan scans).
    """
    ticker = yahoo_symbol(sym, suffix)
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{ticker}"
    params = {"interval": "1d", "range": f"{days}d"}
    try:
        resp = SESSION.get(url, params=params, headers=YAHOO_HEADERS, timeout=8)
        resp.raise_for_status()
        data = resp.json()
        result = data.get("chart", {}).get("result")
        if not result:
            err = data.get("chart", {}).get("error", {})
            return None, err.get("description", "No data returned")

        r = result[0]
        meta = r.get("meta", {})
        quote = r["indicators"]["quote"][0]
        timestamps = r.get("timestamp", [])

        candles = []
        for i, ts in enumerate(timestamps):
            o = quote["open"][i]
            c = quote["close"][i]
            h = quote["high"][i] if i < len(quote.get("high", [])) else None
            l = quote["low"][i] if i < len(quote.get("low", [])) else None
            if o is None or c is None:
                continue
            candles.append({
                "date": datetime.fromtimestamp(ts, timezone.utc).strftime("%d %b"),
                "open": round(o, 2),
                "close": round(c, 2),
                "high": round(h, 2) if h is not None else None,
                "low": round(l, 2) if l is not None else None,
                "red": c < o,
            })

        return {
            "price": meta.get("regularMarketPrice"),
            "prevClose": meta.get("previousClose") or meta.get("chartPreviousClose"),
            "candles": candles,
        }, None

    except requests.exceptions.RequestException as e:
        return None, str(e)
    except (KeyError, IndexError, ValueError) as e:
        return None, f"Parse error: {e}"


def trailing_red_streak(candles):
    """Count consecutive red candles ending at the most recent candle.
    (Kept for reference / backward compatibility — no longer used to decide matches.)
    """
    count = 0
    for c in reversed(candles):
        if c["red"]:
            count += 1
        else:
            break
    return count


def trailing_staircase_down(candles):
    """
    Count how many of the most recent candles form a DESCENDING STAIRCASE
    of red candles, like the reference pattern:
        ▮
         ▮
          ▮

    Rules, checked walking backwards from the most recent candle:
      1. The candle must be RED (close < open).
      2. Compared to the candle right after it (i.e. the next, more
         recent step in the staircase), BOTH its open and its close
         must be lower (a fully lower body — not just a lower close).

    Returns the length of the staircase ending at the latest candle
    (0 if the latest candle isn't even red).
    """
    if not candles:
        return 0

    count = 0
    prev = None  # the candle one step closer to "now" (i.e. came after this one)
    for c in reversed(candles):
        if not c["red"]:
            break
        if prev is not None:
            if not (prev["open"] < c["open"] and prev["close"] < c["close"]):
                break
        count += 1
        prev = c
    return count


def scan_stocks(stocks, min_red, fno_symbols=None, concurrent=False,
                max_workers=ALLSTOCKS_MAX_WORKERS, suffix=".NS"):
    """
    Run the staircase-down scan over a list of {"s","n"} stocks.

    fno_symbols: optional set of symbols that are F&O-eligible, used to
    tag each match with an accurate fnoEligible flag instead of assuming
    everything scanned is options-tradeable.
    concurrent: if True, fetch candles for all stocks in a thread pool
    instead of one at a time (used for the large "All Stocks"/"BSE" universes).
    suffix: Yahoo Finance exchange suffix (".NS" for NSE, ".BO" for BSE).

    Returns (matched, failed, scanned_count).
    """
    matched = []
    failed = []
    scanned = 0

    def handle_result(stock, data, err):
        nonlocal scanned
        scanned += 1
        if err:
            failed.append({"symbol": stock["s"], "reason": err})
            return

        streak = trailing_staircase_down(data["candles"])
        if streak >= min_red:
            price = data["price"]
            prev = data["prevClose"]
            change_pct = ((price - prev) / prev * 100) if (price and prev) else None
            is_fno = (stock["s"] in fno_symbols) if fno_symbols is not None else True
            matched.append({
                "symbol": stock["s"],
                "name": stock["n"],
                "price": price,
                "changePct": round(change_pct, 2) if change_pct is not None else None,
                "redStreak": streak,
                "candles": data["candles"][-5:],
                "fnoEligible": is_fno,
            })

    if concurrent:
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            future_to_stock = {pool.submit(fetch_candles, stock["s"], 15, suffix): stock for stock in stocks}
            for future in as_completed(future_to_stock):
                stock = future_to_stock[future]
                try:
                    data, err = future.result()
                except Exception as e:
                    data, err = None, str(e)
                handle_result(stock, data, err)
    else:
        for stock in stocks:
            data, err = fetch_candles(stock["s"], suffix=suffix)
            handle_result(stock, data, err)
            time.sleep(0.05)  # be polite to Yahoo

    return matched, failed, scanned

def _unavailable(e):
    return jsonify({"error": "Stock list unavailable", "detail": str(e)}), 503


@app.route("/")
def health():
    return jsonify({
        "status": "ok",
        "service": "RedScan Backend",
        "universe": "NSE options-enabled (F&O) stocks only, fetched live from NSE",
        "pattern": "Descending staircase of red candles (each red body lower than the previous)",
        "endpoints": [
            "/api/indices",
            "/api/fno-list",
            "/api/scan?index=fno&minRed=3",
        ],
    })


@app.route("/api/indices")
def list_indices():
    try:
        return jsonify({"indices": stock_lists.list_universes()})
    except StockListUnavailable as e:
        return _unavailable(e)


@app.route("/api/fno-list")
def fno_list():
    """Debug endpoint: the live F&O stock list and where it came from."""
    try:
        stocks, source, as_of = stock_lists.get_fno_stocks()
    except StockListUnavailable as e:
        return _unavailable(e)
    return jsonify({"source": source, "asOf": as_of, "count": len(stocks), "stocks": stocks})


@app.route("/api/scan")
def scan():
    index_key = request.args.get("index", "fno")
    try:
        min_red = int(request.args.get("minRed", 3))
    except ValueError:
        min_red = 3

    if index_key not in stock_lists.UNIVERSES:
        return jsonify({
            "error": f"Unknown index '{index_key}'",
            "available": list(stock_lists.UNIVERSES.keys()),
        }), 400

    try:
        index_label, stocks, source, as_of = stock_lists.get_universe(index_key)
    except StockListUnavailable as e:
        return _unavailable(e)

    fno_symbols = {s["s"] for s in stocks}
    matched, failed, scanned = scan_stocks(
        stocks, min_red, fno_symbols=fno_symbols, concurrent=True, suffix=".NS"
    )
    # Defensive: the scan universe is F&O-only, so every match must be too.
    matched = [m for m in matched if m["symbol"] in fno_symbols]
    for m in matched:
        m["indexMember"] = index_label
        m["fnoEligible"] = True

    matched.sort(key=lambda x: (-x["redStreak"], x["changePct"] or 0))

    return jsonify({
        "index": index_label,
        "minRedCandles": min_red,
        "pattern": "staircase_down",
        "scanTime": datetime.now(timezone.utc).strftime("%d %b %Y, %H:%M UTC"),
        "totalScanned": scanned,
        "totalFailed": len(failed),
        "totalMatched": len(matched),
        "results": matched,
        "failed": failed,
        "fnoListSource": source,  # live | cache | stale-cache | disk-cache
        "fnoListAsOf": as_of,
    })


if __name__ == "__main__":
    app.run(debug=True, port=5000)
