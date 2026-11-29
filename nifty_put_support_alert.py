"""
NIFTY Put-OI Support Alert -> Telegram
======================================

Strategy (S = support strike, e.g. 25300 -- picked automatically):
  1. At market open, S = NIFTY spot rounded DOWN to the nearest 50.
     (Open 25312 -> S = 25300, range = 25300-25350)
  2. Spot stays inside the range S .. S+RANGE_WIDTH.
  3. Put OI at S keeps INCREASING (writers defending S).
  4. Put OI at S is much bigger than Call OI at S
     (ratio >= MIN_PE_CE_RATIO and difference >= MIN_OI_DIFF).
  -> All true: send a Telegram alert "Support building at S".
  Extra: an alert if spot closes below S - BREAK_BUFFER (support broken).

Data source: Upstox API v2 (option chain, nearest NIFTY expiry).
Active window: 9:15 - 12:00 IST only.

Setup:
  pip install requests
  Put your real keys in a .env file next to this script (see .env.example).
  python nifty_put_support_alert.py --test-telegram   (check Telegram)
  python nifty_put_support_alert.py                   (run; logs in to Upstox once a day)
"""

import os
import sys
import time
import datetime as dt

import requests

# ------------------------- CONFIG (tune these) -------------------------
SYMBOL            = "NIFTY"
STRIKE_STEP       = 50        # NIFTY strike gap
RANGE_WIDTH       = 50        # S .. S+50 is the "range"
POLL_SECONDS      = 60        # check every 60 seconds
MIN_PE_CE_RATIO   = 2.5       # Put OI must be >= 2.5x Call OI at S
MIN_OI_DIFF       = 50_000    # Put OI - Call OI at S (contracts)
MIN_PUT_OI_RISE   = 0.10      # Put OI at S up >= 10% vs opening snapshot
RISING_POLLS      = 2         # Put OI must have risen in last N polls in a row
ALERT_COOLDOWN_MIN = 15       # don't repeat the same alert within 15 min
BREAK_BUFFER      = 15        # spot < S-15 => "support broken" alert
DYNAMIC_ANCHOR    = False     # True = re-pick S whenever spot moves to a new 50-band
MARKET_OPEN       = dt.time(9, 15)
STRATEGY_END      = dt.time(12, 0)   # strategy active only 9:15 - 12:00
# -----------------------------------------------------------------------

# ------------------------------ KEYS -----------------------------------
# Real keys go in a ".env" file next to this script (never commit it):
#   TG_BOT_TOKEN=...
#   TG_CHAT_ID=...
#   UPSTOX_API_KEY=...
#   UPSTOX_API_SECRET=...
def _load_env():
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env")
    if os.path.exists(path):
        for line in open(path, encoding="utf-8"):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))
_load_env()

# DUMMY values -- real ones come from .env
TG_BOT_TOKEN        = os.getenv("TG_BOT_TOKEN", "123456789:DUMMY_TELEGRAM_BOT_TOKEN")
TG_CHAT_ID          = os.getenv("TG_CHAT_ID", "000000000")
UPSTOX_API_KEY      = os.getenv("UPSTOX_API_KEY", "DUMMY-UPSTOX-API-KEY-0000")
UPSTOX_API_SECRET   = os.getenv("UPSTOX_API_SECRET", "DUMMY_UPSTOX_SECRET")
UPSTOX_REDIRECT_URI = os.getenv("UPSTOX_REDIRECT_URI", "http://127.0.0.1:5000/")
UPSTOX_ACCESS_TOKEN = os.getenv("UPSTOX_ACCESS_TOKEN", "")  # optional: paste today's token
# -----------------------------------------------------------------------
IST = dt.timezone(dt.timedelta(hours=5, minutes=30))



# ----------------------------- Telegram --------------------------------
def send_telegram(text: str) -> None:
    if not TG_BOT_TOKEN or not TG_CHAT_ID or "DUMMY" in TG_BOT_TOKEN:
        print("[WARN] TG_BOT_TOKEN / TG_CHAT_ID not set. Message was:\n" + text)
        return
    try:
        r = requests.post(
            f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage",
            data={"chat_id": TG_CHAT_ID, "text": text, "parse_mode": "HTML"},
            timeout=10,
        )
        if r.status_code != 200:
            print("[TG ERROR]", r.status_code, r.text[:200])
    except requests.RequestException as e:
        print("[TG ERROR]", e)


# ---------------------------- Upstox data ------------------------------
TOKEN_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".upstox_token")
UPSTOX = "https://api.upstox.com/v2"
NIFTY_KEY = "NSE_INDEX|Nifty 50"


def upstox_login() -> str:
    """Daily Upstox login (tokens expire every morning ~3:30 AM).
    Opens the login URL, you log in, then paste the 'code' from the redirect URL."""
    url = (f"https://api.upstox.com/v2/login/authorization/dialog?response_type=code"
           f"&client_id={UPSTOX_API_KEY}&redirect_uri={requests.utils.quote(UPSTOX_REDIRECT_URI, safe='')}")
    print("\n1) Open this link and log in to Upstox:\n   " + url)
    try:
        import webbrowser
        webbrowser.open(url)
    except Exception:
        pass
    print("2) After login the browser goes to your redirect URL, e.g.")
    print("   " + UPSTOX_REDIRECT_URI + "?code=AbC123")
    code = input("3) Paste the code (or the whole URL) here: ").strip()
    if "code=" in code:
        code = code.split("code=")[1].split("&")[0]
    r = requests.post(f"{UPSTOX}/login/authorization/token", data={
        "code": code, "client_id": UPSTOX_API_KEY, "client_secret": UPSTOX_API_SECRET,
        "redirect_uri": UPSTOX_REDIRECT_URI, "grant_type": "authorization_code",
    }, headers={"Accept": "application/json"}, timeout=15)
    r.raise_for_status()
    token = r.json()["access_token"]
    with open(TOKEN_FILE, "w") as f:
        f.write(f"{dt.datetime.now(IST):%Y-%m-%d}\n{token}")
    print("Upstox login OK.\n")
    return token


def get_token() -> str:
    if UPSTOX_ACCESS_TOKEN:
        return UPSTOX_ACCESS_TOKEN
    try:
        day, token = open(TOKEN_FILE).read().split("\n", 1)
        if day == f"{dt.datetime.now(IST):%Y-%m-%d}":
            return token.strip()
    except (OSError, ValueError):
        pass
    return upstox_login()


class Upstox:
    def __init__(self):
        self.s = requests.Session()
        self.s.headers.update({"Accept": "application/json",
                               "Authorization": f"Bearer {get_token()}"})
        self.expiry = None

    def _get(self, path, params):
        r = self.s.get(f"{UPSTOX}{path}", params=params, timeout=10)
        if r.status_code == 401:
            raise SystemExit("Upstox token invalid/expired. Delete .upstox_token and rerun.")
        r.raise_for_status()
        return r.json().get("data") or []

    def nearest_expiry(self):
        today = f"{dt.datetime.now(IST):%Y-%m-%d}"
        rows = self._get("/option/contract", {"instrument_key": NIFTY_KEY})
        exps = sorted({c["expiry"] for c in rows if c.get("expiry", "") >= today})
        return exps[0] if exps else None

    def chain(self):
        """Returns (spot, expiry, {strike: (ce_oi, pe_oi, ce_chg, pe_chg)})."""
        try:
            if not self.expiry:
                self.expiry = self.nearest_expiry()
            rows = self._get("/option/chain", {"instrument_key": NIFTY_KEY,
                                               "expiry_date": self.expiry})
        except requests.RequestException as e:
            print("[UPSTOX ERROR]", e)
            return None
        if not rows:
            return None
        table, spot = {}, rows[0].get("underlying_spot_price")
        for r in rows:
            ce = (r.get("call_options") or {}).get("market_data") or {}
            pe = (r.get("put_options") or {}).get("market_data") or {}
            ce_oi, pe_oi = ce.get("oi", 0) or 0, pe.get("oi", 0) or 0
            table[int(r["strike_price"])] = (
                int(ce_oi), int(pe_oi),
                int(ce_oi - (ce.get("prev_oi", 0) or 0)),
                int(pe_oi - (pe.get("prev_oi", 0) or 0)),
            )
        return spot, self.expiry, table


# ----------------------------- Strategy --------------------------------
def floor_strike(x: float) -> int:
    return int(x // STRIKE_STEP * STRIKE_STEP)


class SupportWatcher:
    def __init__(self):
        self.S = None
        self.base_put_oi = None
        self.put_hist = []
        self.last_alert = {}

    def _cooldown_ok(self, key, now):
        t = self.last_alert.get(key)
        return t is None or (now - t).total_seconds() >= ALERT_COOLDOWN_MIN * 60

    def _anchor(self, spot, table):
        self.S = floor_strike(spot)
        self.base_put_oi = table.get(self.S, (0, 0, 0, 0))[1]
        self.put_hist = []
        print(f"[ANCHOR] S={self.S}  range {self.S}-{self.S + RANGE_WIDTH}  "
              f"opening PE OI={self.base_put_oi:,}")

    def on_tick(self, spot, expiry, table, now):
        if self.S is None:
            self._anchor(spot, table)
        elif DYNAMIC_ANCHOR and not (self.S <= spot <= self.S + RANGE_WIDTH) \
                and spot >= self.S - BREAK_BUFFER:
            self._anchor(spot, table)   # moved into a new 50-band (not a break)

        S = self.S
        ce_oi, pe_oi, ce_chg, pe_chg = table.get(S, (0, 0, 0, 0))
        self.put_hist.append(pe_oi)
        self.put_hist = self.put_hist[-(RISING_POLLS + 1):]

        in_range = S <= spot <= S + RANGE_WIDTH
        rising = (len(self.put_hist) == RISING_POLLS + 1 and
                  all(b > a for a, b in zip(self.put_hist, self.put_hist[1:])))
        rise_pct = (pe_oi - self.base_put_oi) / self.base_put_oi if self.base_put_oi else 0
        ratio = pe_oi / ce_oi if ce_oi else float("inf")
        diff = pe_oi - ce_oi

        print(f"{now:%H:%M:%S} spot={spot:.2f} S={S} in_range={in_range} "
              f"PE={pe_oi:,} CE={ce_oi:,} ratio={ratio:.2f} diff={diff:,} "
              f"rise={rise_pct:+.1%} rising={rising}")

        # ---- Support building alert ----
        if (in_range and rising and rise_pct >= MIN_PUT_OI_RISE
                and ratio >= MIN_PE_CE_RATIO and diff >= MIN_OI_DIFF
                and self._cooldown_ok("support", now)):
            # nearby context: OI one strike below and above
            lo = table.get(S - STRIKE_STEP, (0, 0, 0, 0))
            hi = table.get(S + STRIKE_STEP, (0, 0, 0, 0))
            send_telegram(
                f"🟢 <b>NIFTY SUPPORT BUILDING @ {S}</b>\n"
                f"Spot: {spot:.2f}  (range {S}-{S + RANGE_WIDTH})\n"
                f"Expiry: {expiry}\n\n"
                f"{S} PE OI: {pe_oi:,}  (Δday {pe_chg:+,})\n"
                f"{S} CE OI: {ce_oi:,}  (Δday {ce_chg:+,})\n"
                f"PE/CE ratio: {ratio:.2f}x | Diff: {diff:,}\n"
                f"PE OI since open: {rise_pct:+.1%}\n\n"
                f"{S - STRIKE_STEP}: PE {lo[1]:,} / CE {lo[0]:,}\n"
                f"{S + STRIKE_STEP}: PE {hi[1]:,} / CE {hi[0]:,}\n"
                f"⏰ {now:%d-%b %H:%M} IST"
            )
            self.last_alert["support"] = now

        # ---- Support broken alert ----
        if spot < S - BREAK_BUFFER and self._cooldown_ok("break", now):
            send_telegram(
                f"🔴 <b>NIFTY {S} SUPPORT BROKEN</b>\n"
                f"Spot: {spot:.2f}  (below {S - BREAK_BUFFER})\n"
                f"{S} PE OI: {pe_oi:,} | CE OI: {ce_oi:,}\n"
                f"Check: are put writers unwinding / call writers adding?\n"
                f"⏰ {now:%H:%M} IST"
            )
            self.last_alert["break"] = now


# ------------------------------- Main ----------------------------------
def main():
    if "--test-telegram" in sys.argv:
        send_telegram("✅ NIFTY alert bot connected.")
        return

    feed, watcher = Upstox(), SupportWatcher()
    send_telegram("🤖 NIFTY put-support watcher started.")
    while True:
        now = dt.datetime.now(IST)
        if now.weekday() >= 5 or now.time() >= STRATEGY_END:
            print("Strategy window (9:15-12:00) over. Exiting.")
            send_telegram("⏹ NIFTY watcher stopped (12:00 window end).")
            break
        if now.time() < MARKET_OPEN:
            time.sleep(30)
            continue

        res = feed.chain()
        if res and res[0]:
            watcher.on_tick(res[0], res[1], res[2], now)
        else:
            print(f"{now:%H:%M:%S} [WARN] no data from Upstox, retrying")
        time.sleep(POLL_SECONDS)


if __name__ == "__main__":
    main()
