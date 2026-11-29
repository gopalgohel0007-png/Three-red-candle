# NIFTY Put-OI Support Alert (Upstox → Telegram)

Sends a Telegram alert when NIFTY builds put-writer support at the opening strike.

**Strategy (9:15–12:00 IST only)**
1. At open, support strike S = NIFTY spot rounded down to the nearest 50 (e.g. 25312 → 25300).
2. Spot stays between S and S+50.
3. Put OI at S keeps rising (≥10% since open, rising 2 checks in a row).
4. Put OI at S ≥ 2.5× Call OI at S, and the difference is ≥ 50,000.
→ Telegram alert "Support building at S". Separate alert if spot falls below S−15.

Alerts only. The script never places orders.

## Setup
```
pip install -r requirements.txt
copy .env.example .env        # Windows  (Mac/Linux: cp .env.example .env)
# edit .env and put your real Telegram + Upstox values
python nifty_put_support_alert.py --test-telegram
```

## Daily
Run before 9:15: `python nifty_put_support_alert.py`
It opens the Upstox login once a day. After login the browser lands on
`http://127.0.0.1:5000/?code=...` ("unable to connect" is normal). Copy that full URL
and paste it into the terminal. The script stops itself at 12:00.

## Tuning
Edit the CONFIG block at the top of `nifty_put_support_alert.py`
(`MIN_PE_CE_RATIO`, `MIN_OI_DIFF`, `MIN_PUT_OI_RISE`, `STRATEGY_END`, ...).
