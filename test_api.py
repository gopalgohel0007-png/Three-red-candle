"""End-to-end API tests through server.app (the Render entrypoint)."""

import unittest
from unittest.mock import patch

import app as scanner_app
import server
import stock_lists

FNO_STOCKS = [
    {"s": "RELIANCE", "n": "Reliance Industries"},
    {"s": "TCS", "n": "Tata Consultancy Services"},
    {"s": "CHEAP", "n": "Cheap Co"},
    {"s": "FLAT", "n": "Flat Co"},
]


def staircase(n_red, last_close):
    """n_red descending red candles ending at last_close (each body lower)."""
    candles = [{"date": "01 Aug", "open": 5000, "close": 5100, "red": False}]
    for i in range(n_red):
        top = last_close + (n_red - i) * 20
        candles.append({"date": f"{i + 2:02d} Aug", "open": top + 10, "close": top, "red": True})
    return candles


CANDLES = {
    "RELIANCE": {"price": 1500.0, "prevClose": 1520.0, "candles": staircase(4, 1500)},
    "TCS": {"price": 3000.0, "prevClose": 3010.0, "candles": staircase(2, 3000)},
    "CHEAP": {"price": 50.0, "prevClose": 55.0, "candles": staircase(5, 50)},     # below ₹1000 filter
    "FLAT": {"price": 2000.0, "prevClose": 1990.0, "candles": staircase(0, 2000)},
}


def fake_fetch(sym, days=15, suffix=".NS"):
    assert suffix == ".NS", "only NSE is scanned"
    if sym not in CANDLES:
        return None, "unknown"
    d = CANDLES[sym]
    return {"price": d["price"], "prevClose": d["prevClose"], "candles": list(d["candles"])}, None


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.client = server.app.test_client()
        # server.py wraps app.fetch_candles; patch the inner fetch and stub
        # the intraday call so no network is touched.
        self.patches = [
            patch.object(server, "_original_fetch_candles", side_effect=fake_fetch),
            patch.object(server, "_latest_intraday_candle", return_value=None),
            patch.object(stock_lists, "get_fno_stocks", return_value=(FNO_STOCKS, "live", "2026-11-27")),
            patch.object(stock_lists, "_fetch_index_symbols", return_value=["RELIANCE", "NOTFNO"]),
        ]
        for p in self.patches:
            p.start()
        stock_lists.clear_memory_cache()

    def tearDown(self):
        for p in self.patches:
            p.stop()
        stock_lists.clear_memory_cache()

    def test_health(self):
        r = self.client.get("/")
        self.assertEqual(r.status_code, 200)
        self.assertIn("F&O", r.get_json()["universe"])
        self.assertEqual(r.headers["Access-Control-Allow-Origin"], "*")

    def test_indices_are_dynamic_and_fno_only(self):
        r = self.client.get("/api/indices")
        self.assertEqual(r.status_code, 200)
        indices = {i["key"]: i for i in r.get_json()["indices"]}
        self.assertEqual(set(indices), {"fno", "nifty50", "banknifty", "nifty100"})
        self.assertEqual(indices["fno"]["count"], 4)
        self.assertEqual(indices["nifty50"]["count"], 1)  # NOTFNO filtered out
        self.assertEqual(indices["fno"]["asOf"], "2026-11-27")

    def test_scan_returns_only_fno_matches(self):
        r = self.client.get("/api/scan?index=fno&minRed=2")
        self.assertEqual(r.status_code, 200)
        body = r.get_json()
        self.assertEqual(body["totalScanned"], 4)
        symbols = [m["symbol"] for m in body["results"]]
        self.assertEqual(symbols, ["RELIANCE", "TCS"])  # sorted by streak; CHEAP removed by price filter
        self.assertTrue(all(m["fnoEligible"] for m in body["results"]))
        self.assertTrue(set(symbols) <= {s["s"] for s in FNO_STOCKS})
        self.assertEqual(body["results"][0]["redStreak"], 4)
        self.assertEqual(body["fnoListSource"], "live")

    def test_min_red_threshold(self):
        body = self.client.get("/api/scan?index=fno&minRed=3").get_json()
        self.assertEqual([m["symbol"] for m in body["results"]], ["RELIANCE"])

    def test_index_scan_is_subset_of_fno(self):
        body = self.client.get("/api/scan?index=nifty50&minRed=1").get_json()
        self.assertEqual(body["totalScanned"], 1)
        self.assertEqual(body["index"], "Nifty 50 (F&O)")
        self.assertEqual([m["symbol"] for m in body["results"]], ["RELIANCE"])

    def test_removed_universes_are_rejected(self):
        for key in ("bse", "allstocks", "sensex"):
            r = self.client.get(f"/api/scan?index={key}")
            self.assertEqual(r.status_code, 400, key)
            self.assertNotIn(key, r.get_json()["available"])

    def test_list_unavailable_returns_503(self):
        with patch.object(stock_lists, "get_fno_stocks",
                          side_effect=stock_lists.StockListUnavailable("NSE down")):
            self.assertEqual(self.client.get("/api/scan?index=fno").status_code, 503)
            self.assertEqual(self.client.get("/api/indices").status_code, 503)
            self.assertEqual(self.client.get("/api/fno-list").status_code, 503)

    def test_fno_list_endpoint(self):
        body = self.client.get("/api/fno-list").get_json()
        self.assertEqual(body["count"], 4)
        self.assertEqual(body["source"], "live")

    def test_server_wraps_app(self):
        self.assertIs(server.app, scanner_app.app)
        self.assertIs(scanner_app.fetch_candles, server.fetch_candles_with_today)
        self.assertIs(scanner_app.scan_stocks, server.scan_stocks_with_price_filter)


if __name__ == "__main__":
    unittest.main()
