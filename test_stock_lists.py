"""Tests for stock_lists: live F&O universe, index filtering, caching."""

import gzip
import os
import shutil
import tempfile
import unittest
from datetime import date
from unittest.mock import patch

import stock_lists

FNO = [f"STK{i:03d}" for i in range(150)] + ["RELIANCE", "M&M", "HDFCBANK"]


def contract_csv(option_stocks=FNO):
    """Minimal NSE_FO_contract file: header + OPTSTK/FUTSTK/OPTIDX rows."""
    lines = ["FinInstrmId,UndrlygFinInstrmId,FinInstrmNm,TckrSymb,XpryDt,StrkPric,OptnTp"]
    for i, s in enumerate(option_stocks):
        lines.append(f"{i},1,OPTSTK,{s},1,100,CE")
        lines.append(f"{i},1,OPTSTK,{s},1,100,PE")
        lines.append(f"{i},1,FUTSTK,{s},1,0,XX")
    lines.append("9001,2,OPTIDX,NIFTY,1,100,CE")
    lines.append("9002,2,OPTIDX,BANKNIFTY,1,100,PE")
    lines.append("9003,3,FUTSTK,011NSETEST,1,0,XX")   # NSE test symbol, futures only
    lines.append("9004,4,FUTSTK,FUTONLY,1,0,XX")      # futures but no options
    return gzip.compress("\n".join(lines).encode())


EQUITY_L = ("SYMBOL,NAME OF COMPANY, SERIES\n"
            + "".join(f"{s},{s} Limited,EQ\n" for s in FNO)
            + "".join(f"NOTFNO{i},Other {i},EQ\n" for i in range(600))
            + "RELIANCE,Reliance Industries Limited,EQ\n").encode()

NIFTY50 = b"Company Name,Industry,Symbol,Series,ISIN Code\nReliance,Energy,RELIANCE,EQ,X\nHDFC,Fin,HDFCBANK,EQ,X\nNot FnO,Misc,NOTFNO1,EQ,X\n"


class FakeNSE:
    """Serves URLs from a dict; anything else raises like a 404."""

    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def __call__(self, url, timeout=20):
        self.calls.append(url)
        for key, body in self.routes.items():
            if key in url:
                if isinstance(body, Exception):
                    raise body
                return body
        raise stock_lists.requests.HTTPError(f"404 for {url}")


class StockListTestCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        os.environ["REDSCAN_CACHE_DIR"] = self.tmp
        stock_lists.clear_memory_cache()

    def tearDown(self):
        stock_lists.clear_memory_cache()
        os.environ.pop("REDSCAN_CACHE_DIR", None)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def default_routes(self, contract_day="27112026"):
        return {
            f"NSE_FO_contract_{contract_day}": contract_csv(),
            "EQUITY_L.csv": EQUITY_L,
            "ind_nifty50list": NIFTY50,
            "ind_niftybanklist": b"Company Name,Industry,Symbol\nHDFC,Fin,HDFCBANK\n",
            "ind_nifty100list": NIFTY50,
        }


class ParseTests(StockListTestCase):
    def test_only_option_stocks_are_kept(self):
        syms = stock_lists.parse_fo_contract(gzip.decompress(contract_csv()).decode())
        self.assertEqual(set(syms), set(FNO))
        for excluded in ("NIFTY", "BANKNIFTY", "011NSETEST", "FUTONLY"):
            self.assertNotIn(excluded, syms)

    def test_bad_header_rejected(self):
        with self.assertRaises(ValueError):
            stock_lists.parse_fo_contract("a,b,c\n1,2,3\n")

    def test_html_challenge_page_rejected(self):
        with self.assertRaises(ValueError):
            stock_lists._decode(b"<!DOCTYPE html><html>Access Denied</html>")


class FetchTests(StockListTestCase):
    def test_walks_back_to_last_trading_day(self):
        fake = FakeNSE(self.default_routes(contract_day="27112026"))
        with patch.object(stock_lists, "_http_get", fake):
            result = stock_lists._fetch_fno_symbols(today=date(2026, 11, 29))  # Sunday
        self.assertEqual(result["asOf"], "2026-11-27")
        self.assertEqual(len(result["symbols"]), len(FNO))
        tried = [u for u in fake.calls if "contract" in u]
        self.assertEqual(len(tried), 3)  # 29th, 28th, then 27th

    def test_too_few_symbols_is_rejected(self):
        routes = {"NSE_FO_contract_": contract_csv(["ONLYONE"])}
        with patch.object(stock_lists, "_http_get", FakeNSE(routes)):
            with self.assertRaises(ValueError):
                stock_lists._fetch_fno_symbols(today=date(2026, 11, 27))

    def test_get_fno_stocks_has_names_and_live_source(self):
        with patch.object(stock_lists, "_http_get", FakeNSE(self.default_routes())), \
             patch.object(stock_lists, "_today", return_value=date(2026, 11, 27)):
            stocks, source, as_of = stock_lists.get_fno_stocks()
        self.assertEqual(source, "live")
        self.assertEqual(as_of, "2026-11-27")
        by_sym = {s["s"]: s["n"] for s in stocks}
        self.assertEqual(set(by_sym), set(FNO))
        self.assertEqual(by_sym["RELIANCE"], "Reliance Industries Limited")

    def test_names_are_optional(self):
        routes = self.default_routes()
        routes["EQUITY_L.csv"] = stock_lists.requests.ConnectionError("down")
        with patch.object(stock_lists, "_http_get", FakeNSE(routes)), \
             patch.object(stock_lists, "_today", return_value=date(2026, 11, 27)):
            stocks, source, _ = stock_lists.get_fno_stocks()
        self.assertEqual(source, "live")
        self.assertTrue(all(s["n"] == s["s"] for s in stocks))


class UniverseTests(StockListTestCase):
    def _patched(self, routes=None):
        return (patch.object(stock_lists, "_http_get", FakeNSE(routes or self.default_routes())),
                patch.object(stock_lists, "_today", return_value=date(2026, 11, 27)))

    def test_index_views_are_restricted_to_fno(self):
        a, b = self._patched()
        with a, b:
            label, stocks, _, _ = stock_lists.get_universe("nifty50")
        self.assertEqual(label, "Nifty 50 (F&O)")
        self.assertEqual(sorted(s["s"] for s in stocks), ["HDFCBANK", "RELIANCE"])  # NOTFNO1 dropped

    def test_unknown_universe(self):
        with self.assertRaises(KeyError):
            stock_lists.get_universe("bse")
        self.assertNotIn("allstocks", stock_lists.UNIVERSES)

    def test_list_universes_skips_failing_index(self):
        routes = self.default_routes()
        routes["ind_niftybanklist"] = stock_lists.requests.ConnectionError("down")
        a, b = self._patched(routes)
        with a, b:
            keys = [u["key"] for u in stock_lists.list_universes()]
        self.assertEqual(keys, ["fno", "nifty50", "nifty100"])


class CacheTests(StockListTestCase):
    def _live(self):
        with patch.object(stock_lists, "_http_get", FakeNSE({"NSE_FO_contract_": contract_csv(), "EQUITY_L": EQUITY_L})):
            return stock_lists.get_fno_stocks()

    def test_second_call_uses_memory_cache(self):
        self._live()
        fake = FakeNSE({})
        with patch.object(stock_lists, "_http_get", fake):
            _, source, _ = stock_lists.get_fno_stocks()
        self.assertEqual(source, "cache")
        self.assertEqual(fake.calls, [])

    def test_stale_memory_cache_used_when_nse_down(self):
        self._live()
        stock_lists._memory["fno_symbols"]["fetched_at"] -= stock_lists.CACHE_TTL + 1
        with patch.object(stock_lists, "_http_get", FakeNSE({})):
            stocks, source, _ = stock_lists.get_fno_stocks()
        self.assertEqual(source, "stale-cache")
        self.assertEqual(len(stocks), len(FNO))

    def test_disk_cache_survives_restart(self):
        self._live()
        stock_lists.clear_memory_cache()  # simulate a process restart
        with patch.object(stock_lists, "_http_get", FakeNSE({})):
            stocks, source, _ = stock_lists.get_fno_stocks()
        self.assertEqual(source, "disk-cache")
        self.assertEqual({s["s"] for s in stocks}, set(FNO))

    def test_failed_source_is_not_retried_during_backoff(self):
        fake = FakeNSE({})
        with patch.object(stock_lists, "_http_get", fake):
            with self.assertRaises(stock_lists.StockListUnavailable):
                stock_lists._cached("index_x", lambda: stock_lists._fetch_index_symbols("ind_x"))
            first_calls = len(fake.calls)
            with self.assertRaises(stock_lists.StockListUnavailable):
                stock_lists._cached("index_x", lambda: stock_lists._fetch_index_symbols("ind_x"))
            self.assertEqual(len(fake.calls), first_calls)  # no second network hit
        # after the backoff window, it tries the network again and recovers
        stock_lists._failures["index_x"] = (0, "old")
        with patch.object(stock_lists, "_http_get", FakeNSE({"ind_x": NIFTY50})):
            data, source = stock_lists._cached("index_x", lambda: stock_lists._fetch_index_symbols("ind_x"))
        self.assertEqual(source, "live")
        self.assertIn("RELIANCE", data)
        self.assertNotIn("index_x", stock_lists._failures)

    def test_no_cache_and_nse_down_raises(self):
        with patch.object(stock_lists, "_http_get", FakeNSE({})):
            with self.assertRaises(stock_lists.StockListUnavailable):
                stock_lists.get_fno_stocks()


class NoStaticListsTest(unittest.TestCase):
    """Guard against hard-coded symbol lists creeping back in."""

    def test_no_hardcoded_symbol_lists_in_backend(self):
        here = os.path.dirname(os.path.abspath(__file__))
        for name in ("app.py", "server.py", "stock_lists.py"):
            with open(os.path.join(here, name), encoding="utf-8") as fh:
                src = fh.read()
            for marker in ('{"s": "', "FALLBACK_", '"RELIANCE"', "'RELIANCE'"):
                self.assertNotIn(marker, src, f"{name} contains a hard-coded list ({marker})")


if __name__ == "__main__":
    unittest.main()
