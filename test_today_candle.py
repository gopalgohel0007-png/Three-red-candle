"""Tests for server.fetch_candles_with_today (latest trading-session candle)."""

import unittest
from datetime import datetime
from unittest.mock import MagicMock, patch

import server


def _data(date, close=990.0):
    return {
        "price": 950.0,
        "prevClose": 1000.0,
        "candles": [
            {"date": "06 Aug", "open": 1010.0, "close": 1001.0, "high": 1012.0, "low": 999.0, "red": True},
            {"date": date, "open": 1000.0, "close": close, "high": 1005.0, "low": 985.0, "red": close < 1000.0},
        ],
    }


def _latest(date, close=940.0, open_=1000.0):
    return {"date": date, "open": open_, "close": close, "high": 1002.0, "low": 935.0, "red": close < open_}


@patch("server._original_fetch_candles")
@patch("server._latest_intraday_candle")
class FetchCandlesWithTodayTests(unittest.TestCase):

    def test_same_date_candle_is_replaced_by_intraday_session(self, latest, fetch):
        fetch.return_value = (_data("07 Aug"), None)
        latest.return_value = _latest("07 Aug", close=940.0)

        data, err = server.fetch_candles_with_today("TEST")

        self.assertIsNone(err)
        self.assertEqual(len(data["candles"]), 2)
        self.assertEqual(data["candles"][-1]["close"], 940.0)
        self.assertTrue(data["candles"][-1]["red"])
        self.assertEqual(data["price"], 940.0)

    def test_newer_session_is_appended_when_daily_feed_lags(self, latest, fetch):
        fetch.return_value = (_data("07 Aug"), None)
        latest.return_value = _latest("08 Aug", close=1020.0)

        data, _ = server.fetch_candles_with_today("TEST")

        self.assertEqual([c["date"] for c in data["candles"]], ["06 Aug", "07 Aug", "08 Aug"])
        self.assertFalse(data["candles"][-1]["red"])

    def test_no_duplicate_dates_after_append(self, latest, fetch):
        payload = _data("07 Aug")
        payload["candles"].insert(0, {"date": "08 Aug", "open": 1.0, "close": 1.0, "red": False})
        fetch.return_value = (payload, None)
        latest.return_value = _latest("08 Aug")

        data, _ = server.fetch_candles_with_today("TEST")

        dates = [c["date"] for c in data["candles"]]
        self.assertEqual(dates.count("08 Aug"), 1)
        self.assertEqual(dates[-1], "08 Aug")

    def test_candles_untouched_when_intraday_unavailable(self, latest, fetch):
        fetch.return_value = (_data("07 Aug"), None)
        latest.return_value = None

        data, _ = server.fetch_candles_with_today("TEST")

        self.assertEqual(data["candles"][-1]["close"], 990.0)
        self.assertEqual(data["price"], 950.0)

    def test_errors_pass_through_without_intraday_call(self, latest, fetch):
        fetch.return_value = (None, "boom")

        data, err = server.fetch_candles_with_today("TEST")

        self.assertIsNone(data)
        self.assertEqual(err, "boom")
        latest.assert_not_called()

    def test_suffix_is_forwarded_positionally_and_by_keyword(self, latest, fetch):
        fetch.return_value = (_data("07 Aug"), None)
        latest.return_value = None

        server.fetch_candles_with_today("TEST", 15, ".NS")
        latest.assert_called_with("TEST", ".NS", 950.0)
        server.fetch_candles_with_today("TEST", suffix=".NS")
        latest.assert_called_with("TEST", ".NS", 950.0)


class LatestIntradayCandleTests(unittest.TestCase):
    """_latest_intraday_candle builds a session candle from 5-minute bars."""

    def _response(self, bars):
        resp = MagicMock()
        resp.raise_for_status.return_value = None
        resp.json.return_value = {"chart": {"result": [{
            "timestamp": [int(b[0].timestamp()) for b in bars],
            "indicators": {"quote": [{
                "open": [b[1] for b in bars],
                "high": [b[2] for b in bars],
                "low": [b[3] for b in bars],
                "close": [b[4] for b in bars],
            }]},
        }]}}
        return resp

    def test_uses_latest_completed_session_before_market_open(self):
        ist = server._IST
        bars = [
            (datetime(2026, 8, 6, 9, 15, tzinfo=ist), 100, 101, 99, 100.5),
            (datetime(2026, 8, 6, 15, 25, tzinfo=ist), 100.5, 101, 98, 99),
            (datetime(2026, 8, 7, 9, 15, tzinfo=ist), 99, 99.5, 97, 98),
            (datetime(2026, 8, 7, 15, 25, tzinfo=ist), 98, 98.5, 95, 96),
        ]
        fake_now = datetime(2026, 8, 8, 0, 30, tzinfo=ist)  # after midnight, market shut
        with patch.object(server.scanner_app.SESSION, "get", return_value=self._response(bars)), \
             patch("server.datetime") as dt:
            dt.now.return_value = fake_now
            dt.fromtimestamp.side_effect = datetime.fromtimestamp
            candle = server._latest_intraday_candle("TEST", ".NS", 123.0)

        self.assertEqual(candle["date"], "07 Aug")
        self.assertEqual(candle["open"], 99)
        self.assertEqual(candle["close"], 96)  # last intraday close, not live price
        self.assertEqual(candle["high"], 99.5)
        self.assertEqual(candle["low"], 95)
        self.assertTrue(candle["red"])

    def test_returns_none_on_network_error(self):
        import requests
        with patch.object(server.scanner_app.SESSION, "get", side_effect=requests.ConnectionError("down")):
            self.assertIsNone(server._latest_intraday_candle("TEST", ".NS", 1.0))

    def test_returns_none_without_symbol(self):
        self.assertIsNone(server._latest_intraday_candle("", ".NS", 1.0))


if __name__ == "__main__":
    unittest.main()
