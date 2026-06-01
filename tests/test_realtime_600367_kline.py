import unittest
from collections import OrderedDict

from realtime_600367_kline import (
    STOCK_SYMBOL,
    TdxRealtimeClient,
    bars_to_payload,
    build_html,
    build_parser,
    choose_symbol,
    get_period_config,
    quote_to_payload,
    resolve_market,
)


class Realtime600367KlineTests(unittest.TestCase):
    def test_resolve_market_treats_600367_as_shanghai(self):
        self.assertEqual(resolve_market("600367"), 1)

    def test_default_symbol_is_configured_in_code(self):
        self.assertEqual(STOCK_SYMBOL, "600367")
        self.assertEqual(TdxRealtimeClient().symbol, STOCK_SYMBOL)
        self.assertEqual(choose_symbol(build_parser().parse_args([])), STOCK_SYMBOL)

    def test_positional_symbol_overrides_code_config(self):
        args = build_parser().parse_args(["600036"])

        self.assertEqual(choose_symbol(args), "600036")

    def test_symbol_flag_still_overrides_positional_symbol(self):
        args = build_parser().parse_args(["600036", "--symbol", "000001"])

        self.assertEqual(choose_symbol(args), "000001")

    def test_period_config_supports_daily_weekly_monthly(self):
        self.assertEqual(get_period_config(None)[0], "day")
        self.assertEqual(get_period_config("intraday")[1]["category"], 8)
        self.assertEqual(get_period_config("day")[1]["category"], 9)
        self.assertEqual(get_period_config("week")[1]["category"], 5)
        self.assertEqual(get_period_config("month")[1]["category"], 6)

    def test_period_config_rejects_unknown_period(self):
        with self.assertRaises(ValueError):
            get_period_config("1m")

        with self.assertRaises(ValueError):
            get_period_config("quarter")

    def test_parser_accepts_period_option_for_once_mode(self):
        args = build_parser().parse_args(["600367", "--period", "intraday"])

        self.assertEqual(args.period, "intraday")

    def test_chart_html_includes_hover_crosshair_tooltip(self):
        html = build_html("600367", 3)

        self.assertIn('id="hoverTip"', html)
        self.assertIn('canvas.addEventListener("mousemove"', html)
        self.assertIn('canvas.addEventListener("mouseleave"', html)
        self.assertIn("drawHoverOverlay", html)

    def test_chart_html_includes_period_switching_controls(self):
        html = build_html("600367", 3)

        self.assertIn('<h1 id="chartTitle">日 K 线</h1>', html)
        self.assertNotIn('data-period="1m"', html)
        self.assertNotIn(">1分<", html)
        self.assertIn('data-period="intraday"', html)
        self.assertIn(">日内<", html)
        self.assertIn('data-period="day"', html)
        self.assertIn('data-period="week"', html)
        self.assertIn('data-period="month"', html)
        self.assertIn("period=${currentPeriod}", html)
        self.assertIn('let currentPeriod = "day"', html)
        self.assertIn("setInterval(refresh, refreshMs)", html)

    def test_bars_to_payload_normalises_tdx_bar_rows(self):
        rows = [
            OrderedDict(
                [
                    ("open", 8.11),
                    ("close", 8.18),
                    ("high", 8.2),
                    ("low", 8.08),
                    ("vol", 1000),
                    ("amount", 818000),
                    ("datetime", "2026-05-29 14:59"),
                ]
            )
        ]

        self.assertEqual(
            bars_to_payload(rows),
            [
                {
                    "time": "2026-05-29 14:59",
                    "open": 8.11,
                    "high": 8.2,
                    "low": 8.08,
                    "close": 8.18,
                    "volume": 1000.0,
                    "amount": 818000.0,
                }
            ],
        )

    def test_bars_to_payload_clamps_tdx_denormal_zero_values(self):
        rows = [
            {
                "open": 8.11,
                "close": 8.11,
                "high": 8.11,
                "low": 8.11,
                "vol": 5.877471754111438e-39,
                "amount": 5.877471754111438e-39,
                "datetime": "2026-05-29 14:59",
            }
        ]

        payload = bars_to_payload(rows)

        self.assertEqual(payload[0]["volume"], 0.0)
        self.assertEqual(payload[0]["amount"], 0.0)

    def test_quote_to_payload_builds_bid_and_ask_ladders(self):
        row = {
            "code": "600367",
            "price": 8.18,
            "last_close": 8.1,
            "open": 8.12,
            "high": 8.2,
            "low": 8.08,
            "volume": 123456,
            "amount": 9876543,
            "servertime": "14:59:57.123",
            "bid1": 8.17,
            "bid_vol1": 100,
            "ask1": 8.18,
            "ask_vol1": 200,
            "bid2": 8.16,
            "bid_vol2": 300,
            "ask2": 8.19,
            "ask_vol2": 400,
            "bid3": 8.15,
            "bid_vol3": 500,
            "ask3": 8.2,
            "ask_vol3": 600,
            "bid4": 8.14,
            "bid_vol4": 700,
            "ask4": 8.21,
            "ask_vol4": 800,
            "bid5": 8.13,
            "bid_vol5": 900,
            "ask5": 8.22,
            "ask_vol5": 1000,
        }

        payload = quote_to_payload(row)

        self.assertEqual(payload["symbol"], "600367")
        self.assertAlmostEqual(payload["change_percent"], 0.987654, places=6)
        self.assertEqual(payload["bids"][0], {"level": 1, "price": 8.17, "volume": 100.0})
        self.assertEqual(payload["asks"][4], {"level": 5, "price": 8.22, "volume": 1000.0})


if __name__ == "__main__":
    unittest.main()
