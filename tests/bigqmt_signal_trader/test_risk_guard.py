# coding: utf-8
"""Unit tests for bigqmt_signal_trader.risk_guard."""

import os
import sys
import unittest
from datetime import datetime, timedelta


ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SRC = os.path.join(ROOT, "src")
if SRC not in sys.path:
    sys.path.insert(0, SRC)

from bigqmt_signal_trader.models import PositionSnapshot, SignalAction, TradeSignal
from bigqmt_signal_trader.risk_guard import build_trade_volume, validate_signal


class RiskGuardTest(unittest.TestCase):
    def _signal(self, **kwargs):
        now = datetime(2026, 1, 1, 9, 30, 0)
        defaults = dict(
            signal_id="sig-1",
            account_id="acct-1",
            action=SignalAction.BUY,
            created_at=now,
            expire_at=now + timedelta(hours=1),
            schema_version=1,
            stock_code="600000.SH",
            amount=250,
            percentage=None,
            price_type="AUTO_LIMIT",
            price=None,
            source="test",
        )
        defaults.update(kwargs)
        return TradeSignal(**defaults)

    def test_buy_rounds_to_board_lot_and_star_market_floor(self):
        d = build_trade_volume(self._signal(stock_code="600000.SH", amount=250), {})
        self.assertTrue(d.allowed)
        self.assertEqual(d.volume, 200)
        self.assertEqual(d.stock_code, "600000.SH")

        # STAR market (688xxx) minimum buy lot is 200 shares
        d_star_small = validate_signal(
            self._signal(stock_code="688001.SH", amount=150),
            datetime(2026, 1, 1, 9, 35, 0),
            {},
        )
        self.assertFalse(d_star_small.allowed)
        self.assertEqual(d_star_small.reason, "invalid_volume")

        d_star_ok = validate_signal(
            self._signal(stock_code="688001.SH", amount=235),
            datetime(2026, 1, 1, 9, 35, 0),
            {},
        )
        self.assertTrue(d_star_ok.allowed)
        self.assertEqual(d_star_ok.volume, 200)

    def test_sell_clamps_to_available_position_and_allows_odd_lot_clear(self):
        positions = {
            "000001.SZ": PositionSnapshot(
                stock_code="000001.SZ",
                volume=350,
                available=250,
                cost=10.0,
                market_value=3500.0,
            )
        }
        # Selling more than available clamps to available (250) and clears odd lot
        d_all = build_trade_volume(
            self._signal(stock_code="000001.SZ", action=SignalAction.SELL, amount=500),
            positions,
        )
        self.assertTrue(d_all.allowed)
        self.assertEqual(d_all.volume, 250)

        # Partial sell rounds down to 100-share lot
        d_part = build_trade_volume(
            self._signal(stock_code="000001.SZ", action=SignalAction.SELL, amount=150),
            positions,
        )
        self.assertTrue(d_part.allowed)
        self.assertEqual(d_part.volume, 100)

        # Percentage 100% sells full available odd lot
        d_pct = build_trade_volume(
            self._signal(stock_code="000001.SZ", action=SignalAction.SELL, amount=None, percentage=100),
            positions,
        )
        self.assertTrue(d_pct.allowed)
        self.assertEqual(d_pct.volume, 250)

    def test_sell_rejects_missing_or_zero_position(self):
        d = build_trade_volume(
            self._signal(stock_code="000001.SZ", action=SignalAction.SELL, amount=100),
            {},
        )
        self.assertFalse(d.allowed)
        self.assertEqual(d.reason, "no_available_position")

    def test_expired_signal_is_rejected(self):
        now = datetime(2026, 1, 1, 10, 0, 0)
        sig = self._signal(expire_at=now - timedelta(seconds=1))
        d = validate_signal(sig, now, {})
        self.assertFalse(d.allowed)
        self.assertEqual(d.reason, "expired")


if __name__ == "__main__":
    unittest.main()
