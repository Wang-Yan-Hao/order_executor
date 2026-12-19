from __future__ import annotations

import importlib
import json
import sys
import types
from typing import Any

import pytest


def _import_esun_module_with_fake_sdk(monkeypatch: Any) -> types.ModuleType:
    sdk_module = types.ModuleType("esun_trade.sdk")
    sdk_module.SDK = object

    order_module = types.ModuleType("esun_trade.order")
    order_module.OrderObject = types.SimpleNamespace

    constant_module = types.ModuleType("esun_trade.constant")
    constant_module.Action = types.SimpleNamespace(Buy="B", Sell="S")
    ap_codes = ("Common", "IntradayOdd", "Odd", "AfterMarket")
    constant_module.APCode = types.SimpleNamespace(**{c: c for c in ap_codes})
    trades = ("Cash", "Margin", "Short", "DayTradingSell")
    constant_module.Trade = types.SimpleNamespace(**{t: t for t in trades})
    constant_module.PriceFlag = types.SimpleNamespace(Limit="L")
    constant_module.BSFlag = types.SimpleNamespace()

    util_module = types.ModuleType("esun_trade.util")
    util_module.setup_keyring = lambda *args, **kwargs: None
    util_module.set_password = lambda *args, **kwargs: None

    package_module = types.ModuleType("esun_trade")
    package_module.sdk = sdk_module
    package_module.order = order_module
    package_module.constant = constant_module
    package_module.util = util_module

    monkeypatch.setitem(sys.modules, "esun_trade", package_module)
    monkeypatch.setitem(sys.modules, "esun_trade.sdk", sdk_module)
    monkeypatch.setitem(sys.modules, "esun_trade.order", order_module)
    monkeypatch.setitem(sys.modules, "esun_trade.constant", constant_module)
    monkeypatch.setitem(sys.modules, "esun_trade.util", util_module)
    marketdata_module = types.ModuleType("esun_marketdata")
    marketdata_module.EsunMarketdata = object
    monkeypatch.setitem(sys.modules, "esun_marketdata", marketdata_module)
    sys.modules.pop("finlab_online.brokers.fugle", None)
    sys.modules.pop("finlab_online.brokers.esun", None)

    module = importlib.import_module("finlab_online.brokers.esun")
    return importlib.reload(module)


def test_esun_backfill_ticks_uses_marketdata_sdk(monkeypatch: Any) -> None:
    esun_module = _import_esun_module_with_fake_sdk(monkeypatch)
    EsunAccount = esun_module.EsunAccount

    account = EsunAccount.__new__(EsunAccount)
    account._init_realtime()
    trade_rows = [
        {
            "serial": 2,
            "price": 101.0,
            "size": 1,
            "volume": 3,
            "time": 1_685_338_202_000_000,
        },
        {
            "serial": 1,
            "price": 100.5,
            "size": 2,
            "volume": 2,
            "time": 1_685_338_201_000_000,
        },
    ]

    class FakeIntraday:
        def quote(self, *, symbol: str) -> dict:
            assert symbol == "2330"
            return {
                "symbol": "2330",
                "previousClose": 100.0,
                "changePercent": 1.0,
            }

        def trades(self, *, symbol: str, limit: int, offset: int) -> dict:
            assert symbol == "2330"
            assert limit == 500
            return {"data": trade_rows if offset == 0 else []}

    account.marketdata_stock = types.SimpleNamespace(intraday=FakeIntraday())
    account._previous_close_by_symbol = {}

    ticks = []
    account.on_tick(ticks.append)

    backfilled = account.backfill_ticks(["2330"], emit=True)

    assert len(backfilled["2330"]) == 2
    assert [tick.price for tick in backfilled["2330"]] == [100.5, 101.0]
    assert [tick.total_volume for tick in backfilled["2330"]] == [2, 3]
    assert all(tick.prev_close == 100.0 for tick in backfilled["2330"])
    assert all(tick.pct_change == 1.0 for tick in backfilled["2330"])
    assert [tick.price for tick in ticks] == [100.5, 101.0]


def test_esun_get_bidask_snapshot_uses_marketdata_sdk(monkeypatch: Any) -> None:
    esun_module = _import_esun_module_with_fake_sdk(monkeypatch)
    EsunAccount = esun_module.EsunAccount

    account = EsunAccount.__new__(EsunAccount)
    account._init_realtime()
    quote = {
        "symbol": "2330",
        "bids": [
            {"price": 100.0, "size": 10},
            {"price": 99.5, "size": 9},
        ],
        "asks": [
            {"price": 100.5, "size": 11},
            {"price": 101.0, "size": 12},
        ],
        "time": 1_685_338_201_000_000,
    }

    class FakeIntraday:
        def quote(self, *, symbol: str) -> dict:
            assert symbol == "2330"
            return quote

    account.marketdata_stock = types.SimpleNamespace(intraday=FakeIntraday())

    bidasks = []
    account.on_bidask(bidasks.append)

    snapshots = account.get_bidask_snapshot(["2330"], emit=True)

    assert list(snapshots) == ["2330"]
    assert snapshots["2330"].bid_prices[:2] == [100.0, 99.5]
    assert snapshots["2330"].ask_prices[:2] == [100.5, 101.0]
    assert len(bidasks) == 1
    assert bidasks[0].bid_volumes[:2] == [10, 9]


def test_esun_marketdata_websocket_emits_ticks_books_and_unsubscribes_by_id(
    monkeypatch: Any,
) -> None:
    esun_module = _import_esun_module_with_fake_sdk(monkeypatch)
    EsunAccount = esun_module.EsunAccount
    handlers: dict[str, Any] = {}
    sent_subscriptions: list[dict] = []
    sent_unsubscriptions: list[dict] = []

    class FakeWebSocket:
        def on(self, event: str, callback: Any) -> None:
            handlers[event] = callback

        def connect(self) -> None:
            return None

        def subscribe(self, payload: dict) -> None:
            sent_subscriptions.append(payload)

        def unsubscribe(self, payload: dict) -> None:
            sent_unsubscriptions.append(payload)

    socket = FakeWebSocket()
    account = EsunAccount.__new__(EsunAccount)
    account.marketdata_sdk = types.SimpleNamespace(
        websocket_client=types.SimpleNamespace(
            stock=socket,
        )
    )
    account._marketdata_ws_client = None
    account._marketdata_ws_connected = False
    account._marketdata_subscriptions = {}
    account._marketdata_pending_subscriptions = set()
    account._previous_close_by_symbol = {"2330": 100.0}
    account._init_realtime()

    ticks = []
    bidasks = []
    account.on_tick(ticks.append)
    account.on_bidask(bidasks.append)

    account.subscribe_ticks(["2330"])
    account.subscribe_bidask(["2330"])
    assert sent_subscriptions == [
        {"channel": "trades", "symbol": "2330"},
        {"channel": "books", "symbol": "2330"},
    ]

    handlers["message"](
        json.dumps(
            {
                "event": "subscribed",
                "channel": "trades",
                "id": "trade-subscription",
                "data": {"symbol": "2330"},
            }
        )
    )
    handlers["message"](
        json.dumps(
            {
                "event": "subscribed",
                "channel": "books",
                "id": "book-subscription",
                "data": {"symbol": "2330"},
            }
        )
    )
    handlers["message"](
        json.dumps(
            {
                "event": "data",
                "channel": "trades",
                "data": {
                    "symbol": "2330",
                    "price": 101.0,
                    "size": 3,
                    "volume": 200,
                    "time": 1_685_338_201_000_000,
                },
            }
        )
    )
    handlers["message"](
        json.dumps(
            {
                "event": "data",
                "channel": "books",
                "data": {
                    "symbol": "2330",
                    "bids": [{"price": 100.5, "size": 10}],
                    "asks": [{"price": 101.0, "size": 8}],
                    "time": 1_685_338_201_000_000,
                },
            }
        )
    )

    assert len(ticks) == 1
    assert ticks[0].price == 101.0
    assert ticks[0].volume == 3
    assert ticks[0].total_volume == 200
    assert ticks[0].prev_close == 100.0
    assert ticks[0].pct_change == pytest.approx(1.0)
    assert bidasks[0].bid_prices[0] == 100.5
    assert bidasks[0].ask_prices[0] == 101.0

    account.unsubscribe_ticks(["2330"])
    account.unsubscribe_bidask(["2330"])
    assert sent_unsubscriptions == [
        {"id": "trade-subscription"},
        {"id": "book-subscription"},
    ]
