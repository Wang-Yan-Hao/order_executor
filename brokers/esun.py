from __future__ import annotations

import datetime
import json
import logging
import math
import os
from configparser import ConfigParser
from typing import Any

from esun_marketdata import EsunMarketdata
from esun_trade.util import set_password, setup_keyring

from ..core.account import Stock
from ..core.realtime_helpers import (
    build_bidask_from_quote,
    build_ticks_from_intraday_trade_rows,
)
from ..core.realtime_models import BidAsk, ConnectionState, Tick
from ..core.realtime_normalizers import (
    get_first_valid_float,
    to_optional_datetime,
    to_optional_int,
)
from .fugle import (
    FugleAccount,
    create_finlab_order,
    to_finlab_stock,
)


class EsunAccount(FugleAccount):
    """玉山帳戶：沿用 esun_trade 下單，行情改用 esun_marketdata。"""

    required_module = "esun_marketdata"

    def __init__(
        self,
        config_path: str = "./config.ini.example",
        market_api_key: str | None = None,
    ) -> None:
        if market_api_key or os.environ.get("ESUN_MARKET_API_KEY") or os.environ.get(
            "FUGLE_MARKET_API_KEY"
        ):
            raise ValueError(
                "EsunAccount uses esun_marketdata credentials from config.ini; "
                "market API keys are no longer supported."
            )

        config_path = os.environ.get(
            "ESUN_CONFIG_PATH", os.environ.get("FUGLE_CONFIG_PATH", config_path)
        )
        if not os.path.isfile(config_path):
            raise FileNotFoundError(f"Unable to find E.SUN config file: {config_path}")

        config = ConfigParser()
        config.read(config_path)

        account_password = os.environ.get("ESUN_ACCOUNT_PASSWORD") or os.environ.get(
            "FUGLE_ACCOUNT_PASSWORD"
        )
        cert_password = os.environ.get("ESUN_CERT_PASSWORD") or os.environ.get(
            "FUGLE_CERT_PASSWORD"
        )
        if account_password and cert_password:
            account = config["User"]["Account"]
            setup_keyring(account)
            set_password("esun_trade_sdk:account", account, account_password)
            set_password("esun_trade_sdk:cert", account, cert_password)

        marketdata_sdk = EsunMarketdata(config)
        marketdata_sdk.login()

        super().__init__(config_path=config_path)
        self.market_api_key = None
        self.marketdata_sdk = marketdata_sdk
        self.marketdata_stock = marketdata_sdk.rest_client.stock
        self._marketdata_ws_client: Any = None
        self._marketdata_ws_connected = False
        self._marketdata_subscriptions: dict[tuple[str, str], str] = {}
        self._marketdata_pending_subscriptions: set[tuple[str, str]] = set()
        self._previous_close_by_symbol: dict[str, float] = {}

    def connect_realtime(self) -> None:
        super().connect_realtime()

    def disconnect_realtime(self) -> None:
        was_marketdata_connected = self._marketdata_ws_connected
        if self._marketdata_ws_client is not None:
            try:
                self._marketdata_ws_client.disconnect()
            except Exception:
                logging.exception("Error disconnecting E.SUN market-data websocket")
            self._marketdata_ws_client = None
            self._marketdata_ws_connected = False
            self._marketdata_subscriptions.clear()
            self._marketdata_pending_subscriptions.clear()

        if was_marketdata_connected and not self._realtime_connected:
            self._emit_connection(ConnectionState.DISCONNECTED)
        super().disconnect_realtime()

    def subscribe_ticks(self, stock_ids: list[str]) -> None:
        self._subscribe_marketdata("trades", stock_ids)

    def unsubscribe_ticks(self, stock_ids: list[str]) -> None:
        self._unsubscribe_marketdata("trades", stock_ids)

    def subscribe_bidask(self, stock_ids: list[str]) -> None:
        self._subscribe_marketdata("books", stock_ids)

    def unsubscribe_bidask(self, stock_ids: list[str]) -> None:
        self._unsubscribe_marketdata("books", stock_ids)

    def _ensure_marketdata_websocket(self) -> Any:
        if self._marketdata_ws_connected:
            return self._marketdata_ws_client

        if self._marketdata_ws_client is None:
            client = self.marketdata_sdk.websocket_client.stock
            client.on("message", self._on_marketdata_message)
            client.on("disconnect", self._on_marketdata_disconnect)
            client.on("error", self._on_marketdata_error)
            self._marketdata_ws_client = client

        try:
            self._marketdata_ws_client.connect()
        except Exception:
            self._marketdata_ws_client = None
            self._marketdata_ws_connected = False
            raise

        self._marketdata_ws_connected = True
        if not self._realtime_connected:
            self._emit_connection(ConnectionState.CONNECTED)
        logging.info("E.SUN market-data websocket connected")
        return self._marketdata_ws_client

    def _subscribe_marketdata(self, channel: str, stock_ids: list[str]) -> None:
        if not stock_ids:
            return

        client = self._ensure_marketdata_websocket()
        for stock_id in dict.fromkeys(stock_ids):
            key = (channel, stock_id)
            if (
                key in self._marketdata_subscriptions
                or key in self._marketdata_pending_subscriptions
            ):
                continue
            self._marketdata_pending_subscriptions.add(key)
            try:
                client.subscribe({"channel": channel, "symbol": stock_id})
            except Exception:
                self._marketdata_pending_subscriptions.discard(key)
                raise

    def _unsubscribe_marketdata(self, channel: str, stock_ids: list[str]) -> None:
        if not stock_ids:
            return

        client = self._marketdata_ws_client
        if client is None or not self._marketdata_ws_connected:
            raise RuntimeError(
                "E.SUN market-data websocket is not connected; "
                "call subscribe_ticks or subscribe_bidask first"
            )

        for stock_id in dict.fromkeys(stock_ids):
            key = (channel, stock_id)
            if key in self._marketdata_pending_subscriptions:
                raise RuntimeError(
                    f"Subscription acknowledgement is pending for {channel}:{stock_id}"
                )
            subscription_id = self._marketdata_subscriptions.get(key)
            if subscription_id is None:
                logging.warning(
                    "No active E.SUN market-data subscription for %s:%s",
                    channel,
                    stock_id,
                )
                continue
            client.unsubscribe({"id": subscription_id})
            del self._marketdata_subscriptions[key]

    def _on_marketdata_disconnect(self, *args: Any) -> None:
        was_connected = self._marketdata_ws_connected
        self._marketdata_ws_connected = False
        self._marketdata_ws_client = None
        self._marketdata_subscriptions.clear()
        self._marketdata_pending_subscriptions.clear()
        if was_connected and not self._realtime_connected:
            self._emit_connection(ConnectionState.DISCONNECTED)
        logging.warning("E.SUN market-data websocket disconnected: %s", args)

    @staticmethod
    def _on_marketdata_error(error: Any) -> None:
        logging.error("E.SUN market-data websocket error: %s", error)

    def _on_marketdata_message(self, raw_message: Any) -> None:
        try:
            message = (
                json.loads(raw_message)
                if isinstance(raw_message, (str, bytes, bytearray))
                else raw_message
            )
            if not isinstance(message, dict):
                raise TypeError("Expected a JSON object from E.SUN market data")

            event = message.get("event")
            payload = message.get("data")
            if not isinstance(payload, dict):
                payload = {}

            if event == "subscribed":
                channel = message.get("channel") or payload.get("channel")
                stock_id = message.get("symbol") or payload.get("symbol")
                subscription_id = message.get("id") or payload.get("id")
                if channel and stock_id and subscription_id:
                    key = (str(channel), str(stock_id))
                    self._marketdata_subscriptions[key] = str(subscription_id)
                    self._marketdata_pending_subscriptions.discard(key)
                return

            if event == "error":
                logging.error("E.SUN market-data websocket response: %s", message)
                return
            if event != "data":
                return

            channel = message.get("channel")
            stock_id = payload.get("symbol")
            if not isinstance(stock_id, str):
                return

            if channel == "trades":
                price = get_first_valid_float(payload, "price")
                trade_time = to_optional_datetime(payload.get("time"))
                if price is None or trade_time is None:
                    logging.warning(
                        "Ignoring incomplete E.SUN trade message for %s: %s",
                        stock_id,
                        payload,
                    )
                    return
                self._emit_tick(
                    Tick(
                        stock_id=stock_id,
                        price=price,
                        volume=to_optional_int(payload.get("size")) or 0,
                        total_volume=to_optional_int(payload.get("volume")) or 0,
                        time=trade_time,
                        prev_close=self._previous_close_by_symbol.get(stock_id),
                        source="trade",
                    )
                )
            elif channel == "books":
                self._emit_bidask(build_bidask_from_quote(stock_id, payload))
        except Exception:
            logging.exception("Unable to process E.SUN market-data message")

    def backfill_ticks(
        self,
        stock_ids: list[str],
        start_time: Any = None,
        end_time: Any = None,
        emit: bool = True,
    ) -> dict[str, list[Tick]]:
        backfilled: dict[str, list[Tick]] = {}
        session_date = datetime.datetime.now().date()

        for stock_id in stock_ids:
            ticks: list[Tick] = []
            try:
                quote = self._get_marketdata_quote(stock_id)
                prev_close = get_first_valid_float(
                    quote, "previousClose", "referencePrice", "reference_price"
                )
                pct_change = get_first_valid_float(
                    quote, "changePercent", "pct_change", "pctChange"
                )
                if prev_close is not None:
                    self._previous_close_by_symbol[stock_id] = prev_close

                rows: list[dict[str, Any]] = []
                offset, limit = 0, 500
                seen_pages: set[tuple[int, Any, Any]] = set()
                while True:
                    payload = self.marketdata_stock.intraday.trades(
                        symbol=stock_id, limit=limit, offset=offset
                    )
                    if not isinstance(payload, dict) or "statusCode" in payload:
                        raise RuntimeError(
                            f"E.SUN intraday trades request failed for {stock_id}: "
                            f"{payload}"
                        )
                    page_rows = payload.get("data", [])
                    if not page_rows:
                        break

                    page_marker = (
                        len(page_rows),
                        page_rows[0].get("serial"),
                        page_rows[-1].get("serial"),
                    )
                    if page_marker in seen_pages:
                        break
                    seen_pages.add(page_marker)
                    rows.extend(page_rows)

                    if len(page_rows) < limit:
                        break
                    offset += len(page_rows)

                ticks = build_ticks_from_intraday_trade_rows(
                    stock_id=stock_id,
                    rows=rows,
                    session_date=session_date,
                    prev_close=prev_close,
                    pct_change=pct_change,
                    start_time=start_time,
                    end_time=end_time,
                )
            except Exception:
                logging.exception(
                    "backfill_ticks: unable to backfill intraday ticks for %s",
                    stock_id,
                )

            backfilled[stock_id] = ticks
            if emit:
                for tick in ticks:
                    self._emit_tick(tick)

        return backfilled

    def get_bidask_snapshot(
        self,
        stock_ids: list[str],
        emit: bool = True,
    ) -> dict[str, BidAsk]:
        snapshots: dict[str, BidAsk] = {}
        for stock_id in stock_ids:
            try:
                quote = self._get_marketdata_quote(stock_id)
                bidask = build_bidask_from_quote(stock_id, quote)
                snapshots[stock_id] = bidask
                if emit:
                    self._emit_bidask(bidask)
            except Exception:
                logging.exception(
                    "get_bidask_snapshot: unable to fetch top5 snapshot for %s",
                    stock_id,
                )
        return snapshots

    def _get_marketdata_quote(self, stock_id: str) -> dict[str, Any]:
        quote = self.marketdata_stock.intraday.quote(symbol=stock_id)
        if not isinstance(quote, dict) or "statusCode" in quote:
            raise RuntimeError(
                f"E.SUN intraday quote request failed for {stock_id}: {quote}"
            )
        return quote

    def get_stocks(self, stock_ids: list[str]) -> dict[str, Stock]:
        stocks: dict[str, Stock] = {}
        for stock_id in stock_ids:
            try:
                quote = self._get_marketdata_quote(stock_id)
                stock = to_finlab_stock(quote)
                if math.isnan(stock.close) and quote.get("referencePrice"):
                    stock.close = quote["referencePrice"]
                stocks[stock_id] = stock
                previous_close = get_first_valid_float(
                    quote, "previousClose", "referencePrice", "reference_price"
                )
                if previous_close is not None:
                    self._previous_close_by_symbol[stock_id] = previous_close
            except Exception:
                logging.exception("E.SUN market-data API: cannot get stock %s", stock_id)
        return stocks


__all__ = ["EsunAccount", "FugleAccount", "create_finlab_order", "to_finlab_stock"]
