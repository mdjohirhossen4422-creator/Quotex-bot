#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
QX QUANT - MARKET QX WEBSOCKET CONNECTOR
Python 3.12
M1 tick/candle storage connector.

Important:
This connector does not bypass provider access controls.
The provider's actual subscription protocol must be documented
and authorized before subscribing to instruments.
"""

import json
import time
import threading
import logging

try:
    import websocket
except ImportError:
    websocket = None


FEED_URL = "wss://ws2.market-qx.info/socket.io/"
PERIODS = [60]

RECONNECT_DELAY = 15
MAX_RECONNECT_DELAY = 120

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)
log = logging.getLogger("MARKET_QX")


def timestamp(value=None):
    if value is None:
        return time.time()

    try:
        value = float(value)
        if value > 10_000_000_000:
            value /= 1000.0
        return value
    except (ValueError, TypeError):
        return time.time()


def classify_source(symbol):
    symbol = str(symbol).upper()
    return "otc" if "OTC" in symbol else "live"


def _first(data, keys):
    for key in keys:
        if key in data and data[key] is not None:
            return data[key]
    return None


class MultiFeed:
    def __init__(
        self,
        assets=None,
        periods=None,
        wait_instruments=75,
        verbose=True,
        store=None,
        url=None,
        **kwargs
    ):
        self.assets = list(assets or [])
        self.periods = list(periods or PERIODS)
        self.wait_instruments = wait_instruments
        self.verbose = verbose
        self.store = store
        self.url = url or FEED_URL

        self.connected = False
        self.running = False
        self.error = None
        self.last_message = None
        self.last_tick = 0
        self.tick_count = 0
        self.candle_count = 0
        self.event_count = 0

        self.ws = None
        self.thread = None
        self.lock = threading.RLock()
        self.stop_event = threading.Event()

    def _log(self, message):
        if self.verbose:
            log.info("%s", message)

    def _set_error(self, error):
        message = str(error)
        if "403" in message or "forbidden" in message.lower():
            message = "BLOCKED_403: MarketQX rejected WebSocket access"
        with self.lock:
            self.error = message
            self.connected = False
        log.error("MARKET QX: %s", message)

    def _on_open(self, ws):
        self._log("WebSocket transport opened")
        try:
            # Socket.IO namespace connection for Engine.IO v3.
            ws.send("40")
        except Exception as exc:
            self._set_error(exc)

    def _on_message(self, ws, message):
        self.last_message = time.time()

        if not isinstance(message, str):
            return

        # Engine.IO ping -> pong
        if message == "2":
            try:
                ws.send("3")
            except Exception as exc:
                self._set_error(exc)
            return

        # Engine.IO open packet
        if message.startswith("0"):
            try:
                packet = json.loads(message[1:])
                self._log(
                    "Engine.IO handshake received; sid="
                    + str(packet.get("sid", "unknown"))
                )
            except Exception:
                self._log("Engine.IO open packet received")
            return

        # Socket.IO namespace connected
        if message == "40":
            with self.lock:
                self.connected = True
                self.error = None
            self._log("Socket.IO namespace connected")
            return

        # Socket.IO event packet
        if message.startswith("42"):
            try:
                payload = json.loads(message[2:])
                if isinstance(payload, list):
                    self._handle_event(payload)
            except Exception as exc:
                self._log("Event parse error: " + str(exc))
            return

        if message.startswith("41"):
            self._set_error("Socket.IO namespace disconnected")
            return

        if message.startswith("44"):
            self._set_error("Socket.IO namespace rejected by provider")
            return

        if message.startswith("5"):
            self._log("Engine.IO upgrade packet received")

    def _walk_dicts(self, value):
        """Yield dictionaries nested inside an event payload."""
        if isinstance(value, dict):
            yield value
            for child in value.values():
                yield from self._walk_dicts(child)
        elif isinstance(value, list):
            for child in value:
                yield from self._walk_dicts(child)

    def _parse_tick(self, data):
        symbol = _first(
            data,
            ("symbol", "asset", "pair", "instrument", "ticker")
        )
        price = _first(
            data,
            ("price", "rate", "bid", "last_price")
        )

        if symbol is None or price is None:
            return False

        try:
            symbol = str(symbol).strip().upper()
            price = float(price)
            ts = timestamp(
                _first(data, ("timestamp", "time", "ts", "created_at"))
            )

            if not symbol or price <= 0:
                return False

            if self.store is None:
                return False

            saved = self.store.add_tick(
                symbol,
                price,
                timestamp=ts,
                period=60
            )

            if saved:
                with self.lock:
                    self.tick_count += 1
                    self.last_tick = ts

            return bool(saved)

        except (TypeError, ValueError, KeyError) as exc:
            self._log("Tick rejected: " + str(exc))
            return False

    def _parse_candle(self, data):
        symbol = _first(
            data,
            ("symbol", "asset", "pair", "instrument", "ticker")
        )

        op = _first(data, ("open", "o"))
        high = _first(data, ("high", "h"))
        low = _first(data, ("low", "l"))
        close = _first(data, ("close", "c"))

        if symbol is None or None in (op, high, low, close):
            return False

        try:
            ts = timestamp(
                _first(data, ("timestamp", "time", "ts", "from"))
            )

            volume = _first(data, ("volume", "vol", "v")) or 0

            saved = self.store.add_candle(
                symbol=str(symbol).upper(),
                timestamp=ts,
                open_price=op,
                high=high,
                low=low,
                close=close,
                volume=volume,
                period=60
            )

            if saved:
                with self.lock:
                    self.candle_count += 1

            return bool(saved)

        except (TypeError, ValueError, KeyError) as exc:
            self._log("Candle rejected: " + str(exc))
            return False

    def _handle_event(self, payload):
        if len(payload) < 2:
            return

        event_name = str(payload[0])
        event_data = payload[1]

        with self.lock:
            self.event_count += 1

        self._log("Socket.IO event: " + event_name)

        if self.store is None:
            return

        saved_any = False

        for item in self._walk_dicts(event_data):
            # Prefer a complete OHLC record if one is present.
            if self._parse_candle(item):
                saved_any = True
                continue

            if self._parse_tick(item):
                saved_any = True

        if not saved_any:
            self._log(
                "Event received but no recognized symbol/price "
                "or OHLC fields were found."
            )

    def _on_error(self, ws, error):
        self._set_error(error)

    def _on_close(self, ws, code, message):
        with self.lock:
            self.connected = False

        self._log(
            "WebSocket closed: "
            + str(code)
            + " "
            + str(message)
        )

    def _worker(self):
        delay = RECONNECT_DELAY

        while not self.stop_event.is_set():
            if websocket is None:
                self._set_error(
                    "Missing websocket-client. "
                    "Install websocket-client==1.8.0"
                )
                break

            try:
                self._log("Connecting to MarketQX WebSocket...")

                self.ws = websocket.WebSocketApp(
                    self.url + "?EIO=3&transport=websocket",
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close
                )

                self.ws.run_forever(
                    ping_interval=20,
                    ping_timeout=10
                )

                if self.connected:
                    delay = RECONNECT_DELAY

            except Exception as exc:
                self._set_error(exc)
                log.exception("MarketQX worker exception")

            if self.stop_event.is_set():
                break

            self._log("Reconnect in %s seconds", delay)
            self.stop_event.wait(delay)
            delay = min(delay * 2, MAX_RECONNECT_DELAY)

        with self.lock:
            self.running = False
            self.connected = False

    def start(self, store=None):
        if self.running:
            return True

        if store is not None:
            self.store = store

        self.stop_event.clear()

        with self.lock:
            self.running = True
            self.error = None

        self.thread = threading.Thread(
            target=self._worker,
            daemon=True,
            name="MarketQX-Feed"
        )
        self.thread.start()
        return True

    def stop(self):
        self.stop_event.set()

        if self.ws:
            try:
                self.ws.close()
            except Exception:
                pass

        with self.lock:
            self.connected = False
            self.running = False

        return True

    def get_status(self):
        assets = []

        if self.store is not None:
            try:
                assets = self.store.get_assets()
            except Exception:
                pass

        with self.lock:
            return {
                "provider": "MarketQX",
                "connected": self.connected,
                "running": self.running,
                "error": self.error,
                "tick_count": self.tick_count,
                "candle_count": self.candle_count,
                "event_count": self.event_count,
                "last_tick": self.last_tick,
                "last_message": self.last_message,
                "assets": assets,
                "periods": self.periods
            }


if __name__ == "__main__":
    from candle_store import CandleStore

    db = CandleStore()
    client = MultiFeed(store=db)
    client.start()

    print("MarketQX feed monitor started")

    try:
        while True:
            print(client.get_status())
            time.sleep(10)
    except KeyboardInterrupt:
        client.stop()
        db.close()