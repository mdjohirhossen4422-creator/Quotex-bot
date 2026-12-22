#!/usr/bin/env python3
import os
import time
import json
import logging
import threading
import requests

BASE = "https://otcharts.com"
KEY = os.getenv("OTCHARTS_API_KEY", "").strip()
VENUE = os.getenv("OTCHARTS_VENUE", "quotex").strip()
PERIOD = 60

log = logging.getLogger("OTCHARTS")


class MultiFeed:
    def __init__(self, assets=None, periods=None, store=None, **kwargs):
        self.store = store
        self.assets = []
        self.periods = periods or [60]
        self.connected = False
        self.running = False
        self.error = None
        self.tick_count = 0
        self.candle_count = 0
        self.last_tick = None
        self.thread = None
        self.stop_event = threading.Event()
        self.session = requests.Session()
        self.session.headers.update({
            "Authorization": f"Bearer {KEY}",
            "User-Agent": "QX-Quant-Dashboard/1.0",
            "Accept": "application/json"
        })

    def _get(self, path, params=None, stream=False):
        if not KEY:
            raise RuntimeError("OTCHARTS_API_KEY is missing")
        response = self.session.get(
            BASE + path,
            params=params,
            timeout=(15, 60 if stream else 25),
            stream=stream
        )
        if response.status_code != 200:
            body = response.text[:300]
            raise RuntimeError(
                f"OTCharts HTTP {response.status_code}: {body}"
            )
        return response

    @staticmethod
    def _clean(value):
        return "".join(c for c in str(value).upper() if c.isalnum())

    def _catalogue(self):
        data = self._get(
            "/v1/symbols", {"venue": VENUE}
        ).json()
        return data.get("symbols", [])

    def _find_symbol(self, catalogue, aliases):
        wanted = {self._clean(x) for x in aliases}
        for item in catalogue:
            symbol = item.get("symbol", "")
            name = item.get("name", "")
            if self._clean(symbol) in wanted:
                return symbol
            if self._clean(name) in wanted:
                return symbol
        return None

    def _load_history(self, symbol):
        data = self._get("/v1/candles", {
            "venue": VENUE,
            "symbol": symbol,
            "tf": PERIOD,
            "limit": 120
        }).json()

        rows = data.get("candles", [])
        for row in rows:
            self.store.add_candle(
                symbol=symbol,
                timestamp=row.get("time"),
                open_price=row.get("open"),
                high=row.get("high"),
                low=row.get("low"),
                close=row.get("close"),
                volume=row.get("volume", 0),
                period=PERIOD
            )
        self.candle_count += len(rows)

    def _stream(self, symbols):
        response = self._get(
            "/v1/stream",
            {"venue": VENUE, "symbol": ",".join(symbols)},
            stream=True
        )
        self.connected = True
        self.error = None

        event_name = ""
        for line in response.iter_lines(decode_unicode=True):
            if self.stop_event.is_set():
                break
            if not line:
                continue
            if line.startswith("event:"):
                event_name = line[6:].strip()
            elif line.startswith("data:"):
                try:
                    data = json.loads(line[5:].strip())
                except Exception:
                    continue

                if event_name == "tick":
                    symbol = data.get("symbol")
                    price = data.get("price")
                    ts = data.get("time", time.time())
                    if symbol and price and self.store:
                        if self.store.add_tick(
                            symbol, price, timestamp=ts, period=PERIOD
                        ):
                            self.tick_count += 1
                            self.last_tick = ts

                elif event_name == "closed":
                    log.warning("Some instruments are closed: %s", data)
                elif event_name == "dropped":
                    log.warning("Some instruments were dropped: %s", data)
                elif event_name in ("replaced", "error"):
                    log.warning("Stream event %s: %s", event_name, data)

        self.connected = False

    def _worker(self):
        self.running = True
        try:
            if not KEY:
                raise RuntimeError("OTCHARTS_API_KEY is missing")

            catalogue = self._catalogue()

            targets = [
                ("AUDCHF", ["AUDCHF"]),
                ("AUDCHF OTC", ["AUDCHF_otc", "AUDCHF-OTC"]),
                ("USD/BDT OTC", ["USDBDT_otc", "USDBDT-OTC"])
            ]

            for name, aliases in targets:
                symbol = self._find_symbol(catalogue, aliases)
                if symbol:
                    self.assets.append(symbol)
                    log.info("Market found: %s -> %s", name, symbol)
                else:
                    log.warning(
                        "Market not available in venue %s: %s",
                        VENUE, name
                    )

            if not self.assets:
                raise RuntimeError(
                    f"No requested symbols found in OTCharts venue '{VENUE}'"
                )

            # Load history once. Never poll candles repeatedly.
            for symbol in self.assets:
                if self.store.get_candle_count(symbol) < 60:
                    self._load_history(symbol)

            # Free API has no live stream; the provider will return
            # its plan/permission error. Do not fake a connection.
            while not self.stop_event.is_set():
                try:
                    self._stream(self.assets)
                except Exception as exc:
                    self.connected = False
                    self.error = str(exc)
                    log.error("OTCharts stream: %s", self.error)
                    if "402" in self.error or "403" in self.error:
                        break
                    self.stop_event.wait(20)

        except Exception as exc:
            self.error = str(exc)
            self.connected = False
            log.exception("OTCharts startup failed")
        finally:
            self.running = False
            self.connected = False

    def start(self, store=None):
        if store is not None:
            self.store = store
        if self.running:
            return True
        self.stop_event.clear()
        self.thread = threading.Thread(
            target=self._worker, daemon=True
        )
        self.thread.start()
        return True

    def stop(self):
        self.stop_event.set()
        self.connected = False
        self.running = False

    def get_status(self):
        return {
            "provider": "OTCharts",
            "venue": VENUE,
            "connected": self.connected,
            "running": self.running,
            "error": self.error,
            "tick_count": self.tick_count,
            "candle_count": self.candle_count,
            "last_tick": self.last_tick,
            "assets": self.assets
        }


def timestamp(value=None):
    if value is None:
        return time.time()
    value = float(value)
    return value / 1000 if value > 10_000_000_000 else value


def classify_source(symbol):
    return "otc" if "OTC" in str(symbol).upper() else "live"