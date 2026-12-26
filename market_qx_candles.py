import time
import logging
import threading

log = logging.getLogger("MultiFeed")

SYMBOLS = [
    "AUDCHF_otc",
    "USDBDT_otc",
    "EURUSD_otc",
    "GBPUSD_otc",
    "USDJPY_otc",
]

PERIOD = 60


class FeedError(RuntimeError):
    def __init__(self, message, status="ERROR", retry_after=0):
        super().__init__(message)
        self.status = status
        self.retry_after = max(0, int(retry_after or 0))


class MultiFeed:

    def __init__(self, assets=None, periods=None, store=None):
        self.assets = list(assets or SYMBOLS)
        self.periods = list(periods or [PERIOD])
        self.store = store

        self.running = False
        self.thread = None
        self.lock = threading.RLock()

        self.status = "WAIT_NO_LIVE_FEED"
        self.last_error = (
            "No verified key-free OTC live feed available."
        )

        self.last_request = None
        self.last_update = None
        self.last_saved = 0
        self.retry_after = 0

        self.live_ticks = 0
        self.live_stream_available = False
        self.delayed_minutes = 0

        self.symbol_results = {
            symbol: {
                "received": 0,
                "saved": 0,
                "skipped": 0,
                "status": "WAIT",
            }
            for symbol in self.assets
        }

        self.otcharts_status = "DISABLED"
        self.otcharts_error = "No API key configured."
        self.otcharts_http_status = None
        self.otcharts_symbols = []

        # No API keys are loaded or requested.
        self.keys = []
        self.active_key_index = 0
        self.key_states = {}

    def fetch(self, symbol):
        raise FeedError(
            "No verified key-free OTC live source.",
            "WAIT_NO_LIVE_FEED"
        )

    def scan_once(self):
        with self.lock:
            self.last_saved = 0
            self.last_update = int(time.time())
            self.live_ticks = 0
            self.live_stream_available = False
            self.retry_after = 0

            self.status = "WAIT_NO_LIVE_FEED"
            self.last_error = (
                "Waiting for a verified key-free live feed."
            )

            for symbol in self.assets:
                self.symbol_results[symbol] = {
                    "received": 0,
                    "saved": 0,
                    "skipped": 0,
                    "status": "WAIT",
                }

        log.warning(
            "No key-free OTC feed connected. All signals must WAIT."
        )

        return 0

    def _worker(self):
        while self.running:
            self.scan_once()

            # No paid API polling or fake data.
            for _ in range(5):
                if not self.running:
                    break
                time.sleep(1)

    def start(self):
        if self.running:
            return

        self.running = True

        self.thread = threading.Thread(
            target=self._worker,
            daemon=True,
            name="multi-feed-worker"
        )

        self.thread.start()

        log.info(
            "MultiFeed started in ZERO API KEY mode."
        )

    def stop(self):
        self.running = False

        if self.thread and self.thread.is_alive():
            self.thread.join(timeout=3)

    def get_status(self):
        return self.state()

    def state(self):
        with self.lock:
            return {
                "status": self.status,
                "last_error": self.last_error,
                "last_request": self.last_request,
                "last_update": self.last_update,
                "last_saved": self.last_saved,
                "poll_seconds": 0,
                "delayed_minutes": 0,
                "live_ticks": 0,
                "live_stream_available": False,
                "keys_configured": 0,
                "active_key": None,
                "key_states": {},
                "retry_after": 0,
                "symbol_results": dict(self.symbol_results),
                "otcharts_status": "DISABLED",
                "otcharts_error": self.otcharts_error,
                "otcharts_http_status": None,
                "otcharts_symbols": [],
                "data_mode": "KEY_FREE_WAIT"
            }
