def _save_candle(self, symbol, candle):
        if not isinstance(candle, dict):
            return False

        complete = candle.get(
            "complete",
            candle.get("is_complete", False)
        )
        if complete is not True:
            return False

        timestamp = self._timestamp(
            candle.get("timestamp")
            or candle.get("time")
            or candle.get("open_time")
            or candle.get("t")
        )

        try:
            open_price = float(candle.get("open", candle.get("o")))
            high_price = float(candle.get("high", candle.get("h")))
            low_price = float(candle.get("low", candle.get("l")))
            close_price = float(candle.get("close", candle.get("c")))
        except (TypeError, ValueError):
            return False

        if timestamp is None:
            return False

        if min(open_price, high_price, low_price, close_price) <= 0:
            return False

        if high_price < max(open_price, close_price, low_price):
            return False

        if low_price > min(open_price, close_price, high_price):
            return False

        try:
            self.store.add_candle(
                symbol,
                timestamp,
                open_price,
                high_price,
                low_price,
                close_price
            )
            return True
        except Exception:
            log.exception("Candle save failed: %s", symbol)
            return False