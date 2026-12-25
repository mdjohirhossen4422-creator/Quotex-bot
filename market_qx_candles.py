def _save_candle(
    self,
    symbol,
    timestamp,
    open_price,
    high_price,
    low_price,
    close_price,
    volume
):
    if self.store is None:
        raise FeedError(
            "CandleStore is not configured.",
            "STORE_ERROR"
        )

    result = self.store.add_candle(
        symbol=symbol,
        timestamp=timestamp,
        open=open_price,
        high=high_price,
        low=low_price,
        close=close_price,
        volume=volume,
        complete=True
    )

    if not result:
        raise FeedError(
            f"Failed to save candle for {symbol}",
            "STORE_ERROR"
        )

    return True
