# ==================================================
# SAFE BIQUOTE STARTER
# ==================================================

biquote_started = False
biquote_start_lock = threading.Lock()


def start_biquote():

    global biquote_started

    with biquote_start_lock:

        if biquote_started:
            return

        biquote_started = True

    def runner():

        while True:

            try:
                asyncio.run(biquote_worker())

            except Exception as exc:

                with biquote_lock:

                    biquote_state["connection"] = "ERROR"
                    biquote_state["last_error"] = str(exc)

                print("BIQUOTE RECONNECT:", exc)

            time.sleep(5)

    threading.Thread(
        target=runner,
        daemon=True,
        name="BiQuote-Live"
    ).start()
