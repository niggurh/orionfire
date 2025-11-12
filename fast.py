#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import time, sys, signal, threading, os
import lob_fast

SYMBOL = "BTCUSDT"
TICK = 100
LEVELS = 500
WINDOW_BPS = 500
STATS_INTERVAL = 0.05  # internal stats update every 50ms

print(f"[init] starting BinanceFeeder for {SYMBOL}")
feeder = lob_fast.BinanceFeeder(SYMBOL, TICK, LEVELS, WINDOW_BPS, STATS_INTERVAL)
feeder.start()

running = True
last_uptime = 0.0
last_snapshot = {}

# ---------- signal handling ----------

def handle_signal(signum=None, frame=None):
    global running
    if not running:
        print("\n[force-exit] double Ctrl-C — killing.")
        os._exit(0)
    running = False
    print("\n[signal] stopping feeder…")
    threading.Thread(target=stop_with_timeout, daemon=True).start()

def stop_with_timeout():
    try:
        feeder.stop()
    except Exception as e:
        print(f"[warn] stop() failed: {e}")
    time.sleep(2)
    os._exit(0)

signal.signal(signal.SIGINT, handle_signal)
signal.signal(signal.SIGTERM, handle_signal)

# ---------- live printing loop ----------

try:
    while running:
        s = feeder.stats()
        # Detect if feed changed (bid or ask moved)
        bid, ask = s.get("bid", 0.0), s.get("ask", 0.0)
        if bid != last_snapshot.get("bid") or ask != last_snapshot.get("ask"):
            sys.stdout.write(
                f"\r[{SYMBOL}] bid={bid:,.2f} ask={ask:,.2f} "
                f"spread={s.get('spread',0):6.2f} "
                f"vol_bid={s.get('vol_bid',0):7.2f} "
                f"vol_ask={s.get('vol_ask',0):7.2f} "
                f"adds={s.get('adds',0):5d} "
                f"canc={s.get('cancels',0):5d} "
                f"updates={s.get('updates',0):5d}     "
            )
            sys.stdout.flush()
            last_snapshot = dict(s)
        time.sleep(0.05)
except KeyboardInterrupt:
    handle_signal()
