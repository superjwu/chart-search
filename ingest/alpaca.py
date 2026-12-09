#!/usr/bin/env python3
"""Alpaca 1-minute bars -> the data lake and the speed layer. Runs on the EMR primary; the API keys arrive on stdin
and are only kept in memory:

    ssh cluster 'source ~/.bash_profile; python3 ~/jiaxuanwu/shazam/ingest/alpaca.py live' < .alpaca

  backfill FILE  SIP history since 2016 of FILE's first --limit symbols -> HDFS raw zone (one untouched page a line)
  live          every minute of the session, the watched symbols' new IEX bars -> Kafka
  replay DAY     a past session -> Kafka at --speed minutes per second (to demo outside market hours)
"""
import argparse
import datetime as dt
import gzip
import json
import os
import subprocess
import sys
import time
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

NY = ZoneInfo("America/New_York")
API = "https://data.alpaca.markets/v2/stocks"
RAW = "/jiaxuanwu/shazam/raw/alpaca/bars_1m"
TOPIC = "jiaxuanwu_shazam_bars"
WATCH = ("SPY QQQ IWM DIA TLT GLD XLF XLE XLK SMH ARKK AAPL MSFT NVDA AMZN GOOGL META TSLA JPM V XOM UNH AMD NFLX "
         "COST BA INTC GME COIN PLTR").split()
KEYS = {}     # Alpaca auth headers, from stdin
kafka = None  # the console producer, started on first use


def get(path, **query):
    url = f"{API}{path}?{urllib.parse.urlencode(query)}"
    for attempt in range(8):  # back off on rate limits (HTTP 429) and network blips
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=KEYS), timeout=60) as r:
                return json.load(r)
        except Exception as e:
            print(f"GET {path} failed ({e}), retry {attempt + 1}", flush=True)
            time.sleep(min(60, 2 ** attempt))
    raise RuntimeError(f"GET {path} kept failing")


def pages(syms, start, end, feed):
    """Every page of 1-minute bars of syms in [start, end), with the request that produced it."""
    query = dict(symbols=",".join(syms), timeframe="1Min", start=start, end=end, feed=feed,
                 limit=10000, adjustment="raw")
    token = None
    while True:
        page = get("/bars", **query, **({"page_token": token} if token else {}))
        yield query, page
        token = page.get("next_page_token")
        if not token:
            return
        time.sleep(0.35)  # the free tier allows 200 requests a minute


def session_bars(start, end, feed):
    """The watched symbols' regular-session bars in [start, end), as one list of (sym, bar) per minute."""
    by_minute = {}
    last = end - dt.timedelta(seconds=1)  # Alpaca's end is inclusive
    for _, page in pages(WATCH, start.isoformat(), last.isoformat(), feed):
        for sym, bars in (page.get("bars") or {}).items():
            for bar in bars:
                t = dt.datetime.fromisoformat(bar["t"].replace("Z", "+00:00")).astimezone(NY)
                if dt.time(9, 30) <= t.time() < dt.time(16, 0):
                    by_minute.setdefault(t, []).append((sym, bar))
    return [by_minute[t] for t in sorted(by_minute)]


def send(bars, src):
    """Publish bars to Kafka through the course's console producer (MSK IAM auth), as "SYM<TAB>json" lines."""
    global kafka
    if kafka is None:
        kafka = subprocess.Popen([
            os.path.expanduser("~/kafka_2.12-3.9.2/bin/kafka-console-producer.sh"),
            "--bootstrap-server", os.environ["BS"], "--producer.config", os.path.expanduser("~/client.properties"),
            "--topic", TOPIC, "--property", "parse.key=true", "--property", "key.separator=\t",
        ], stdin=subprocess.PIPE, text=True)
    for sym, bar in bars:
        message = {"sym": sym, "t": bar["t"], "c": bar["c"], "v": bar.get("v", 0), "src": src}
        kafka.stdin.write(f"{sym}\t{json.dumps(message)}\n")
    kafka.stdin.flush()


def backfill(symbols_file, limit):
    end = f"{dt.date.today() - dt.timedelta(days=1)}T23:59:00Z"  # the free tier can't see the last 15 minutes
    symbols = [line.split("#")[0].strip() for line in open(symbols_file)]
    for sym in [s for s in symbols if s][:limit]:
        target = f"{RAW}/symbol={sym}/part-00000.jsonl.gz"
        if subprocess.run(["hdfs", "dfs", "-test", "-e", target]).returncode == 0:
            continue  # landed by an earlier run
        with gzip.open("lake.jsonl.gz", "wt") as f:
            for query, page in pages([sym], "2016-01-01T00:00:00Z", end, "sip"):
                envelope = {"source": "alpaca", "dataset": "bars_1m_sip_raw", "request": query, "payload": page}
                f.write(json.dumps(envelope) + "\n")
        subprocess.run(["hdfs", "dfs", "-mkdir", "-p", f"{RAW}/symbol={sym}"], check=True)
        subprocess.run(["hdfs", "dfs", "-put", "-f", "lake.jsonl.gz", target], check=True)
        print(f"{sym} landed", flush=True)


def live():
    """Each minute of the session, send the bars that closed since the last poll (the first poll: the session so
    far). A bar is sent once it is a minute old, so every symbol's bar for that minute has been published."""
    sent_until = None
    while True:
        now = dt.datetime.now(NY).replace(second=0, microsecond=0)
        start = sent_until if sent_until and sent_until.date() == now.date() else now.replace(hour=9, minute=30)
        end = min(now - dt.timedelta(minutes=1), now.replace(hour=16, minute=0))
        if now.weekday() < 5 and start < end:
            try:
                minutes = session_bars(start, end, "iex")
                for bars in minutes:
                    send(bars, "iex")
                sent_until = end
                print(f"{now:%F %H:%M} sent {sum(map(len, minutes))} bars", flush=True)
            except Exception as e:  # keep going: the next poll asks for the same minutes again
                print(f"{now:%F %H:%M} poll failed: {e}", flush=True)
        time.sleep(63 - dt.datetime.now().second)  # a few seconds after each minute closes


def replay(day, speed):
    open_ = dt.datetime.combine(dt.date.fromisoformat(day), dt.time(9, 30), NY)
    for bars in session_bars(open_, open_ + dt.timedelta(hours=6.5), "sip"):
        send(bars, f"replay:{day}")
        time.sleep(1 / speed)
    print(f"replayed {day}", flush=True)


def stop_previous(pidfile):
    """One producer at a time: stop the one an earlier live/replay run left running."""
    try:
        os.kill(int(open(pidfile).read()), 15)
    except (OSError, ValueError):
        pass  # none running


def detach(log_path):
    """Leave the ssh session (the keys are already in memory) and log to a file."""
    if os.fork():
        sys.exit(0)
    os.setsid()
    log = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
    os.dup2(os.open(os.devnull, os.O_RDONLY), 0)
    os.dup2(log, 1)
    os.dup2(log, 2)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["backfill", "live", "replay"])
    ap.add_argument("arg", nargs="?", help="backfill: symbols file; replay: YYYY-MM-DD")
    ap.add_argument("--limit", type=int, default=108)
    ap.add_argument("--speed", type=float, default=2.0)
    args = ap.parse_args()
    keys = dict(line.strip().split("=", 1) for line in sys.stdin if "=" in line)
    KEYS.update({"APCA-API-KEY-ID": keys["APCA_API_KEY_ID"], "APCA-API-SECRET-KEY": keys["APCA_API_SECRET_KEY"]})

    symbols_file = args.arg and os.path.abspath(args.arg)
    os.chdir(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))  # the project directory
    os.makedirs("logs", exist_ok=True)
    pidfile = "logs/producer.pid"
    if args.mode != "backfill":
        stop_previous(pidfile)
    detach(f"logs/alpaca_{args.mode}.log")
    if args.mode == "backfill":
        backfill(symbols_file, args.limit)
    else:
        open(pidfile, "w").write(str(os.getpid()))
        if args.mode == "live":
            live()
        else:
            replay(args.arg, args.speed)
