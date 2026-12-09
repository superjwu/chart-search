#!/usr/bin/env python3
"""Daily history from the Yahoo chart API -> data/daily/<SYM>.json (the untouched result payload).
Universe: ETFs, world indexes, a starter list, and today's S&P 500 (data/sp500_constituents.csv, from
fja05680/sp500). Then ingest/land_daily.sh copies the files into the HDFS raw zone."""
import csv
import json
import pathlib
import sys
import time
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "daily"
START = -315619200  # 1960-01-01
UNIVERSE = """
^GSPC ^IXIC ^DJI ^RUT ^N225 ^FTSE ^GDAXI ^HSI
SPY QQQ IWM DIA TLT GLD SLV USO XLF XLE XLK XLV XLY XLP XLI XLU XLB XBI SMH ARKK EEM EFA HYG
AAPL MSFT NVDA AMZN GOOGL META TSLA BRK-B JPM V MA UNH XOM CVX JNJ PG KO PEP WMT HD COST DIS NFLX INTC AMD
CSCO ORCL IBM QCOM TXN AVGO ADBE CRM PYPL BA CAT GE MMM F GM T VZ PFE MRK ABBV LLY BAC C WFC GS MS AXP NKE
MCD SBUX LOW TGT UPS FDX DE HON LMT RTX GILD AMGN BMY CMCSA MU AMAT LRCX KLAC ASML TSM BABA SHOP UBER ABNB
COIN PLTR SNOW ZM ROKU GME AMC MSTR
""".split()


def fetch(sym):
    # explicit period1/period2: range=max silently downgrades to monthly bars
    query = urllib.parse.urlencode(dict(interval="1d", period1=START, period2=int(time.time()), events="split"))
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(sym)}?{query}"
    request = urllib.request.Request(url, headers={"User-Agent": "chart-shazam course project"})
    with urllib.request.urlopen(request, timeout=30) as r:
        return json.load(r)["chart"]["result"][0]


OUT.mkdir(parents=True, exist_ok=True)
sp500 = [r["Symbol"].strip().replace(".", "-") for r in csv.DictReader(open(ROOT / "data" / "sp500_constituents.csv"))]
for sym in dict.fromkeys(UNIVERSE + sp500):
    path = OUT / f"{sym}.json"
    if path.exists():
        continue
    try:
        res = fetch(sym)
    except Exception as e:
        print(f"{sym}: FAILED {e}", file=sys.stderr)
        continue
    ts, listed = res.get("timestamp") or [], res["meta"].get("firstTradeDate")
    # Yahoo sometimes sends only the last bar or two: refuse a history that starts long after the listing
    if not ts or (listed is not None and ts[0] - max(listed, START) > 30 * 86400):
        print(f"{sym}: TRUNCATED ({len(ts)} bars), not written; rerun to retry", file=sys.stderr)
        continue
    path.write_text(json.dumps(res))
    print(f"{sym}: {len(ts)} bars")
    time.sleep(0.25)
