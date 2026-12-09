# Chart Search

**Pick a ticker. Chart Search finds the moments in US market history shaped most like its recent chart and shows
what happened next.**

MPCS 53014 Big Data Application Architecture, final project (Jiaxuan Wu)

* **Live app:** https://d3l6cmkbut98ys.cloudfront.net
* **Demo video:** [demo.mp4](demo.mp4) (4 min 17 s, in this repository)
* **Code:** https://github.com/superjwu/chart-search. Data, jars and tables stay on the course cluster: see
  [Where everything is on the cluster](#where-everything-is-on-the-cluster).

| Tab | What it does |
|---|---|
| **Search** | Matches a ticker's last 40 days (or 60 minutes) against 13.4M historical windows and shows what followed the closest ones. *Replay as of* moves the query back in time; only matches whose outcome was already known then count. |
| **Live** | The speed layer: 30 symbols are searched every minute as new bars arrive, and each call is scored 30 minutes later. |
| **Myth-busting** | Tests 8 textbook chart patterns against all of history, plus two SparkML models that try to learn the shape. |

## Screenshots

| Search (replay: NVDA as of 2024-06-03) | Intraday search |
|---|---|
| ![Search](docs/screenshots/search.png) | ![Intraday](docs/screenshots/intraday.png) |
| **Live (speed layer, replaying 2025-04-09)** | **Myth-busting** |
| ![Live](docs/screenshots/live.png) | ![Myth-busting](docs/screenshots/myth-busting.png) |

## How it works

### Similarity
A window of $L$ closes $p_1,\dots,p_L$ ($L$ = 40 daily, 60 minute) becomes its **shape**, the z-normalized log prices,
so the price level and the volatility drop out. Two windows are similar when their shapes correlate:

```math
z_i = \frac{\ln p_i - \mu}{\sigma}, \qquad r = \frac{1}{L}\sum_{i=1}^{L} z_i\, z'_i \in [-1, 1]
```

where $\mu$ and $\sigma$ are the mean and standard deviation of the window's log prices, so $r$ is the Pearson
correlation (the `r` on every match card). It is $r$, not $r^2$: a mirror image is the opposite shape, not a similar
one. A Myth-busting pattern match is $r \ge 0.85$ with the textbook template.

### Why it needs big data
Search is a nearest-neighbor problem over 13.4M windows (the minute history alone is 111M bars), far too many to scan
per request. So the batch layer precomputes a **locality-sensitive hash (LSH) index**: each shape is compressed to 20
numbers (PAA-20, int8) and hashed with random hyperplanes (SimHash, 3 tables × 12 bits), so similar shapes land in the
same bucket. A query reads 3 HBase rows, re-ranks the tens of thousands of candidates in them, and keeps a diverse top
50 (one window per symbol per 30 days, or per day for minutes, so one market episode can't fill the list).

### Architecture (lambda)

```
SOURCES                BATCH LAYER (EMR: HDFS, Spark, Hive)                        SERVING (HBase)          WEB
Yahoo daily (1960-) ─┐  raw/ (untouched JSON, write-once)                          lsh      tf|table|bucket  CloudFront
Alpaca 1-min (2016-) ┴> Ingest: ORC batch views + Hive tables ─> Batch ─> ORC ──>  series1d SYM              ├ /*     S3 (React SPA)
                        Batch: z-shape → PAA-20 → SimHash LSH, pattern sums/counts day1m    SYM|yyyymmdd     └ /api/* API Gateway → Lambda
                        ShapeML (SparkML): can the shape predict direction?        meta     params, ML        (VPC) → HBase REST
                        hql/load_hbase.hql: ORC → HBase (HBaseStorageHandler)      patterns sums/counts
SPEED LAYER  Alpaca minute bars → Kafka (MSK, IAM) → Spark Streaming → live, scoreboard, patterns (HBase increments)
```

* **Raw zone** (HDFS, write-once): Yahoo daily bars of 543 symbols back to 1960 (4.67M bars), Alpaca 1-minute bars of
  108 symbols since 2016 (2.6 GB gzip, 111M bars), and the speed layer's archive of live bars.
* **Batch layer** (Spark in Scala, one jar, `batch/run_batch.sh`): `Ingest` cleans the raw JSON into ORC tables exposed
  in Hive; `Batch` cuts every window and builds the LSH index, the price series and the pattern sums and counts;
  `ShapeML` trains the SparkML models; `hql/load_hbase.hql` loads it all into HBase.
* **Serving layer:** HBase tables read by a Node Lambda (`api/`). CloudFront serves the React site from S3 and sends
  `/api/*` to the Lambda. Everything is one CloudFormation stack (`infra/`).
* **Speed layer:** `ingest/alpaca.py live` polls Alpaca every minute and publishes the bars to Kafka. `StreamLive`
  (Spark Streaming) runs the same LSH search on each symbol's last hour, writes the forecast to HBase and scores it
  30 minutes later with HBase increments. Every bar is also archived to the raw zone, so the next batch run folds it
  into the index. `alpaca.py replay DAY` resends a past day, for demos outside market hours.

## Results

* **Index:** 13.4M windows (4.63M daily + 8.80M minute), 40.3M hash entries in about 22.9k HBase rows. The batch takes
  about 3 minutes on the course cluster.
* **Latency:** 20 ticker queries through CloudFront took 0.37–1.67 s, median 0.51 s.
* **Replay:** as of 2024-06-03, NVDA's matches said 52% up, median +0.6%; it actually rose 6.7%. At the COVID low
  (SPY, 2020-03-23) they said 72% up, median +2.6%; it rose 22.5%, beyond the matches' 90th percentile.

### Technical analysis on trial
Every non-overlapping match of each pattern, and how often the price went up afterwards. **Bold** means the gap to the
baseline is outside the 95% confidence interval.

| Pattern | Daily: n | Daily: up (baseline 57.1%) | Minute: n | Minute: up (baseline 50.1%) |
|---|---:|---:|---:|---:|
| Breakout | 22.3k | **56.4%** (bearish) | 195.5k | **49.0%** (bearish) |
| Melt-up | 40.0k | **55.9%** (bearish) | 384.8k | **49.2%** (bearish) |
| Falling knife | 24.5k | **59.5%** (bullish) | 389.0k | **50.9%** (bullish) |
| Cup & handle | 11.7k | 57.8% | 142.3k | **49.4%** (bearish) |
| V recovery | 9.5k | 57.7% | 124.5k | **49.4%** (bearish) |
| Pump & dump | 13.9k | 57.0% | 174.8k | **50.7%** (bullish) |
| Double bottom | 173 | 63.6% (CI ±7.2) | 1.8k | 50.6% (CI ±2.3) |
| Head & shoulders | 54 | 61.1% (CI ±13.0) | 539 | 51.6% (CI ±4.2) |

* **The textbook bearish patterns are not bearish:** head & shoulders went up more often than the baseline, not less.
* **Intraday, momentum shapes fade and falling knives bounce.** The effect is statistically real but worth about 1 bp,
  far below trading costs.

### SparkML: can a model learn the shape?
Logistic regression and boosted trees predict "up next" from the 20 shape numbers plus volatility, net move and time
of day, trained on older data and tested on newer data (daily: test 2012+, minute: test 2024+).

| Horizon | Test windows | Logistic regression AUC | Boosted trees AUC |
|---|---:|---:|---:|
| 40 days → 20 days | 382k | 0.511 | 0.509 |
| 60 min → 30 min | 862k | 0.507 | 0.501 |

**Shape alone is close to a coin flip** (AUC 0.5), which agrees with the pattern table.

## Design decisions and paths not taken

| Decision | Chosen | Not taken, and why |
|---|---|---|
| The project | Chart-shape search over all of US market history | Three earlier ideas (a cross-venue market radar, a Polymarket insider-trading radar, an order-book lab): in each, the big-data part felt bolted on. Here the scale is the problem. |
| Similarity | Correlation of z-normalized log prices | Dynamic time warping: O(L²) per pair and can't be hashed. Distance on raw returns: dominated by volatility. |
| Search | A precomputed LSH index: 3 HBase reads per query | Brute force over 13.4M windows: gigabytes read per query. One HBase row per window: a query becomes a scan, so each bucket is packed into one cell. |
| Crowded buckets | Keep a fixed 20k sample per bucket | Adaptive bucket splitting (built in the first version): much more code for little gain. |
| Writing to HBase | Hive's `HBaseStorageHandler`, as in the course | Writing from Spark directly: Spark and HBase integrate poorly. |
| Query input | A ticker's own recent window, live or replayed | Drawing a shape by hand (built, then removed): a drawing has no time scale, so its matches were hard to read. |
| Universe | Stocks: 543 daily and 108 minute symbols | Crypto and futures trade around the clock, so there is no "session". Delisted names: hours more downloading onto a shared HDFS that is 78% full. |
| Speed layer | Spark Streaming in local mode, polling Alpaca once a minute | Cluster mode with checkpoints, or a websocket feed: overkill for 30 bars a minute. |
| Lambda vs. kappa | The batch recomputes from the raw zone, including the stream's archive | Kappa (stream only): the index over 13.4M windows is a batch job by nature. |
| What the app claims | Honest base rates, with replay as a backtest | A model's prediction as the product: with an AUC of 0.51 that would be false precision. |

## Caveats
* **Survivorship bias:** both universes are today's survivors, which flatters "buy the dip" shapes.
* **Volume is not used:** matching and the ML features use closing prices only, although volume is kept in the
  batch views (`bars_1d`, `bars_1m`). Traders trust a breakout only when volume confirms it, so leaving volume out may
  be part of why the patterns and the models show no edge. Relative volume as an extra feature is the obvious next step.

## Where everything is on the cluster

Course EMR primary `hadoop@ec2-18-222-123-32.us-east-2.compute.amazonaws.com`. Every resource is named with
`jiaxuanwu`.

| What | Where |
|---|---|
| Code copy, jar, logs | `~/jiaxuanwu/shazam/`: `jars/uber-shazam-batch-1.0-SNAPSHOT.jar` (the stream runs its copy `jars/stream-live.jar`), `logs/` |
| Raw zone (HDFS) | `/jiaxuanwu/shazam/raw/yahoo/daily_chart/` (487 MB), `raw/alpaca/bars_1m/symbol=*/` (2.7 GB), `raw/alpaca/live/day=*/` (the stream's archive), `raw/reference/` |
| Batch views (ORC) | `/jiaxuanwu/shazam/batch/bars_1d`, `batch/bars_1m` (2.8 GB) = Hive tables `jiaxuanwu_shazam_bars_1d`, `jiaxuanwu_shazam_bars_1m` |
| Serving views (ORC) | `/jiaxuanwu/shazam/serving/{lsh,series1d,day1m,meta,meta_ml,patterns}` (1.0 GB) |
| SparkML models | `/jiaxuanwu/shazam/models/{logreg,gbt}_{1d,1m}` |
| HBase tables | `jiaxuanwu_shazam_lsh`, `_series1d`, `_day1m`, `_meta`, `_patterns`, `_live`, `_scoreboard` |
| Kafka (MSK) | topic `jiaxuanwu_shazam_bars` |
| AWS (us-east-2) | CloudFormation stack `student-jiaxuanwu-chart-search`: Lambda, API Gateway, S3 site bucket, CloudFront |

## Running it
Needs the course EMR cluster, the AWS profile `bigdata`, and Alpaca keys in `.alpaca` (piped over ssh, never stored
on the cluster). Cluster commands run from `~/jiaxuanwu/shazam`.

```bash
(cd batch && mvn -B package) && (cd api && npm test)        # build + tests; copy the jar to jars/ on the cluster
python3 ingest/fetch_daily.py && bash ingest/land_daily.sh  # daily history → HDFS raw zone
ssh cluster 'source ~/.bash_profile; python3 ~/jiaxuanwu/shazam/ingest/alpaca.py backfill ~/jiaxuanwu/shazam/ingest/universe_minute.txt' < .alpaca
hbase shell -n hql/create_hbase_tables.txt                  # once
bash batch/run_batch.sh                                     # ingest → batch → ML → load into HBase
kafka-topics.sh --bootstrap-server $BS --command-config ~/client.properties --create --topic jiaxuanwu_shazam_bars \
  --partitions 3 --replication-factor 3                     # once
bash speed/run_stream.sh                                    # the speed layer
ssh cluster 'source ~/.bash_profile; python3 ~/jiaxuanwu/shazam/ingest/alpaca.py live' < .alpaca   # or: replay 2025-04-09
AWS_PROFILE=bigdata infra/deploy.sh                         # Lambda + API Gateway + S3 + CloudFront, then the site
```

| Folder | Contents |
|---|---|
| `ingest/` | Yahoo download and landing, the Alpaca backfill and live/replay producer |
| `batch/` | Scala: `Shape`, `Ingest`, `Batch`, `ShapeML`, `StreamLive`; `run_batch.sh` |
| `hql/` | Hive tables, HBase table creation, the ORC → HBase load |
| `speed/` | `run_stream.sh` |
| `api/` | The Lambda: HBase REST access and the query engine |
| `web/` | The React site |
| `infra/` | CloudFormation template and deploy script |

## Credits
* Adapted from the course: the CloudFormation layout and HBase REST access from the HW8 web-app template; the
  ORC → HBase load and the speed layer's increments from the flight-delay example.
* Data: Yahoo Finance chart API (daily), Alpaca Markets data API v2 (minute and live), fja05680/sp500 (S&P 500 list).

## AI Usage
Used Claude for code generation for the projects' website and part of the spark logics. 