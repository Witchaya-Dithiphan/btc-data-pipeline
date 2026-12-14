# BTC Data Pipeline

[![tests](https://github.com/Witchaya-Dithiphan/btc-data-pipeline/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/Witchaya-Dithiphan/btc-data-pipeline/actions/workflows/test.yml)
![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Apache Airflow 3.4.1](https://img.shields.io/badge/Airflow-3.4.1-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL 19](https://img.shields.io/badge/PostgreSQL-19-4169E1?logo=postgresql&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-sandbox-669DF6?logo=googlebigquery&logoColor=white)

An hourly ETL pipeline for Bitcoin price data, with an executor that turns its signals into orders. Apache Airflow pulls BTCUSD 1-hour candles from MetaTrader 5, keeps the raw data, cleans it, checks its quality, computes features and produces trading signals in PostgreSQL. A separate process sends those signals as orders to a demo account, then copies what the broker actually did back into the database. At the end of every hourly run the tables are copied to BigQuery, where a star schema data mart sits on top of them and is checked after each load.

> **Status: working end to end** on one Windows machine with a demo account, from the hourly data load to the trade results. See [Known limitations](#known-limitations) for what it does not do yet.

| 5,000+ | 0 | 35 | 37 | 0.17 s |
|:---:|:---:|:---:|:---:|:---:|
| hourly candles since May 2026 | missing candles | quality runs since 12 December, none failed | automated tests | for the broker to fill a demo order (one test) |

<sub>Measured on 13 December 2026; automated tests counted on 15 December.</sub>

[Highlights](#highlights) · [It running](#it-running) · [Architecture](#architecture) · [Order execution](#order-execution) · [Data model](#data-model) · [BigQuery](#bigquery-warehouse) · [Querying the data](#querying-the-data) · [Design decisions](#design-decisions) · [Run it](#run-it) · [Known limitations](#known-limitations)

## Highlights

- **Reruns are safe.** Every data load is idempotent, so a retry or a backfill never creates duplicate rows.
- **Raw data is kept untouched**, so prices and features can be rebuilt without asking the broker again.
- **Bad data stops the pipeline.** A failed quality check means no features and no signals for that run.
- **No duplicate orders.** Each signal is claimed, recorded before sending and searched for in the broker's history first. Tested on the demo account: running the same signal again sent nothing, even after its database row had been deleted.

## It running

The hourly DAG in Airflow, with no failed runs over the 24 hours shown:

![Airflow overview of btc_data_pipeline: every task green, 0 failed runs](docs/images/airflow.png)

A trade sent by the executor, in the history of the demo account. The comment is the id of the signal and the magic number marks it as the bot's. The signal was set by hand for this test, and the position was closed by hand.

![MT5 history row: BUY 0.01 BTCUSD with stop-loss, take-profit and comment BTCUSD-H1-1797177600](docs/images/mt5-history.png)

## Architecture

How the data flows:

```mermaid
flowchart LR
    MT5[MetaTrader 5<br/>demo account]

    subgraph HOURLY[Airflow, every hour]
        direction LR
        RAW[(raw_prices)] -->|clean| P[(prices)]
        P --> Q{quality<br/>checks}
        Q -->|pass| F[(features)]
        F --> S[(signals)]
    end

    MT5 --> SVC[mt5_service<br/>read-only HTTP]
    SVC -->|extract| RAW
    Q --> QC[(quality_checks)]

    S -->|pending| EX[executor<br/>every 10 seconds]
    EX <-->|send orders,<br/>read history| MT5
    EX --> O[(orders)]
    EX -->|sync| D[(deals)]
    EX --> HB[(executor_heartbeat)]
    HB -.->|is it alive?| Q
    O --> V[v_trades view]
    D --> V
    S -->|then load every table| BQ[(BigQuery<br/>staging)]
    BQ --> M[mart views<br/>star schema]
    M --> CM{mart<br/>checks}
```

Where each part runs:

```mermaid
flowchart LR
    subgraph WIN[Windows host]
        MT5[MetaTrader 5]
        SVC[mt5_service :8000]
        EX[executor]
    end
    subgraph DOCKER[Docker Compose]
        AF[airflow] --> DB[(data-db<br/>PostgreSQL)]
    end
    SVC --> MT5
    EX <--> MT5
    AF -->|host.docker.internal| SVC
    AF -->|HTTPS, service account| BQ[(BigQuery)]
    EX <-->|localhost| DB
```

The MetaTrader 5 Python library only works on Windows, while Airflow runs in a Linux container. A small HTTP service on the Windows host reads the candles and hands them to the pipeline. It cannot place orders. The executor runs directly on Windows and talks to MetaTrader 5 and the database itself.

## The hourly DAG

`btc_data_pipeline` runs at minute 1 of every hour:

```
extract -> clean -> quality -> features -> signals -> load_to_bigquery -> check_mart
```

| Task | Script | Reads | Writes | What it does |
|---|---|---|---|---|
| extract | `pipeline/extract_mt5.py` | `mt5_service` | `raw_prices` | Loads the latest closed candles exactly as the broker sends them |
| clean | `pipeline/clean.py` | `raw_prices` | `prices` | Converts Unix time to UTC timestamps and the spread to US dollars |
| quality | `pipeline/quality.py` | `prices`, `executor_heartbeat` | `quality_checks` | Validates the data and stops the run if it cannot be trusted. Also warns if the executor has gone quiet |
| features | `pipeline/features.py` | `prices` | `features` | Computes EMA200, Bollinger Bands, average volume and ATR |
| signals | `pipeline/signals.py` | `features`, `prices` | `signals` | Decides buy, sell or nothing for each candle |
| load_to_bigquery | `pipeline/load_to_bigquery.py` | seven tables | BigQuery `staging` | Replaces each table in the warehouse with the current rows |
| check_mart | `pipeline/check_mart.py` | `staging`, `mart` | nothing | Fails the run if the mart no longer matches `staging` |

Every task runs one module with the same command you can run by hand, so the logic is not tied to Airflow. `pipeline/backfill.py` is run manually to load history or to fill a gap after the machine was off.

The alert is optional and comes from `pipeline/alert.py`: without `ALERT_WEBHOOK_URL` nothing is sent. The webhook URL is a secret, and `requests` puts it in its error messages, so only the type of a send error is logged.

| Setting | Value | Why |
|---|---|---|
| `catchup` | `False` | Extract only fetches the latest candles, so rerunning missed hours would recover nothing |
| `max_active_runs` | 1 | Two runs never work on the same tables at once |
| `retries` | 4, 30 seconds apart | Gives a late candle or a busy terminal another chance. Anything slower is picked up by the next hourly run |
| `retries` on `quality` and `check_mart` | 0 | Checking the same bad data again gives the same result |
| `execution_timeout` | 1 minute | A hung request must not block the following hours |
| `on_failure_callback` | `notify_failure` | Sends a Discord message once a task has used up its retries, so a red run does not wait until someone opens Airflow |

## Order execution

`executor/executor.py` checks the `signals` table every 10 seconds. It is not an Airflow task on purpose: a retried task could send the same order twice.

```mermaid
flowchart TD
    R0[left in sending by a crash] --> RC{found in<br/>MT5 history?}
    RC -->|yes| RS[sent]
    RC -->|no| RO{orders row?}
    RO -->|yes| RF[failed]
    RO -->|no| P
    P[pending signal] --> E{older than<br/>15 minutes?}
    E -->|yes| X[expired]
    E -->|no| C[claim: status = sending]
    C --> A{already in<br/>MT5 history?}
    A -->|yes| SENT[sent, nothing new is sent]
    A -->|no| O{position open<br/>or stop too wide?}
    O -->|yes| SK[skipped]
    O -->|no| K{order_check<br/>passes?}
    K -->|no| F[failed]
    K -->|yes| W[write the orders row] --> S[order_send] --> R[record the answer:<br/>sent or failed]
```

| Rule | Why |
|---|---|
| Dry run unless started with `--send` | A mistyped command cannot place an order |
| Stops if the account is not a demo account, checked every round | It must never touch real money |
| Signals expire 15 minutes after their candle closed | The price the signal was based on has passed. This also covers the old `pending` rows created from history |
| A signal is claimed with `UPDATE ... WHERE status = 'pending'` | Two executors cannot both take it |
| The order comment is `<symbol>-<timeframe>-<candle time>`, and MT5 is searched for it before sending | Prevents a second order even if the database lost the record |
| The `orders` row is written before sending, with one order per signal enforced by `UNIQUE` | A crash still leaves a record |
| If `order_send` gives no answer, the program stops and the signal stays `sending` | The order may have gone out, so it is not sent again |
| On the next `--send` run, a signal left in `sending` is closed from what MT5 and the `orders` table show (see the top of the diagram) | A crash does not leave it stuck, and nothing that may have gone out is sent twice |
| Lot size uses the live account balance, one position at a time | Same risk rules as the backtest |

```bash
python -m executor.executor          # dry run: print the orders, send nothing
python -m executor.executor --send   # send to the demo account
```

A dry run sends nothing, but it still marks old signals `expired`. Sending needs the **Algo Trading** button in the terminal to be on.

### Tested against the demo account

A test signal was set by hand on the latest candle, because real signals are not frequent.

| Run | Result |
|---|---|
| Algo Trading off | `failed`, retcode 10027 stored on the order |
| Algo Trading on | Order filled with stop-loss and take-profit, retcode 10009, 0.17 s to answer, 5.24 USD from the requested price |
| Same candle again, after the position was closed and the database row deleted | No second order: found in the MT5 history |

### Trade results

On every round, in both modes, the executor reads the last 30 days of MT5 deals and saves the new ones. `deals.ticket` is the primary key, so reading the same history again adds nothing.

Only the entry deal carries the bot's magic number: a position closed by hand has `0`. The bot's positions are found first, then every deal of those positions is taken.

`deals` is the raw record of what the broker did. The `v_trades` view joins each order to its entry and exit deals, one row per closed trade, with columns named like the backtest results (`pnl`, `r_multiple`, `balance`), so the two can be compared. A trade with no order row, such as one made by hand, is not counted.

## Data model

```mermaid
erDiagram
    raw_prices ||..o| prices : "cleaned into (no FK)"
    prices ||--o| features : "FK, cascade delete"
    prices ||..o| signals : "same candle (no FK)"
    signals ||--o| orders : "FK + UNIQUE, one order per signal"
    orders ||..o{ deals : "mt5_order (no FK)"
    orders ||..o| v_trades : "view"
    deals ||..o{ v_trades : "view"

    raw_prices {
        text symbol PK
        text timeframe PK
        bigint time PK "Unix seconds, as sent"
        numeric open
        numeric high
        numeric low
        numeric close
        bigint tick_volume
        int spread
        bigint real_volume
        timestamptz fetched_at
    }

    prices {
        text symbol PK
        text timeframe PK
        timestamptz open_time PK "UTC"
        numeric open
        numeric high
        numeric low
        numeric close
        bigint tick_volume
        int spread "in points"
        numeric spread_usd
        timestamptz cleaned_at
    }

    features {
        text symbol PK,FK
        text timeframe PK,FK
        timestamptz open_time PK,FK
        double ema200 "NULL during warm-up"
        double bb_high
        double bb_low
        double volume_sma
        double atr
        double sl_distance
        timestamptz computed_at
    }

    signals {
        text symbol PK
        text timeframe PK
        timestamptz open_time PK
        int breakout_signal
        int trend_signal
        int volume_signal
        int entry_signal "1 buy, -1 sell, 0 none"
        text status "NULL if no trade"
        timestamptz created_at
        timestamptz updated_at
    }

    orders {
        int id PK
        text client_id UK "also the MT5 comment"
        text symbol FK,UK
        text timeframe FK,UK
        timestamptz open_time FK,UK
        text side
        numeric lot
        numeric balance_at_send
        numeric req_price
        numeric sl
        numeric tp
        numeric spread_at_send
        double atr
        double sl_distance
        numeric fill_price "NULL if failed"
        bigint mt5_order UK "NULL if failed"
        int retcode
        text status
        timestamptz sent_at
        numeric latency_sec
    }

    deals {
        bigint ticket PK
        bigint position_id
        bigint mt5_order
        text symbol
        bigint magic
        timestamptz time "UTC"
        text type "buy or sell"
        text entry "in or out"
        text reason "sl, tp, client, expert"
        numeric price
        numeric volume
        numeric profit
        numeric commission
        numeric swap
        text comment "signal id on the entry deal"
    }

    v_trades {
        timestamptz entry_time "view: one closed trade"
        numeric entry_price
        text type
        numeric lot_size
        numeric sl_price
        numeric tp_price
        double sl_distance
        double atr
        numeric spread
        timestamptz exit_time
        numeric exit_price
        text result
        numeric pnl
        double r_multiple
        numeric balance
    }

    executor_heartbeat {
        int id PK "always 1"
        timestamptz beat_at
    }

    schema_migrations {
        text filename PK
        timestamptz applied_at
    }

    quality_checks {
        int id PK
        text run_id
        timestamptz checked_at
        text check_name
        text severity "fail or warn"
        int n_rows
        text detail
    }
```

A signal that needs a trade starts as `pending`. It becomes `expired` if it gets too old, or `sending` while the executor works on it, and then `sent`, `skipped` or `failed`. An order closed by crash recovery has no `retcode` or `latency_sec`, because the broker's answer was lost. `v_trades` is a view over `orders` and `deals`. `executor_heartbeat` holds one row, the time the executor last finished a round. A `schema_migrations` table records which files in `sql/` have already been applied.

## BigQuery warehouse

PostgreSQL stays the database the system runs on. BigQuery holds a copy for analysis, so heavy queries never touch the tables the pipeline and the executor use.

```
PostgreSQL  --load_to_bigquery-->  staging (copy of 7 tables)  -->  mart (star schema views)
```

The dataset `staging` receives `raw_prices`, `prices`, `features`, `signals`, `orders`, `deals` and `quality_checks`. `schema_migrations` and `executor_heartbeat` only matter to the running system and are not copied. The dataset `mart` holds the star schema described below.

| Choice | Why |
|---|---|
| Full refresh: every run replaces each table (`WRITE_TRUNCATE`) | Rerunning never duplicates rows. The tables are a few thousand rows, and the sandbox has no `MERGE`. BigQuery does not enforce primary keys, so loading by appending had doubled the rows in a test |
| The load runs after `signals` | If BigQuery is unreachable, signals are still produced, and the next run reloads everything |
| Column types are set for columns that are still always empty | BigQuery guessed `INTEGER` for two text columns of `quality_checks` |
| The service account can only edit data and run jobs; its key is kept outside the repository and mounted read-only | A leaked key or container gives limited access |

The copy can be up to one run (an hour) behind PostgreSQL: an order or a deal created after the load appears at the next one. Tables are read one after another, so two of them can disagree until then.

### The data mart

```mermaid
erDiagram
    dim_date ||--o{ fact_candle : date_key
    dim_hour ||--o{ fact_candle : hour_key
    dim_date ||--o{ fact_signal_outcome : date_key
    dim_hour ||--o{ fact_signal_outcome : hour_key
    dim_date ||--o{ fact_quality_check : date_key
    dim_hour ||--o{ fact_quality_check : hour_key
    dim_date ||--o{ fact_order : date_key
    dim_hour ||--o{ fact_order : hour_key
    dim_date ||--o{ fact_trade : date_key
    dim_hour ||--o{ fact_trade : hour_key

    dim_date {
        date date_key "UTC day"
        int year
        int month
        string day_name
        int day_of_week "1 = Sunday"
        bool is_weekend
    }
    fact_candle {
        string symbol
        string timeframe
        timestamp open_time
        date date_key
        int hour_key
        numeric open_high_low_close "four columns"
        int tick_volume
        float candle_range
        float atr
        float ema200
        int volatility_level "1 low to 3 high"
        int breakout_signal "1, -1, 0"
        int trend_signal "1, -1, 0"
        int volume_signal "1 or 0"
        int entry_signal "1 buy, -1 sell, 0 none, NULL warm-up"
    }
    fact_signal_outcome {
        string symbol
        string timeframe
        timestamp open_time
        date date_key
        int hour_key
        int direction "1 buy, -1 sell"
        numeric signal_close
        numeric move_1h
        numeric move_4h
        numeric move_24h
    }
    fact_quality_check {
        int quality_check_id
        timestamp checked_at
        date date_key
        int hour_key
        string check_name
        string severity "fail or warn"
        int n_rows
        bool has_problem
    }
    fact_order {
        int order_id
        date date_key "sent"
        int hour_key
        string side
        float req_price
        float fill_price
        float slippage_usd
        float latency_sec
        int delay_after_close_sec
    }
    fact_trade {
        int order_id
        date date_key "exit"
        int hour_key
        string side
        timestamp entry_time
        timestamp exit_time
        string exit_reason
        int holding_minutes
        float pnl
    }
    dim_hour {
        int hour_key "0 to 23, UTC"
        int hour_thai
        string session "Asia, London, New York, Other"
    }
```

One row of `fact_candle` is one candle of one symbol and timeframe. It also carries `spread_usd`. One row of `fact_signal_outcome` is one buy or sell signal. One row of `fact_quality_check` is the result of one check in one pipeline run. One row of `fact_order` is one order the executor sent, and one row of `fact_trade` is one of those trades that has closed. All the facts share the two dimensions.

| Choice | Why |
|---|---|
| `fact_candle` starts from `prices` and uses `LEFT JOIN` | The first 199 candles have no signal while EMA200 warms up. An inner join would drop them |
| Indicators are columns of the fact, not dimensions | They are measurements to average, not labels to group by |
| The three conditions behind `entry_signal` are kept next to it | It shows which one holds an entry back. On 14 December 2026, of 5,080 candles, 642 had a breakout, 1,722 had above-average volume and 419 were entries |
| `volatility_level` splits candles into thirds by ATR; candles without ATR stay NULL | A label to group by. Sorting NULLs in with the rest would have counted them as calm. It is relative to the whole history, so it uses later candles: fine for analysis, not for a trading rule. On 14 December 2026 the share of entry signals was 8.6%, 7.5% and 8.6% from low to high, so no clear relation was found |
| Views instead of tables | The data is small, a view is always as fresh as `staging`, and nothing has to be refreshed |
| Session hours are a simple fixed split in UTC | Asia 0-7, London 8-12, New York 13-20, Other 21-23. Daylight saving is ignored |
| `fact_signal_outcome` is a second fact, not more columns on `fact_candle` | Its grain is a signal, not a candle |
| `LEAD` runs over every candle and the signals are filtered afterwards | `LEAD` counts rows. Filtering first would give the price at the next signal, not the price an hour later |

The SQL is in [`sql/bigquery/`](sql/bigquery/). One question it answers:

```sql
SELECT session,
       COUNT(*) AS candles,
       COUNTIF(entry_signal != 0) AS signals,
       ROUND(100 * COUNTIF(entry_signal != 0) / COUNT(*), 1) AS signal_pct,
       ROUND(AVG(candle_range)) AS avg_range_usd
FROM mart.fact_candle
JOIN mart.dim_hour USING (hour_key)
GROUP BY session
ORDER BY avg_range_usd DESC;
```

| session | candles | signals | signal_pct | avg_range_usd |
|---|---|---|---|---|
| New York | 1,693 | 222 | 13.1 | 509 |
| London | 1,060 | 69 | 6.5 | 403 |
| Other | 633 | 44 | 7.0 | 402 |
| Asia | 1,692 | 84 | 5.0 | 397 |

<sub>Candles from May to 14 December 2026. This counts how often the rules were met, not whether trading them would make money.</sub>

And what the price did in the 24 hours after a signal:

```sql
SELECT IF(direction = 1, 'buy', 'sell') AS side,
       COUNT(move_24h) AS signals,
       ROUND(AVG(move_24h)) AS avg_move_usd,
       ROUND(APPROX_QUANTILES(move_24h, 2)[OFFSET(1)]) AS median_move_usd,
       ROUND(100 * COUNTIF(move_24h > 0) / COUNT(move_24h), 1) AS right_way_pct
FROM mart.fact_signal_outcome
GROUP BY side
ORDER BY side;
```

| side | signals | avg_move_usd | median_move_usd | right_way_pct |
|---|---|---|---|---|
| buy | 172 | 39 | -50 | 49.4 |
| sell | 244 | 350 | -77 | 46.7 |

<sub>Signals from May to 14 December 2026. A positive move means the price went the signalled way. The averages are positive while the medians are negative and less than half went the right way, so a few large moves carry the average. This is not profit: there is no spread, stop-loss or take-profit, and signals close together share most of the same 24 hours.</sub>

And how often each quality check has found a problem:

```sql
SELECT check_name, severity, COUNT(*) AS runs, COUNTIF(has_problem) AS problems
FROM mart.fact_quality_check
GROUP BY check_name, severity
ORDER BY problems DESC, check_name;
```

| check_name | severity | runs | problems |
|---|---|---|---|
| missing_bars | warn | 71 | 4 |
| stale_data | fail | 71 | 3 |
| executor_stale | warn | 28 | 0 |
| high_below_low | fail | 71 | 0 |
| price_not_positive | fail | 71 | 0 |

<sub>All runs from 10 to 14 December 2026. The last problem was on 11 December, while the pipeline was still being built. `executor_stale` has fewer runs because it was added later.</sub>

How well the orders were sent:

```sql
SELECT order_id, side, ROUND(slippage_usd, 2) AS slippage_usd, latency_sec, delay_after_close_sec
FROM mart.fact_order
ORDER BY order_id;
```

| order_id | side | slippage_usd | latency_sec | delay_after_close_sec |
|---|---|---|---|---|
| 17 | sell | -8.62 | 0.16 | 111 |
| 18 | sell | -12.55 | 0.17 | 80 |

<sub>Every order on the demo account as of 14 December 2026. Negative slippage means a better price than asked. Two orders show that the measures work, not how the system performs. The delay is mostly the schedule: the pipeline starts a minute after the candle closes, then the executor picks the signal up.</sub>

#### Daily summary and data health

Two more views are built for reading directly rather than joining:

| View | One row is | Shows |
|---|---|---|
| `daily_summary` | A symbol, timeframe and UTC day | Open, high, low, close, the number of candles, and the change from the previous day's close |
| `data_health` | The whole dataset | How old the newest candle is, candles missing between existing ones, and the row count of each layer |

`SELECT * FROM mart.data_health` on 14 December 2026:

| latest_candle (UTC) | hours_old | missing_candles | raw_rows | price_rows | feature_rows | signal_rows |
|---|---|---|---|---|---|---|
| 2026-12-14 19:00 | 1 | 0 | 5,080 | 5,080 | 5,080 | 4,881 |

`signal_rows` is 199 lower because of the EMA200 warm-up. `missing_candles` only sees gaps between candles that exist, so a pipeline that has stopped shows up in `hours_old`, not there. The first day and today have fewer than 24 candles, and `daily_summary` shows that in `candles`.

#### Checking the mart

A wrong view does not raise an error, it just returns wrong numbers. After every load, `check_mart` counts twelve kinds of problem, and all of them must be 0:

| Check | Catches |
|---|---|
| `row_difference`: rows in `fact_candle` minus rows in `staging.prices` | Candles lost or multiplied by a join |
| `duplicate_rows`: rows minus distinct `symbol`, `timeframe`, `open_time` | The grain is broken |
| `missing_dates`: fact rows with no row in `dim_date` | A dimension that lost rows |
| `missing_hours`: fact rows with no row in `dim_hour` | The same, for hours |
| `outcome_row_difference`: rows in `fact_signal_outcome` minus buy and sell rows in `staging.signals` | Signals lost or multiplied |
| `outcome_duplicate_rows`: rows minus distinct `symbol`, `timeframe`, `open_time` | The grain of the second fact is broken |
| `quality_row_difference`: rows in `fact_quality_check` minus rows in `staging.quality_checks` | Check results lost or multiplied |
| `quality_duplicate_rows`: rows minus distinct `quality_check_id` | The grain of the third fact is broken |
| `quality_missing_dates`: quality rows with no row in `dim_date` | A check run on a day with no candle. `dim_date` is built from candles, so such a day would drop out of charts |
| `order_row_difference`: rows in `fact_order` minus rows in `staging.orders` | Orders lost or multiplied |
| `order_duplicate_rows`: rows minus distinct `order_id` | The grain of `fact_order` is broken |
| `trade_duplicate_rows`: rows minus distinct `order_id` in `fact_trade` | A position closed in parts, which the view does not handle |

It runs after the load, so it raises an alarm and does not block: by the time it fails, the data is already in BigQuery. To see that it can fail, the row count of `staging` was faked as 1 in a test run, and it exited with an error naming `row_difference`.

## Querying the data

Four questions the database can answer, run with `psql` inside the database container on 13 December 2026 (times in UTC).

### Did every candle reach every layer?

![Row counts and time range of each layer](docs/images/query-layers.png)

<details><summary>SQL to copy</summary>

```sql
SELECT 'raw_prices' AS layer, count(*) AS rows,
       to_timestamp(min(time)) AS first_bar, to_timestamp(max(time)) AS last_bar
FROM raw_prices
UNION ALL SELECT 'prices',   count(*), min(open_time), max(open_time) FROM prices
UNION ALL SELECT 'features', count(*), min(open_time), max(open_time) FROM features
UNION ALL SELECT 'signals',  count(*), min(open_time), max(open_time) FROM signals;
```

</details>

`signals` has 199 rows fewer because EMA200 needs 200 candles before it has a value.

### Are any candles missing?

![Query for missing candles returning no rows](docs/images/query-gaps.png)

<details><summary>SQL to copy</summary>

```sql
SELECT previous AS last_candle_before_gap, open_time AS next_candle, open_time - previous AS gap
FROM (
    SELECT open_time,
           lag(open_time) OVER (PARTITION BY symbol, timeframe ORDER BY open_time) AS previous
    FROM prices
) t
WHERE open_time - previous > interval '1 hour'
ORDER BY gap DESC;
```

</details>

No rows: there is no hole in the 5,055 hourly candles.

### How often does the strategy want to trade?

![Buy and sell signals per month](docs/images/query-signals.png)

<details><summary>SQL to copy</summary>

```sql
SELECT date_trunc('month', open_time)::date AS month,
       count(*) AS candles,
       count(*) FILTER (WHERE entry_signal = 1)  AS buy,
       count(*) FILTER (WHERE entry_signal = -1) AS sell,
       round(100.0 * count(*) FILTER (WHERE entry_signal <> 0) / count(*), 1) AS signal_pct
FROM signals
GROUP BY 1
ORDER BY 1;
```

</details>

May starts on the 25th and December stops at the 13th. These are candles that met the rules, not trades: the executor holds one position at a time.

### Has the data been healthy?

![Quality check runs and runs with problems](docs/images/query-quality.png)

<details><summary>SQL to copy</summary>

```sql
SELECT check_name, severity,
       count(*) AS runs,
       count(*) FILTER (WHERE n_rows > 0) AS runs_with_problems
FROM quality_checks
WHERE checked_at >= '2026-12-12'
GROUP BY 1, 2
ORDER BY 1;
```

</details>

Counted from 12 December. Earlier runs were made while the checks were still being written; they stay in the table, including the ones that found 9 missing candles.

## Design decisions

### Reliability

| Decision | Why |
|---|---|
| Keep a raw layer that is never modified | Data can be reprocessed without asking the broker again |
| Data loads are idempotent: primary key on symbol, timeframe and candle time, plus `ON CONFLICT DO NOTHING` | A retry, a rerun or a backfill over existing data never creates duplicates. `quality_checks` is a log and gets new rows on every run |
| Extract fails when the last closed candle has not arrived | Without this the run succeeds with old data and nothing shows it. Failing triggers a retry |
| Cleaned rows are inserted, never updated. To fix data, delete the rows and rebuild them from raw | Deleting a price also deletes its features (`ON DELETE CASCADE`), so they are computed again |
| Schema changes are numbered SQL files applied by `scripts/migrate.py` | The database can be rebuilt the same way on any machine, without wiping data to add a table |
| All timestamps are UTC | An earlier version of the fetch script shifted times to UTC+7. The pipeline now uses one timezone everywhere |

### Data modelling

| Decision | Why |
|---|---|
| `features` has a foreign key to `prices`, but `signals` does not | Features can always be recomputed. Signals are the history of what the system decided, so they must survive when prices are rebuilt. The trade-off: the database cannot reject a signal that has no matching price |
| Prices are `NUMERIC`, computed indicators are `DOUBLE PRECISION` | Prices must be exact as the broker sent them. Indicators should not be rounded to 2 decimals |
| Warm-up values are `NULL`, not `0` | The indicator library returns an ATR of 0 for the first candles. That would mean a stop-loss distance of zero, so those rows are stored as missing |
| Store a signal for every candle after warm-up, including "no trade" | It can always be explained why a candle was or was not traded |
| `tick_volume` is used as volume | `real_volume` from this broker is always 0 |

### Code and infrastructure

| Decision | Why |
|---|---|
| Trading rules live in one function, `apply_rules()` | The backtest and the pipeline cannot drift apart. Indicator math and trading decisions were previously mixed; after separating them, the backtest produced identical results on all 942 trades |
| Signals read from the `features` table instead of recomputing indicators | Each layer builds on the one before it |
| Connection settings come from environment variables | No password in the code, and the same modules run on Windows and inside the container |
| The container only mounts `pipeline/`, `src/` and `config.py`, read-only | The `.env` file, with every password, never enters it |
| Ports are bound to localhost, and the app uses a non-superuser database account | Limited access |

## Data quality checks

| Check | Severity | Catches |
|---|---|---|
| `high_below_low` | fail | A candle whose high is lower than its low |
| `price_not_positive` | fail | Zero or negative prices |
| `stale_data` | fail | The newest candle opened more than 2 hours ago |
| `missing_bars` | warn | Hours with no candle (counts candles, not gaps) |
| `executor_stale` | warn | The executor has not finished a round for 5 minutes. A warning only, so the data pipeline keeps running when nobody is trading |

Every run is saved to `quality_checks`. If a `fail` check finds a problem, the task fails and `features` and `signals` do not run.

## A problem found while building it

The first scheduled runs kept arriving one candle behind. The cause was not the broker or the code: the machine clock was about 70 seconds fast, so a run at minute 1 actually started before the hour had ended. Reading the latest bar and the broker's last tick time every 5 seconds across an hour boundary showed it. Since then, extract fails loudly when the expected candle is missing.

## Trading strategy

A breakout trend-following strategy on 1-hour candles. It buys only when all three agree:

1. The close is **above EMA200** (uptrend)
2. The close **breaks above the upper Bollinger Band** (20, 2)
3. Volume is **above its 20-candle average**

Selling is the mirror image. The stop-loss is 1.8 × ATR and the take-profit is 2.2 × the stop-loss distance. A separate backtest engine (`src/execution/`) simulates it using 1-minute data.

## Run it

Requires Windows with Docker Desktop, Python, a MetaTrader 5 terminal logged in to a demo account, and a Google Cloud project for BigQuery (the free sandbox is enough).

For BigQuery, first:

1. Create the datasets `staging` and `mart` in the same region.
2. Create a service account with the roles **BigQuery Data Editor** and **BigQuery Job User**, and download a JSON key to a folder outside the repository.
3. Set `GOOGLE_APPLICATION_CREDENTIALS` in `.env` to the path of that key. Docker Compose does not start without it.

After the first load into `staging`, run the files in `sql/bigquery/` in order in the BigQuery console to create the mart.

For alerts (optional), create a Discord webhook and set `ALERT_WEBHOOK_URL` in `.env`.

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirement.txt

copy .env.example .env             # then set your own passwords
docker compose up -d --build --wait    # PostgreSQL and Airflow
python -m scripts.migrate          # create the tables
python -m pipeline.backfill        # load history once
```

Start the service that Airflow reads from, and leave it running:

```bash
python -m pipeline.mt5_service
```

Get the Airflow password, open http://127.0.0.1:8080, sign in as `admin` and turn on `btc_data_pipeline`:

```bash
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Then start the executor (see [Order execution](#order-execution)).

For the schedule to keep running, the MetaTrader terminal, `mt5_service` and Docker must stay open, the machine must not sleep, and its clock must be correct.

Run the tests with `python -m pytest`. GitHub Actions runs them on every push and pull request, on Windows because the MetaTrader5 library installs only there. The tests need no database, terminal or Google account: MetaTrader 5, the database reads, BigQuery and the webhook are replaced by fakes. The load test checks that every table is replaced rather than appended, which once doubled the rows.

## Project structure

```
dags/        the Airflow DAG
executor/    sends orders to the demo account
pipeline/    ETL steps, backfill and mt5_service
sql/         Postgres tables, applied in order; bigquery/ holds the mart views
scripts/     migrations, backtest data download and backtest runners
src/         trading strategy, risk sizing and backtest engine
docker/      database initialisation and the Airflow image
tests/       unit tests, using fakes instead of the outside services
notebooks/   backtest analysis
.github/     runs the tests on every push
```

## Tech stack

Python, pandas, SQLAlchemy, PostgreSQL, Apache Airflow, BigQuery, Docker Compose, MetaTrader 5, pytest, GitHub Actions.

## Progress

- [x] Trading strategy and backtest engine
- [x] PostgreSQL with Docker Compose
- [x] Database schema and migrations
- [x] Extract, clean and backfill
- [x] Data quality checks
- [x] Features and signals
- [x] Airflow orchestration
- [x] Order execution on the demo account
- [x] Sync deals back and report profit and loss (`v_trades`)
- [x] Executor heartbeat, checked by the hourly quality step
- [x] CI with GitHub Actions
- [x] Recovery of signals left in `sending`
- [x] Hourly load into BigQuery
- [x] Star schema data mart in BigQuery
- [x] Automatic checks on the data mart after each load
- [x] Price move after each signal in the data mart
- [x] Discord alert when a task fails
- [x] Daily summary and data health views
- [x] Quality check history in the data mart
- [x] Order and trade facts in the data mart

## Known limitations

- Everything depends on one Windows machine. There is no alerting when a run fails.
- The executor stops on an MT5 or database error and is not restarted automatically. A stopped executor only shows as a warning in `quality_checks`, up to an hour later.
- Recovery of a signal left in `sending` looks back 7 days in the MT5 history and assumes only one executor is running. It has been tested with a fake MT5, not against the demo account.
- The duplicate check looks back 7 days in MT5 history.
- Deals are synced only while the executor runs, and only for the last 30 days.
- `v_trades` and `mart.fact_trade` assume a position is closed by a single deal.
- `v_trades` also assumes a contract size of 1. It has no MAE or MFE, unlike the backtest.
- Stop-loss and take-profit are set from the requested price, so slippage changes the real risk slightly.
- The executor assumes a symbol with 2 decimals and the contract size in `config.py`.
- The failure alert is sent by Airflow, so nothing arrives when the machine is off or Airflow is down. Sending has been tried by hand and with a fake webhook in the tests, not yet seen from a real task failure.
- Extract asks for the latest candles, not the ones for its run's time window, so an old run cannot be replayed. Gaps are filled with `backfill`.
- Features and signals that already exist are not recalculated when older history is added, although a longer history changes EMA200.
- The quality checks pass on an empty `prices` table.
- `mt5_service` has no authentication. It listens on localhost only.
- Airflow runs in `standalone` mode with SQLite, which is meant for development.
- The BigQuery sandbox deletes tables and views after 60 days. The load recreates the `staging` tables on its next run; the `mart` views have to be created again by hand.
- The load does not create the mart views. `check_mart` fails if one it reads is missing, but it does not check the values in the columns or the `daily_summary` and `data_health` views. Its unit test covers the pass or fail decision, not the SQL.
- The DAG has no automated test: Airflow does not run on Windows, where CI runs.
- Every run reloads every table in full. Larger data would need an incremental load.
- Features are computed over the whole table on every run. This is fine at a few thousand rows, but would need to be incremental at a larger scale.

## Next steps

- A Linux CI job that imports the DAG.
- dbt for the transformations and data tests.

## License

[MIT](LICENSE)

## Disclaimer

A learning project that uses a demo account only. It is not financial advice.
