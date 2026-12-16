# BTC Trading Data Platform

[![tests](https://github.com/Witchaya-Dithiphan/btc-trading-data-platform/actions/workflows/test.yml/badge.svg?branch=main)](https://github.com/Witchaya-Dithiphan/btc-trading-data-platform/actions/workflows/test.yml)
![Python 3.11](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Apache Airflow 3.4.1](https://img.shields.io/badge/Airflow-3.4.1-017CEE?logo=apacheairflow&logoColor=white)
![PostgreSQL 19](https://img.shields.io/badge/PostgreSQL-19-4169E1?logo=postgresql&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-sandbox-669DF6?logo=googlebigquery&logoColor=white)

An hourly data pipeline for Bitcoin prices. Airflow pulls BTCUSD 1-hour candles from MetaTrader 5 into PostgreSQL, checks their quality, computes features and trading signals, and loads everything into a star schema in BigQuery. A separate process sends the signals as orders to a demo account and records what the broker actually did.

| 5,082 | 0 | 61 | 37 |
|:---:|:---:|:---:|:---:|
| hourly candles since May 2026 | missing candles | quality runs since 12 December, no problems | automated tests |

<sub>As of 15 December 2026. Runs on one Windows machine with a demo account.</sub>

[Dashboard](#dashboard) · [Architecture](#architecture) · [Pipeline](#the-hourly-pipeline) · [Data model](#data-model) · [Order execution](#order-execution) · [Run it](#run-it) · [Limitations](#known-limitations)

## Dashboard

Built in Data Studio on the `mart` views, captured on 15 December 2026. The report is private.

**Data health:** can the data be trusted right now, when do the rules fire, and which checks have found problems?

![Dashboard: data age, missing candles and candle count, the daily BTCUSD close, signal rate by session and by weekday, and quality check runs](docs/images/dashboard.png)

**Signals vs baseline:** does a signal pick a better moment than any candle? In the data so far it does not. This measures price direction only, not profit.

<details><summary>Screenshot</summary>

![Signals vs baseline: share of signals followed by a move the signalled way compared with all candles, how often each entry condition holds, the move after a signal, and the 24-hour results by session and volatility](docs/images/dashboard-signals.png)

</details>

## Architecture

![Architecture: MetaTrader 5 feeds an hourly Airflow flow from raw_prices to signals, an executor sends orders to a demo account, and PostgreSQL tables load into a BigQuery star schema used by checks and a dashboard](docs/images/architecture.png)

<details><summary>Mermaid source</summary>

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
    S -->|pending| EX[executor]
    EX <-->|orders,<br/>deals| MT5
    EX --> O[(orders, deals)]
    S -->|load| BQ[(BigQuery<br/>staging)]
    O -->|load| BQ
    BQ --> M[mart<br/>star schema]
    M --> CM{mart<br/>checks}
    M --> DB[dashboard]
```

</details>

PostgreSQL is what the system runs on. BigQuery holds a copy for analysis, so heavy queries never touch the tables the pipeline and the executor use.

The MetaTrader 5 Python library works only on Windows, while Airflow runs in a Linux container. A small read-only HTTP service on the host hands the candles to the pipeline.

## The hourly pipeline

`btc_data_pipeline` runs at minute 1 of every hour:

| Task | Writes | What it does |
|---|---|---|
| `extract` | `raw_prices` | Loads closed candles exactly as the broker sends them |
| `clean` | `prices` | Converts to UTC timestamps and the spread to US dollars |
| `quality` | `quality_checks` | Stops the run if the data cannot be trusted |
| `features` | `features` | EMA200, Bollinger Bands, average volume, ATR |
| `signals` | `signals` | Buy, sell or nothing for each candle |
| `load_to_bigquery` | `staging` | Replaces seven tables in BigQuery |
| `check_mart` | nothing | Fails the run if the mart no longer matches `staging` |

![Airflow overview of btc_data_pipeline: every task green, 0 failed runs](docs/images/airflow.png)

<sub>24 hours without a failed task or run. `load_to_bigquery` and `check_mart` appear only in the later runs because they were added during that time.</sub>

Each task runs one module in `pipeline/` that can also be run by hand.

### Failure alerts

When a task has used up its retries, Airflow calls [`pipeline/alert.py`](pipeline/alert.py), which posts one message to a Discord channel through a webhook:

```
FAILED: btc_data_pipeline.quality run scheduled__2026-12-15T01:01:00+00:00
```

`quality` and `check_mart` have no retries, so their alert is sent on the first failure. The webhook only sends; it is not a bot and takes no commands.

To turn it on, set `ALERT_WEBHOOK_URL` in `.env` (without it nothing is sent), then send a test message:

```bash
python -c "from pipeline.alert import send; send('test')"
```

The URL is a secret, so a failed send logs only the error type and status code. [`tests/test_alert.py`](tests/test_alert.py) covers this with a fake webhook.

### Reliability

| Decision | Why |
|---|---|
| Raw data is never modified | Prices and features can be rebuilt without asking the broker again |
| Loads are idempotent (primary key and `ON CONFLICT DO NOTHING`; full replace in BigQuery) | A retry or backfill never duplicates rows. Appending to BigQuery had doubled them in a test |
| `extract` fails when the last closed candle is missing | Otherwise the run succeeds with old data and nothing shows it |
| `load_to_bigquery` runs after `signals` | If BigQuery is down, signals are still produced and the next run reloads everything |
| No retries for `quality` and `check_mart` | Checking the same bad data again gives the same result |
| All timestamps are UTC | An earlier script shifted times to UTC+7 |

### Data quality

| Check | Severity | Catches |
|---|---|---|
| `high_below_low` | fail | A high lower than the low |
| `price_not_positive` | fail | Zero or negative prices |
| `stale_data` | fail | The newest candle opened more than 2 hours ago |
| `missing_bars` | warn | Hours with no candle |
| `executor_stale` | warn | The executor has been quiet for 5 minutes |

A wrong view raises no error, it just returns wrong numbers. So after each load `check_mart` runs 13 checks that must all be 0: rows lost or multiplied between `staging` and `mart`, a broken grain, facts with no dimension row, and signals that differ between two views.

### A problem found while building it

The first scheduled runs kept arriving one candle behind. The cause was not the broker or the code: the machine clock was about 70 seconds fast, so the run at minute 1 started before the hour had ended. Since then `extract` fails loudly when the expected candle is missing.

### Loading BigQuery at a larger scale

**Today:** every run replaces each `staging` table. The tables hold a few thousand rows, the code is one loop, a rerun gives the same result, and the [sandbox](https://cloud.google.com/bigquery/docs/sandbox) has no `MERGE`.

**The limit:** every run reads and sends every row, so run time grows with history. [Batch loads are free](https://cloud.google.com/bigquery/pricing) on the shared slot pool, so the reason to change is run time, not load fees. The signal to change is `load_to_bigquery` getting close to its 1 minute timeout.

**Plan (not built):**

1. Enable billing and remove the default expiration. In the sandbox, a partition expires 60 days after its own date, so partitioning by candle time would drop older history.
2. Partition the candle tables by month, so queries and merges can skip old months.
3. Add a change timestamp in PostgreSQL. "Newer than the last candle" is not enough: a backfill adds old candles, and the executor updates old `signals` and `orders`.
4. Load only the changed rows into a temporary table, then `MERGE` it into the target on the primary key. A rerun then updates the same rows instead of adding copies.

## Data model

In PostgreSQL:

![PostgreSQL data model: every table and the v_trades view with their columns, keys and relationships](docs/images/data-model-postgres.png)

<details><summary>Mermaid source</summary>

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

</details>

A signal that needs a trade starts as `pending`. It becomes `expired` if it gets too old, or `sending` while the executor works on it, and then `sent`, `skipped` or `failed`. An order closed by crash recovery has no `retcode` or `latency_sec`, because the broker's answer was lost. `v_trades` is a view over `orders` and `deals`. `executor_heartbeat` holds one row, the time the executor last finished a round. A `schema_migrations` table records which files in `sql/` have already been applied.

`signals` has no foreign key to `prices` on purpose: it is the history of what the system decided, so it must survive when prices are rebuilt. Prices are `NUMERIC` to stay exactly as the broker sent them, and warm-up indicator values are `NULL`, not `0`.

In BigQuery, the `mart` dataset is a star schema built from views:

![BigQuery star schema: five fact views joined to dim_date and dim_hour, with every column](docs/images/data-model-mart.png)

<details><summary>Mermaid source</summary>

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
        float spread_usd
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
        string symbol
        string timeframe
        timestamp open_time
        date date_key "sent"
        int hour_key
        string side
        numeric lot
        string status
        float req_price
        float fill_price
        float slippage_usd
        float latency_sec
        int delay_after_close_sec
    }
    fact_trade {
        int order_id
        string symbol
        string timeframe
        date date_key "exit"
        int hour_key
        string side
        timestamp entry_time
        numeric entry_price
        timestamp exit_time
        numeric exit_price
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

</details>

| Fact | One row is | Main measures |
|---|---|---|
| `fact_candle` | a candle | OHLC, volume, ATR, EMA200, volatility level, entry conditions |
| `fact_signal_outcome` | a buy or sell signal | price move after 1, 4 and 24 hours |
| `fact_quality_check` | one check in one run | rows with a problem |
| `fact_order` | an order sent | slippage, latency |
| `fact_trade` | a closed trade | profit, holding time, exit reason |

`fact_candle` uses a `LEFT JOIN` from `prices`, so the 199 warm-up candles are not dropped. `LEAD` runs over every candle before signals are filtered, so "1 hour later" does not become "the next signal". The SQL is in [`sql/bigquery/`](sql/bigquery/), with more views for the dashboard.

## Order execution

`executor/executor.py` checks `signals` every 10 seconds. It is not an Airflow task, because a retried task could send the same order twice.

| Rule | Why |
|---|---|
| Dry run unless started with `--send` | A mistyped command cannot place an order |
| Stops if the account is not a demo account | It must never touch real money |
| Signals expire after 15 minutes | The price they were based on has passed |
| A signal is claimed with `UPDATE ... WHERE status = 'pending'` | Two executors cannot both take it |
| The order comment is the signal id, searched in the MT5 history before sending | No second order, even if the database lost the record |
| The order is written to the database before sending | A crash still leaves a record |
| No answer from the broker: stop, and resolve it from the MT5 history next time | An order that may have gone out is never sent again |

Tested on the demo account with a signal set by hand:

| Run | Result |
|---|---|
| Algo Trading off | `failed`, broker code stored on the order |
| Algo Trading on | Filled with stop-loss and take-profit, 0.17 s to answer |
| Same candle again, database row deleted | No second order: found in the MT5 history |

![MT5 history row: BUY 0.01 BTCUSD with stop-loss, take-profit and comment BTCUSD-H1-1797177600](docs/images/mt5-history.png)

Deals are copied back to the database, and the `v_trades` view turns them into one row per closed trade with its profit and loss.

## Trading strategy

A trend-following breakout on 1-hour candles. It buys when the close is above EMA200, breaks above the upper Bollinger Band (20, 2), and volume is above its 20-candle average. Selling is the mirror image. The stop-loss is 1.8 × ATR and the take-profit 2.2 × that distance.

The backtest and the pipeline share one function, `apply_rules()`, so they cannot drift apart.

## Run it

Needs Windows, Docker Desktop, Python, a MetaTrader 5 terminal logged in to a demo account, and a Google Cloud project (the free BigQuery sandbox is enough).

In Google Cloud, create the datasets `staging` and `mart` in the same region, and a service account with **BigQuery Data Editor** and **BigQuery Job User**. Keep its JSON key outside the repository.

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirement.txt

copy .env.example .env    # set passwords and the path to the key
docker compose up -d --build --wait
python -m scripts.migrate
python -m pipeline.backfill
python -m pipeline.mt5_service    # leave it running
```

Get the Airflow password, sign in as `admin` at http://127.0.0.1:8080 and turn on `btc_data_pipeline`:

```bash
docker compose exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

After the first load, run the files in `sql/bigquery/` in order in the BigQuery console. Then start the executor in another terminal:

```bash
python -m executor.executor          # dry run
python -m executor.executor --send   # demo account, needs Algo Trading on
```

Tests: `python -m pytest`. They use fakes for MetaTrader 5, the database, BigQuery and the webhook, and GitHub Actions runs them on every push.

## Project structure

```
dags/        the Airflow DAG
pipeline/    ETL steps, backfill, checks and mt5_service
executor/    sends orders to the demo account
sql/         PostgreSQL tables; bigquery/ holds the mart views
src/         trading strategy, risk sizing and backtest engine
scripts/     migrations and backtest runners
docker/      database setup and the Airflow image
tests/       unit tests
notebooks/   backtest analysis
```

## Known limitations

- Everything depends on one Windows machine, which must stay awake with a correct clock. Airflow runs in `standalone` mode, meant for development.
- The executor is not restarted after an error, and only shows as a warning in the next quality run.
- The executor looks back 7 days in the MT5 history, syncs only the last 30 days of deals, and assumes one instance and one deal per close. Crash recovery was tested with a fake MT5 only.
- Every run reloads and recomputes whole tables. This is fine for thousands of rows, not for much more.
- Adding older history does not recalculate existing features and signals.
- The quality checks pass on an empty `prices` table.
- The BigQuery sandbox deletes tables and views after 60 days. The mart views must then be recreated by hand.
- `check_mart` does not check column values, or the `daily_summary` and `data_health` views.
- The dashboard was built by hand; its layout is not in this repository.
- The DAG has no automated test, because Airflow does not run on Windows, where CI runs.
- `mt5_service` has no authentication and listens on localhost only.

## Next steps

- A Linux CI job that imports the DAG.
- dbt for transformations and data tests.

## License

[MIT](LICENSE). A learning project that uses a demo account only; not financial advice.
