# BTC Data Pipeline

An hourly ETL pipeline for Bitcoin price data. Apache Airflow pulls BTCUSD 1-hour candles from MetaTrader 5, keeps the raw data, cleans it, checks its quality, computes features and produces trading signals, all stored in PostgreSQL.

> **Status: in progress.** The data pipeline is scheduled with Airflow on a single Windows machine. Order execution on a demo account is designed but not built yet. See [Progress](#progress).

## Architecture

```mermaid
flowchart LR
    MT5[MetaTrader 5<br/>demo account] --> SVC[mt5_service<br/>read-only HTTP, Windows]
    SVC -->|extract| RAW[(raw_prices)]
    RAW -->|clean| P[(prices)]
    P --> Q{quality<br/>checks}
    Q --> QC[(quality_checks)]
    Q -->|pass| F[(features)]
    F --> S[(signals)]
    S -.-> EX[executor]
    EX -.->|orders| MT5
    MT5 -.->|sync results| D[(deals)]

    classDef planned stroke-dasharray: 5 5
    class EX,D planned
```

Dashed parts are planned.

The MetaTrader 5 Python library only works on Windows, while Airflow runs in a Linux container. A small HTTP service on the Windows host reads the candles and hands them to the pipeline. It cannot place orders.

```mermaid
flowchart LR
    subgraph WIN[Windows host]
        MT5[MetaTrader 5] --- SVC[mt5_service :8000]
    end
    subgraph DOCKER[Docker Compose]
        AF[airflow] --> DB[(data-db<br/>PostgreSQL)]
    end
    AF -->|host.docker.internal| SVC
```

## The hourly DAG

`btc_data_pipeline` runs at minute 1 of every hour:

```
extract -> clean -> quality -> features -> signals
```

| Task | Script | Reads | Writes | What it does |
|---|---|---|---|---|
| extract | `pipeline/extract_mt5.py` | `mt5_service` | `raw_prices` | Loads the latest closed candles exactly as the broker sends them |
| clean | `pipeline/clean.py` | `raw_prices` | `prices` | Converts Unix time to UTC timestamps and the spread to US dollars |
| quality | `pipeline/quality.py` | `prices` | `quality_checks` | Validates the data and stops the run if it cannot be trusted |
| features | `pipeline/features.py` | `prices` | `features` | Computes EMA200, Bollinger Bands, average volume and ATR |
| signals | `pipeline/signals.py` | `features`, `prices` | `signals` | Decides buy, sell or nothing for each candle |

Every task runs one module with the same command you can run by hand, so the logic is not tied to Airflow. `pipeline/backfill.py` is run manually to load history or to fill a gap after the machine was off.

| Setting | Value | Why |
|---|---|---|
| `catchup` | `False` | Extract only fetches the latest candles, so rerunning missed hours would recover nothing |
| `max_active_runs` | 1 | Two runs never work on the same tables at once |
| `retries` | 4, 30 seconds apart | Gives a late candle or a busy terminal another chance. Anything slower is picked up by the next hourly run |
| `retries` on `quality` | 0 | Checking the same bad data again gives the same result |
| `execution_timeout` | 1 minute | A hung request must not block the following hours |

## Data model

```mermaid
erDiagram
    raw_prices ||..o| prices : "cleaned into (no FK)"
    prices ||--o| features : "FK, cascade delete"
    prices ||..o| signals : "same candle (no FK)"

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
        text status "pending, or NULL if no trade"
        timestamptz created_at
        timestamptz updated_at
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

A `schema_migrations` table records which files in `sql/` have already been applied.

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

Every run is saved to `quality_checks`. If a `fail` check finds a problem, the task fails and `features` and `signals` do not run.

## A problem found while building it

The first scheduled runs kept arriving one candle behind. The cause was not the broker or the code: the machine clock was about 70 seconds fast, so a run at minute 1 actually started before the hour had ended. Reading the latest bar and the broker's last tick time every 5 seconds across an hour boundary showed it. Since then, extract fails loudly when the expected candle is missing.

## Trading strategy

A breakout trend-following strategy on 1-hour candles. It buys only when all three agree:

1. The close is **above EMA200** (uptrend)
2. The close **breaks above the upper Bollinger Band** (20, 2)
3. Volume is **above its 20-candle average**

Selling is the mirror image. The stop-loss is 1.8 × ATR and the take-profit is 2.2 × the stop-loss distance. A separate backtest engine (`src/execution/`) simulates it using 1-minute data.

## Planned: order execution

Not built yet. This is the design.

- **A separate executor sends the orders, not Airflow.** A retried Airflow task could send the same order twice. The `signals` table is the contract: the pipeline writes `pending` signals and the executor picks them up.
- **Old signals expire.** The executor must not trade on signals whose price has already passed, including the `pending` rows created from history.
- **Orders and results are stored separately.** `orders` is what the system asked for; `deals` is what the broker actually did, synced back for profit and loss queries.

## Run it

Requires Windows with Docker Desktop, Python, and a MetaTrader 5 terminal logged in to a demo account.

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

For the schedule to keep running, the MetaTrader terminal, `mt5_service` and Docker must stay open, the machine must not sleep, and its clock must be correct.

Run the tests with `python -m pytest`.

## Project structure

```
dags/        the Airflow DAG
pipeline/    ETL steps, backfill and mt5_service
sql/         table definitions, applied in order
scripts/     migrations and backtest runners
src/         trading strategy, risk sizing and backtest engine
docker/      database initialisation and the Airflow image
tests/       unit tests
```

## Tech stack

Python, pandas, SQLAlchemy, PostgreSQL, Apache Airflow, Docker Compose, MetaTrader 5.

## Progress

- [x] Trading strategy and backtest engine
- [x] PostgreSQL with Docker Compose
- [x] Database schema and migrations
- [x] Extract, clean and backfill
- [x] Data quality checks
- [x] Features and signals
- [x] Airflow orchestration
- [ ] Order execution on the demo account
- [ ] More tests and CI (trading rules and the late-candle check are tested today)

## Known limitations

- Everything depends on one Windows machine. There is no alerting when a run fails.
- Extract asks for the latest candles, not the ones for its run's time window, so an old run cannot be replayed. Gaps are filled with `backfill`.
- Features and signals that already exist are not recalculated when older history is added, although a longer history changes EMA200.
- The quality checks pass on an empty `prices` table.
- `mt5_service` has no authentication. It listens on localhost only.
- Airflow runs in `standalone` mode with SQLite, which is meant for development.
- Features are computed over the whole table on every run. This is fine at a few thousand rows, but would need to be incremental at a larger scale.

## Disclaimer

A learning project that uses a demo account only. It is not financial advice.
