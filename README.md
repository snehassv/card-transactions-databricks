# Card Transactions Data Quality Pipeline on Databricks

## The problem

Bad rows make finance reports wrong. One amount sent in cents instead of dollars turns a $45.99 purchase into $4,599. A duplicate transaction counts the same money twice. This project builds a bronze, silver and gold Delta Lake pipeline with PySpark on Databricks. Silver-layer checks catch bad rows and move them to a quarantine table before they reach reports, and every check is **measured** against a known answer key.

## Architecture

```mermaid
flowchart LR
    G[01_generate_data<br/>synthetic card company] -->|JSON files| L[(Landing Volume)]
    G -->|hidden| AK[(answer_key)]
    L --> B[02_bronze<br/>bronze_transactions<br/>all strings + metadata]
    B --> S{03_silver<br/>checks}
    M[(merchants)] --> S
    S -->|good rows| SV[(silver_transactions)]
    S -->|bad rows + reason| Q[(quarantine_transactions)]
    SV --> GD[(gold: daily spend by<br/>category and region)]
    AK -.grades.-> Q
```

| Layer | Table | What it holds |
|---|---|---|
| Landing | `/Volumes/workspace/card_txn/landing/transactions` | JSON files, as a card company would send them |
| Bronze | `bronze_transactions` | Every row exactly as it arrived, read as text, plus `_source_file` and `_ingested_at` |
| Silver | `silver_transactions` | Rows that passed every check, with real types (`DECIMAL(12,2)`, `TIMESTAMP`), merchant category and region |
| Silver | `quarantine_transactions` | Rows that failed a check, kept unchanged, with `dq_reason` and `_quarantined_at` |
| Gold | `gold_daily_spend` | Daily spend by merchant category and region. Grain: one row per day + category + region (30 × 6 × 4 = 720 rows) |

## The data

A PySpark generator creates 500 merchants and 1,000,000 card transactions for November 2026. Values come from hashes instead of random numbers, so every run produces **the same data**, and the results below can be reproduced exactly.

The generator injects 4 known problems on purpose, each row getting at most one, and records them in a hidden `answer_key` table:

| Problem | Rows injected |
|---|---:|
| Duplicate transaction IDs (one extra copy each) | 4,975 |
| Amount sent in cents instead of dollars | 2,955 |
| Unknown merchant (not in the merchants table) | 4,027 |
| Null customer ID | 2,015 |

Landing files: **1,004,975 rows** (1,000,000 + 4,975 duplicate copies).

## Design choices

- **Bronze reads every column as string.** Without a schema, Spark guesses `amount` as `double` (inexact for money) and `txn_ts` as string. Reading as text means bronze never loses or changes a value.
- **Money is `DECIMAL(12,2)`, never `double`.**
- **`try_cast` instead of `cast`** in silver, so one bad value goes to quarantine instead of failing the whole job.
- **Quarantine, don't delete.** Bad rows are kept with a reason, so they can be reviewed and re-processed (for example, when a late-arriving merchant is added).
- **Reconciliation check:** the job fails if `bronze rows != silver rows + quarantine rows`.
- **Cents check uses the median** amount per merchant category (`amount > 10 × median`). The median is not pulled up by the bad rows the way an average would be.
- **Gold checks its own grain:** the job fails unless gold has exactly 720 rows and 30 distinct dates. This check found a real bug: transaction timestamps only covered about 12 days, which has since been fixed.

## Results

Reconciliation: `bronze = 1,004,975`, `silver = 991,019`, `quarantine = 13,956`, **balanced**.

Each check graded against the answer key:

| Check | Injected | Caught | Missed | False alarms |
|---|---:|---:|---:|---:|
| Duplicate transaction ID | 4,975 | 4,975 | 0 | 0 |
| Null customer ID | 2,015 | 2,015 | 0 | 0 |
| Unknown merchant | 4,027 | 4,027 | 0 | 0 |
| Amount in cents | 2,955 | 2,939 | **16** | 0 |

The cents check caught **99.46%** of the bad rows (recall) with **no false alarms** (100% precision).

**The 16 missed rows:** 14 electronics and 2 grocery purchases whose cents value still looked like a normal price. For example, a $35.25 electronics purchase arrived as $3,525.00, which is a believable laptop price. These rows reached silver and add **$96,188.40** of spend that never happened.

### Impact on gold: what would finance see?

Total November spend, computed 3 ways:

| Version | Total spend | vs. truth |
|---|---:|---:|
| **Truth** (one copy per transaction, cents fixed using the answer key) | $326,025,611.33 | n/a |
| **No checks** (bronze straight into gold) | $421,233,253.09 | **+$95.2M (+29.2%)** |
| **This pipeline** (gold built from silver) | $323,205,008.25 | −$2.8M (−0.87%) |

- **Only 0.3% of rows were sent in cents, but without checks they make total spend 29% too high.** One cents row counts as much as 100 normal rows. Every category was inflated by 28–32%.
- The pipeline's −0.87% is **known and explained**: those rows wait in quarantine with a reason (unknown merchants, null customers, caught cents rows). Only the 16 missed cents rows ($96,188.40, 0.03% of spend) are actually wrong.

## How to run

1. Sign up for [Databricks Free Edition](https://login.databricks.com/?dbx_source=docs&intent=CE_SIGN_UP).
2. In Databricks: **Workspace → Create → Git folder**, and clone this repo.
3. Run the notebooks in order: `01_generate_data`, `02_bronze`, `03_silver`, `04_gold`.

Everything uses the `workspace.card_txn` schema and serverless compute. No cloud costs.

## What I'd do next

- **Catch the remaining cents errors with more signals than amount alone.** An amount-only rule cannot tell a $3,525 laptop from a $35.25 accessory sent in cents. Better signals: each customer's usual spend, each merchant's usual price range, or asking the source to send an explicit currency unit field.
- **Re-process quarantine:** a job that re-checks quarantined unknown-merchant rows after the merchants table is updated.
- **Incremental loads** with Auto Loader instead of full overwrites.
- **Flag conflicting duplicates** (same ID, different amount) for human review instead of keeping the first copy.
