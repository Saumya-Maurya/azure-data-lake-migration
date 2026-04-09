<<<<<<< HEAD
# Azure Data Lake Migration Pipeline

A production-pattern PySpark pipeline that migrates relational data from an
Oracle/PostgreSQL source to Azure Data Lake Gen2 with Delta Lake, implementing
SCD Type 2 history tracking, data quality validation, and storage optimization.

---

## Architecture

```
┌─────────────────────────┐
│  PostgreSQL (source)    │   Simulates Oracle on-premise
│  • customers  (1K rows) │
│  • accounts  (2.5K rows)│
│  • transactions (50K)   │
└──────────┬──────────────┘
           │  JDBC (parallel partitioned read)
           ▼
┌─────────────────────────┐
│  Data Quality Checks    │   Fail fast before any write
│  • Row count            │
│  • Null rate per column │
│  • Duplicate PK check   │
│  • Schema drift detect  │
└──────────┬──────────────┘
           │
           ▼
┌─────────────────────────┐
│  SCD Type 2 Transform   │   Core business logic
│  • SHA-256 record hash  │
│  • Expire changed rows  │
│  • Insert new versions  │
│  • Preserve full history│
└──────────┬──────────────┘
           │
           ▼
┌─────────────────────────┐
│  Delta Lake (target)    │   Azure Data Lake Gen2 pattern
│  • ZSTD compression     │   40% storage reduction
│  • OPTIMIZE + ZORDER    │   Fast query performance
│  • VACUUM (7-day retain)│
│  • Time travel support  │
└─────────────────────────┘
```

## Key Results

| Metric | Value |
|---|---|
| Data volume | 50K+ rows across 3 tables |
| Full load time | ~4 minutes |
| Incremental load time | ~45 seconds |
| Storage savings | ~40% vs raw CSV (ZSTD compression) |
| History preserved | Full SCD Type 2 across all schema versions |
| Data quality | 4 automated checks before every load |

## Tech Stack

| Layer | Technology |
|---|---|
| Processing | Apache Spark 3.4 + PySpark |
| Storage format | Delta Lake 2.4 |
| Source database | PostgreSQL 15 (simulates Oracle) |
| Compression | ZSTD |
| Orchestration | Docker Compose |
| Testing | pytest |

---

## Getting Started

### Prerequisites
- Docker Desktop (4 GB RAM)
- Ports 5432, 4040, 8080 free

### Run (4 commands)

```bash
git clone https://github.com/Saumya-Maurya/azure-data-lake-migration
cd azure-data-lake-migration
make up          # start PostgreSQL + Spark, seed 50K rows
make full        # run full load pipeline
```

### Incremental load (simulates day-2 run)

```bash
make incremental
```

### Run a single table

```bash
make table TABLE=customers
```

### Run tests

```bash
make test
```

---

## SCD Type 2 — How It Works

SCD Type 2 (Slowly Changing Dimension Type 2) keeps full history of every
change to a row. Nothing is ever deleted.

**Example — customer changes tier from standard → gold:**

```
BEFORE migration run:
customer_id | tier     | is_current | effective_start | effective_end
1           | standard | true       | 2023-01-01      | NULL

AFTER migration run (tier changed in source):
customer_id | tier     | is_current | effective_start | effective_end
1           | standard | false      | 2023-01-01      | 2024-03-15  ← expired
1           | gold     | true       | 2024-03-15      | NULL        ← new current
```

**Query current state:**
```sql
SELECT * FROM delta.`/delta-lake/customers` WHERE is_current = true;
```

**Query historical state (time travel):**
```sql
SELECT * FROM delta.`/delta-lake/customers`
VERSION AS OF 3;  -- Delta Lake version number
```

**How the hash works:**
Each row gets a SHA-256 hash of all tracked columns. If the hash changes
between runs, the row has changed and needs a new version.

---

## Project Structure

```
azure-data-lake-migration/
├── docker-compose.yml
├── Makefile
├── requirements.txt
│
├── src/
│   ├── pipeline.py                    # Main orchestrator
│   ├── config/
│   │   ├── pipeline_config.yaml       # All settings in one place
│   │   └── config_loader.py
│   ├── extract/
│   │   └── source_extractor.py        # JDBC parallel reads
│   ├── transform/
│   │   ├── scd_processor.py           # SCD Type 1 & 2 logic
│   │   └── data_quality.py            # Quality checks
│   ├── load/
│   │   └── delta_writer.py            # OPTIMIZE, VACUUM, stats
│   └── utils/
│       └── spark_session.py
│
├── scripts/
│   ├── init_source_db.sql             # Source schema
│   └── seed_data.sql                  # 50K row dataset
│
└── tests/
    └── test_scd_processor.py          # SCD unit tests
```

---

## Configuration

All settings in `src/config/pipeline_config.yaml`. Key parameters:

| Parameter | Default | Description |
|---|---|---|
| `delta_lake.compression` | `zstd` | Parquet compression codec |
| `delta_lake.vacuum_retain_hours` | `168` | 7-day file retention |
| `source.num_partitions` | `4` | Parallel JDBC read threads |
| `source.fetch_size` | `10000` | Rows per JDBC fetch |
| `data_quality.null_threshold_pct` | `5.0` | Max allowed null % |

---

## License

MIT
=======
# azure-data-lake-migration
>>>>>>> 8efa844b148cdfed4c87e16abd44cb6369ddc62c
