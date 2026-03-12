# Bookings Pipeline and Analysis

### Assumptions
- data is dropping as CSV into blob at non real time intervals
- if this was a stream of data I would recommend structured streaming instead of auto load.

## Architecture
DLT pipeline with medallion architecture across three Unity Catalog catalogs.
1. Bronze for raw data landing - for simplicity I also read from a Volume in Bronze
2. Silver for cleaned, deduped, and standardized data, no PII masking
3. Gold for analytics ready datasets and some basic dimensions


```
┌─────────────────────────────────────────────────────────────────────────┐
│  SOURCE                                                                  │
│  /Volumes/bronze/event_stream/bookings/*.csv                            │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                              BRONZE                                      │
│  ┌─────────────────────────────────────────────────────────────────┐    │
│  │  bookings_raw (Auto Loader)                                      │    │
│  │  Raw CSV ingestion with schema inference                         │    │
│  └─────────────────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                              SILVER                                      │
│  ┌──────────────────────────────────┐  ┌────────────────────────────┐   │
│  │  bookings_cleaned                │  │  bookings_quarantine       │   │
│  │  • Standardization               │  │  • Rejected records        │   │
│  │  • Deduplication                 │  │  • Missing email/booking#  │   │
│  │  • DLT expectations              │  └────────────────────────────┘   │
│  │  • customer_key (SHA256 email)   │                                   │
│  └──────────────────────────────────┘                                   │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│                               GOLD                                       │
│  ┌────────────────────┐      ┌──────────────────────────────────────┐   │
│  │  CUSTOMERS SCHEMA  │      │  BOOKINGS SCHEMA                     │   │
│  │  ┌──────────────┐  │      │  ┌──────────────┐ ┌───────────────┐  │   │
│  │  │dim_customers │  │◄────►│  │ fct_bookings │ │   anomalies   │  │   │
│  │  │  (PII here)  │  │      │  └──────────────┘ └───────────────┘  │   │
│  │  └──────────────┘  │      │  ┌──────────────────────────────────┐│   │
│  └────────────────────┘      │  │  fct_bookings_by_state           ││   │
│                              │  │  fct_bookings_monthly            ││   │
│                              │  │  fct_departure_seasonality       ││   │
│                              │  └──────────────────────────────────┘│   │
│                              └──────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────────┘
```

## Repo Structure
```
cruise-analytics/
├── data/                                        # Sample outputs (10 rows each)
├── explorations/
├── transformations/
└── README.md
```

### Notebooks
- [raw_data_analysis](explorations/raw_data_analysis) — EDA
- [sample_data_export](explorations/sample_data_export) — Export script for samples

### Pipeline
- [bookings_pipeline.py](transformations/bookings_pipeline.py) — DLT pipeline definition




## Key Decisions

**Data Model**
- PII isolated in `gold.customers.dim_customers`; fact tables use hashed `customer_key` (SHA256 of email)
- Email required, phone optional with `phone_is_valid` flag
- Quarantine table captures rejected records for upstream feedback

**Quality Enforcement**
- `expect_all_or_drop`: booking number, email required
- `expect_all` (warn): email format, date sequence, phone format
- Anomaly detection via z-score on `days_before_departure`

**Incremental Ingestion**
- DLT Spark Auto Loader for incremental file processing as they drop
- Dedupe by booking id as backup to watermarking
- Schema inference with evolution support

**Gold Layer**
- `dim_customers`: deduplicated profiles with loyalty/recency segments
- `fct_bookings`: grain = one row per booking, no PII
- Aggregates: by state, monthly trends, departure seasonality
- `anomalies`: flagged records for investigation


## Potential Next Steps or Upgrades
- Environment templatization - for DLT pipelines you can use parameterized configurations and land it in test catalogs/schemas/tables - production pipeline would be managed in Git repo main branch or something similar.
- If this data was actually a stream of bookings from Event Hub, then that would change the approach. This assumes that the files will be dropping as CSVs in blob storage.
- Basic anomalies weren't present in the data - we could get into more detailed anomaly detection if we got more data on the cruises.


