# NorthStar Retail Lakehouse: High-Level Design (v1 DRAFT)

> **Status:** Draft v1, scribed from the design discussion. The owner reviews, edits and challenges it.
> Items marked **[PROPOSED]** were suggested by the architect and are **not yet confirmed**; confirm or replace them.
> Items marked **[OPEN]** are undecided.
> All data in this project is **synthetic**. No employer or client data is used.

## 1. Business problem

NorthStar Retail (400 stores, web, mobile app) produces its sales reports by hand in Excel, 2-3 days late.
Finance and Marketing report different revenue for the same day, bad data reaches dashboards unnoticed
(a currency bug once overstated revenue by 8% for two weeks), nobody is alerted when a feed is late or empty,
and there is no history of changes to customers or product prices.

**Goal:** an automated, trusted, observable lakehouse on AWS that supports the analytics team.

**Deliverables for the business**
1. Daily sales report by store, region, category, product and customer, ready by 07:00.
2. Customer 360 (lifetime value, purchase history).
3. Inventory health (stock-outs, overstock).
4. Data quality scorecard (what failed, when, which source).
5. PII masked for analysts.
6. Alerts to on-call within minutes.

**Scope boundary:** the data team *detects and flags* source-system errors (e.g. an order for a product with zero stock).
It does not fix them. Source owners fix them.

## 2. SLAs, SLOs, SLIs

| SLA | Target |
|---|---|
| Freshness | Report for day D-1 ready by 07:00 on day D |
| Landing cutoff | All POS files expected by 01:00; pipeline starts after the check |
| DQ | Report publishes only if critical checks pass; non-critical failures publish with a flag |
| Completeness | >= 99.5% of expected POS store files; the exact figure is shown on the report |
| Alerting | Failure/breach alert within 5 minutes to an on-call owner |
| Recovery (RTO) | A failed day reprocessed within 2 hours, idempotently |

SLIs measured in CloudWatch: minutes past deadline, files missing, % rows rejected, job duration, job failures.

## 3. Sources

| Source | Format | Arrival | Volume | Known problems | Ingestion |
|---|---|---|---|---|---|
| POS transactions | CSV in S3 | Hourly files, last by 01:00 | ~5M rows/day | Duplicates, late files, null store IDs | Landing bucket **is** bronze |
| E-commerce orders | JSON via API | Daily pull + updates | ~1M orders/day | Schema drift, nested items | ECS Fargate task |
| Product catalog (ERP) | Parquet/CSV snapshot | Daily | ~200K SKUs | Price changes, discontinued items | Snapshot files dropped to S3 (landing = bronze) |
| Customer master (CRM) | DB extract | Daily incremental | ~10M customers | PII, changing attributes | CRM exports incremental files to S3 (landing = bronze) |
| Inventory (warehouse) | CSV | Every 4 hours | ~2M rows/snapshot | Negative stock, missing SKUs | CSV files dropped to S3 (landing = bronze) |

## 4. Architecture overview

```mermaid
flowchart LR
  subgraph Sources
    POS[POS CSV files]
    ECOM[E-commerce API]
    PROD[Product catalog]
    CUST[Customer master]
    INV[Inventory CSV]
  end

  subgraph Orchestration
    MWAA[Airflow - MWAA]
  end

  subgraph Lake[S3 Lakehouse]
    BRZ[(Bronze: raw, immutable)]
    SLV[(Silver: Iceberg, validated)]
    GLD[(Gold: Iceberg, business models)]
    QUA[(Quarantine: rejected rows)]
  end

  CHK[Lambda: manifest check]
  ING[ECS Fargate task: API ingestion]
  ECR[ECR image]
  SEC[Secrets Manager]
  EMR[EMR on EC2: transient Spark cluster]
  DQ[DQ gate]
  CAT[Glue Data Catalog]
  ATH[Athena]
  CW[CloudWatch metrics and alarms]
  SNS[SNS to Teams / Email / PagerDuty]

  POS --> BRZ
  ECOM --> ING --> BRZ
  PROD --> BRZ
  CUST --> BRZ
  INV --> BRZ
  BRZ -->|list files vs manifest| CHK
  GLD -.->|dim_store: expected stores| CHK
  MWAA --> CHK
  CHK -->|status and missing stores| MWAA
  MWAA -->|EcsRunTask| ING
  ECR -.-> ING
  SEC -.-> ING
  MWAA --> EMR
  BRZ --> EMR --> DQ
  DQ -->|pass| SLV
  DQ -->|fail rows| QUA
  SLV --> EMR
  EMR --> GLD
  SLV --> CAT
  GLD --> CAT
  CAT --> ATH
  MWAA --> CW
  EMR --> CW
  DQ --> CW
  CW --> SNS
```

## 5. Layer contracts

### Bronze (raw)
- Data exactly as received (CSV/JSON/Parquet). **Immutable and append-only.**
- Raw files are never modified, so lineage metadata (`_source_file`, `_ingest_ts`, `_batch_id`) is **added when data is promoted to silver**, derived from the S3 key and object metadata.
- **Producer contract:** upstream teams write to an agreed key layout, `<source>/ingest_date=YYYY-MM-DD/...`, with store and hour in the file name (e.g. `pos_<store_id>_<yyyymmddHH>.csv`). We do not re-partition source-owned buckets. For our synthetic data, the generator follows this contract.
- Partitioned by **ingestion (landing) date**, not business date, so late files do not land in old partitions.
- S3 versioning on; deletes only via lifecycle rules.
- **Retention (decided):** Standard 30 days, then Glacier Instant Retrieval until 1 year, then expire. Instant Retrieval keeps archived files directly readable by Spark for replay.
- Purpose: replay. Any bug in silver can be fixed and silver rebuilt from bronze.
- For POS, the landing bucket is the bronze layer (no copy).

### Silver (validated, conformed)  **[PROPOSED]: owner to confirm**
- Iceberg tables in the Glue Data Catalog.
- Typed, deduplicated, validated by the DQ gate. Rejected rows go to quarantine with a reason code.
- Conformed keys (a single `store_id`, `product_id`, `customer_id` across sources).
- PII columns masked or tokenised.
- Partitioned by **business date**.
- Idempotent writes (MERGE or partition overwrite).

### Gold (business-ready)  **[PROPOSED]: owner to confirm**
- Iceberg tables: dimensional model for reporting and aggregates for dashboards.
- Read by analysts through Athena.

## 6. Gold model  **[PROPOSED]: owner to confirm**

| Table | Type | Grain |
|---|---|---|
| `fact_sales` | Fact | One row per **order line** (`channel` + `source_order_id` + `line_number`). POS and e-commerce **unioned**, then dimensions joined |
| `fact_order_header` | Fact | One row per order (`channel` + `source_order_id`); holds order-level amounts: shipping, order-level discount, payment, order total |
| `fact_inventory_snapshot` | Fact | One row per product per warehouse per snapshot time |
| `dim_product` | Dimension, SCD2 | One row per product version (`valid_from`, `valid_to`, `is_current`) |
| `dim_customer` | Dimension, SCD2 | One row per customer version |
| `dim_store` | Dimension | One row per store; carries `is_active` and operating hours (feeds the expected-file manifest) |
| `dim_date` | Dimension | One row per day |
| `agg_daily_sales` | Aggregate | Day x store x category |
| `dq_scorecard` | Operational | Day x source x check |
| `pipeline_run_log` | Operational | One row per job run (also the watermark/control table) |

Notes:
- `fact_sales` joins to the dimension row **valid at the time of sale**.
- **[CONFIRMED]** Order-level amounts (`order_total`, `shipping_fee`) live only in `fact_order_header`; `fact_sales` holds only line-level additive amounts (quantity, unit price, line amount, line discount). This prevents double counting when lines are summed.
- Inventory is **not** joined into the orders fact. A reconciliation check (ordered vs stock = 0) produces a flag and an alert.

## 7. Pipelines

### 7.1 POS (daily, after 01:00)
1. **Manifest check (Lambda)**: compare received files against expected (store, hour) pairs from `dim_store` (active stores and operating hours). Also flag empty or abnormally small files.
2. **Wait/retry policy (Airflow)**: sensor polls for late files; transient Lambda errors use exponential backoff. Maximum wait **30 minutes**.
3. If files are still missing: continue, but set a **completeness flag** with the list of missing stores and raise an alert.
4. EMR (transient cluster): bronze -> silver (DQ gate) -> gold.
5. A late file later triggers reprocessing of **only that store-day partition**, then gold refresh.

### 7.2 E-commerce (daily)
1. Airflow triggers API ingestion (ECS Fargate task, see section 11) using an **`updated_at` watermark**, not just "yesterday", so updates to older orders are captured.
2. Raw JSON stored as received in bronze with metadata, partitioned by ingestion date.
3. EMR: flatten nested items array, DQ gate, MERGE into silver (idempotent), then gold.
4. API credentials in Secrets Manager.

### 7.3 Dimensions and inventory  **[OPEN]**
- Product catalog: daily snapshot, keep price history via SCD2.
- Customer master: CRM team exports incremental files (by `updated_at`, with a deleted flag) to S3; SCD2 for attributes like address; PII masked in silver. Alternative for production: AWS DMS (full load + CDC to S3), to be recorded in an ADR.
- Inventory: every 4 hours, snapshot fact.

## 8. Orchestration

- **Amazon MWAA (Airflow).** Each pipeline is a DAG.
- EMR lifecycle: create cluster -> add steps -> terminate, with `trigger_rule=all_done` on terminate so a failed step never leaves a running cluster.
- **Cost control:** MWAA bills hourly (~$0.50/hour smallest environment; verify current pricing). It is deployed with Terraform **only for demos** and removed with `terraform destroy`. DAGs are developed locally with Airflow in Docker.

## 9. Data quality gate

- Runs between bronze and silver, and again before gold where cross-source checks apply.
- Checks are **critical** (block the layer) or **non-critical** (publish with a flag).
- Failing **rows** go to quarantine with a reason code. A failing **batch** (e.g. null rate above threshold) blocks promotion.
- Example checks: duplicates, null `store_id`, schema match, row-count tolerance vs source, negative stock, referential integrity, ordered-but-zero-stock reconciliation.
- Results written to `dq_scorecard` and emitted as CloudWatch metrics.
- **Framework (decided): Great Expectations** (expectation suites per dataset, validation results, and HTML Data Docs reports hosted privately on S3). Results are also written to `dq_scorecard` and CloudWatch. Checks are wrapped in a thin internal layer so the framework can be swapped. Alternative considered: Deequ (Spark-native, AWS-supported); hand-written PySpark checks.

## 10. AWS services

| Concern | Service | Why |
|---|---|---|
| Storage | S3 | Durable, cheap, lifecycle rules, one bucket per layer |
| Compute (transform) | EMR on EC2, transient | Chosen deliberately to learn EMR (see ADR); Glue/EMR Serverless are lower-ops alternatives |
| Small checks | Lambda | Tiny work; Spark startup would be wasteful |
| Orchestration | MWAA | Standard tool, DAG model, retries, sensors |
| Table format | Apache Iceberg (silver, gold) | MERGE, schema evolution, ACID, time travel |
| Catalog | Glue Data Catalog | Native to Athena and EMR |
| Query | Athena | Serverless SQL for analysts |
| Secrets | Secrets Manager | API credentials |
| Encryption | KMS | Encryption at rest |
| Monitoring | CloudWatch | Metrics, alarms, logs |
| Alert routing | SNS -> Teams / Email / PagerDuty | On-call notification |
| IaC | Terraform | Everything as code |
| CI/CD | GitHub Actions | Lint, test, `terraform plan/apply` |

## 11. Decision: API ingestion compute = ECS Fargate task
The 15-minute Lambda limit leaves little headroom (~5 min today for ~1,000 paged calls, with growth risk).
**Decided:** a containerised ingestion task on ECS Fargate, launched by Airflow (`EcsRunTaskOperator`).
Image stored in ECR; credentials from Secrets Manager; pulls by `updated_at` watermark and writes raw JSON to bronze.
Alternative considered: chunked Lambda (cheaper, but more moving parts and per-chunk idempotency). To be recorded as an ADR.

## 12. Monitoring and alerting  **[PROPOSED]: owner to refine**

| Alarm | Signal |
|---|---|
| Pipeline failure | Airflow task failure / job status metric |
| Data freshness | Minutes past 07:00 deadline for gold |
| Missing source files | Count from manifest check |
| DQ rejection rate | % rows quarantined above threshold |
| Cluster cost guard | EMR cluster running longer than expected |
| Completeness | Percent of stores present below 99.5% |

Custom metrics are emitted from the `pipeline_run_log` values. Alarms route to SNS.

## 13. Security and PII  **[OPEN]**
- Raw PII only in restricted prefixes; masked/tokenised in silver.
- Least-privilege IAM roles per job; encryption with KMS; no secrets in code.
- **[DECIDED] PII policy:** direct identifiers (mobile number, email, name, full address) are masked or tokenised in silver and gold. System-generated surrogate keys such as `customer_id` are **not** masked, because masking would break joins and Customer 360. They stay safe only while the table that maps them to personal details (`dim_customer` PII columns, and bronze) is access-restricted. Quasi-identifiers (e.g. postal code) are generalised. **Mobile number: partial mask (last 4 digits visible) [DECIDED]**; joins and de-duplication use `customer_id`, so no keyed-hash token is needed. The raw number exists only in restricted bronze and the restricted PII columns of the customer dimension.
- **[PROPOSED]** Phase 1: plain IAM plus masking. Phase 2 (stretch): Lake Formation row/column filters on gold, queried through Athena.

## 14. Environments and Terraform
- **Two environments: dev and prod** (production would usually have 3-4; two is a deliberate simplification).
- **[PROPOSED]** One AWS account, resources prefixed by environment (`northstar-dev-*`, `northstar-prod-*`), separate Terraform state per environment. Production would use separate accounts per environment; note this in the README.
- **Access model [PROPOSED]:** bronze is restricted to engineers; silver and gold are readable by analysts, with PII masked. Phase 1 uses IAM, Athena workgroups and masked columns. Phase 2 (stretch): Lake Formation column- and row-level security on gold for Athena, e.g. regional analysts see only their region.
- Terraform remote state in S3 with locking; naming conventions.
- To be defined in the LLD.

## 15. Decision log (to become ADRs in `docs/adr/`)

| # | Decision | Status |
|---|---|---|
| 1 | Batch processing, no Kafka/streaming | Decided |
| 2 | Medallion layers: bronze / silver / gold | Decided |
| 3 | POS landing bucket is bronze | Decided |
| 4 | EMR on EC2, transient clusters | Decided |
| 5 | Airflow (MWAA), deployed for demos only | Decided |
| 6 | Iceberg for silver and gold | Decided |
| 7 | Lambda for manifest check | Decided |
| 8 | Control table (pipeline_run_log) with watermark | Decided |
| 9 | Missing files: wait 30 min, then continue with completeness flag | Decided |
| 10 | API ingestion on ECS Fargate | Decided |
| 11 | Customer extract: CRM file export to S3 (DMS as documented alternative) | Decided |
| 12 | Product catalog and inventory arrive as files in S3 (landing = bronze) | Decided |
| 13 | Great Expectations for DQ, with Data Docs reports | Decided |
| 14 | Bronze retention: Standard 30 days, then Glacier Instant Retrieval to 1 year | Decided |
| 15 | Two environments (dev, prod), separate Terraform state | Decided |
| 16 | Producer contract for bronze key layout (we do not re-partition source buckets) | Decided |

## 16. Open questions summary
1. (Resolved: API ingestion on Fargate.)
2. (Resolved: customer extract via CRM file export to S3.)
3. (Resolved: product catalog and inventory arrive as S3 files.)
4. Silver and gold contracts and gold model: owner to confirm.
5. Order-level amounts: proposed `fact_order_header` split; owner to confirm.
6. (Resolved: Great Expectations.)
7. (Resolved: bronze retention.)
8. Terraform state layout details and access control for analysts (LLD).
