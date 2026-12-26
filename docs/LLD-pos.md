# LLD: POS Transactions Pipeline (v1 DRAFT)

> **Status:** Draft v1. Decisions made by the owner are marked **[DECIDED]**.
> Items suggested by the architect and awaiting confirmation are **[PROPOSED]**. Undecided items are **[OPEN]**.
> Data is synthetic. Parent document: [HLD.md](HLD.md).

## 1. Scope
Hourly POS CSV files written by store systems into the POS landing bucket (which is the bronze layer),
processed daily after the 01:00 landing cutoff into silver (validated, typed, deduplicated) and then gold.

## 2. Producer contract and naming  [DECIDED, refinements PROPOSED]

- Key layout: `pos/ingest_date=YYYY-MM-DD/pos_<store_id>_<yyyymmddHH>.csv`
  - `ingest_date` = date the file landed.
  - `<yyyymmddHH>` = the **business hour the data covers (UTC)**, not the send time.
- Two different timestamps must not be confused:
  - Business hour: in the file name, set by the store system.
  - Landing time: S3 `LastModified`, captured as `_ingest_ts` in silver.
- File format: CSV, UTF-8, header row, comma delimiter, ISO 8601 UTC timestamps (ending in `Z`).
- **Re-sent files:** the name does not guarantee uniqueness (a next-day re-send lands under a different `ingest_date` prefix).
  Correctness is enforced by the **dedup key in silver**, not by naming (see section 5).
- The control table records the S3 object version/ETag processed, so a corrected file triggers reprocessing of that store-hour.

## 3. Key decisions

| Decision | Choice | Status |
|---|---|---|
| Timestamp storage | UTC, ISO 8601 | DECIDED |
| Business timezone | **Single timezone** for all stores (scope simplification). `business_date` = date of `transaction_ts` in **UTC**, held as a pipeline config value (not hard-coded) so other zones can be added later via a `dim_store.timezone` column. Known limitation: a store's day is a UTC day | DECIDED |
| Money type | `decimal(12,2)`, exact arithmetic (float rejected) | DECIDED |
| Return / refund / void | Separate `transaction_type`, with sign rules (section 4) | DECIDED, rules PROPOSED |
| Dedup key | `(store_id, transaction_id, line_number)`, keep latest `_ingest_ts` | PROPOSED (owner chose `(store_id, transaction_id)`; `line_number` added because one transaction has many lines) |

## 4. Schema

Bronze: files exactly as received (all values are text). Silver: typed columns below; values that cannot be cast go to quarantine.

| # | Column | Silver type | Nullable | Notes |
|---|---|---|---|---|
| 1 | `transaction_id` | string | No | Dedup key part |
| 2 | `line_number` | int | No | Dedup key part |
| 3 | `store_id` | string | No | Must exist (active) in `dim_store` |
| 4 | `register_id` | string | Yes | |
| 5 | `transaction_ts` | timestamp (UTC) | No | |
| 6 | `transaction_type` | string | No | SALE / RETURN / REFUND / VOID |
| 7 | `original_transaction_id` | string | Yes | Required for RETURN and REFUND |
| 8 | `product_id` | string | No | Must exist in `dim_product` |
| 9 | `quantity` | int | No | Sign depends on type |
| 10 | `unit_price` | decimal(12,2) | No | Always the positive item price, also on returns |
| 11 | `line_discount` | decimal(12,2) | No | >= 0, default 0 |
| 12 | `line_amount` | decimal(12,2) | No | Sign follows type |
| 13 | `currency_code` | string(3) | No | ISO 4217 |
| 14 | `payment_method` | string | No (flagged if missing) | |
| 15 | `customer_id` | string | Yes | Empty for guest checkout |
| 16 | `promotion_id` | string | Yes | Present when a promotion applies; makes a zero-price SALE legitimate (rule R8c) **[PROPOSED]** |

Columns added in silver: `business_date`, `_source_file`, `_ingest_ts`, `_batch_id`, `dq_flags` (array of rule ids).

Sign rules by type:

| `transaction_type` | Meaning | `quantity` | `line_amount` |
|---|---|---|---|
| SALE | Normal purchase | > 0 | > 0 |
| RETURN | Goods returned, money back | < 0 | < 0 |
| REFUND | Money back without goods | = 0 | < 0 |
| VOID | Cancelled before completion | any | any; excluded from revenue |

## 5. Data quality rules

Actions:
- **REJECT**: the row goes to quarantine with `rule_id` and reason; it does not enter silver. Quarantined rows are reprocessable.
- **FLAG**: the row passes to silver with the rule id in `dq_flags`; counted in the scorecard.
- **BLOCK**: the file or batch is not promoted; alert raised.

### 5.1 File-level (before parsing)
| ID | Rule | Severity | Action |
|---|---|---|---|
| F1 | File name matches `pos_<store_id>_<yyyymmddHH>.csv` (**checked by the manifest-check Lambda**) | Critical | BLOCK file (move to rejected-files prefix), alert |
| F2a | File is non-empty and not abnormally small (**Lambda**) | Critical | BLOCK file, alert |
| F2b | Header matches expected columns (**Spark at read time**; Lambda only checks presence and size) | Critical | BLOCK file, alert |
| F3 | Row count within expected range for that store-hour (trailing median) | Non-critical | FLAG in scorecard |

### 5.2 Row-level
| ID | Rule | Severity | Action |
|---|---|---|---|
| R1 | Not null: `transaction_id`, `line_number`, `store_id`, `product_id`, `transaction_ts`, `transaction_type`, `quantity`, `unit_price`, `line_discount`, `line_amount`, `currency_code` | Critical | REJECT |
| R2 | ID format valid. **[DECIDED]** patterns: `store_id` `^S\d{4}$` (S0217); `register_id` `^R\d{2}$`; `transaction_id` `^\d{8}-R\d{2}-\d{6}$` (20261223-R03-004512); `product_id` `^[A-Z]{3}-\d{6}$` (GRC-004512) | Critical | REJECT |
| R3a | `store_id` exists and is active in `dim_store` | Critical | REJECT, alert (unknown store means a configuration problem) |
| R3b | `product_id` exists in `dim_product` **[DECIDED]** | Non-critical | FLAG, load with the "Unknown" inferred product (`product_key = -1`) so revenue is not lost; re-resolved when the catalog catches up (late-arriving dimension) |
| R4 | `transaction_ts` parses as UTC ISO 8601 and is not in the future | Critical | REJECT |
| R5 | `transaction_ts` falls inside the hour in the file name | Non-critical | FLAG |
| R6 | `transaction_type` in allowed set | Critical | REJECT |
| R7 | `quantity` is an integer and its sign matches the type table | Critical | REJECT |
| R8a | `unit_price` is null or negative | Critical | REJECT |
| R8b | `unit_price` = 0 on RETURN or REFUND | Critical | REJECT |
| R8c | `unit_price` = 0 on SALE: valid only when `promotion_id` is present (free item under a scheme) | Non-critical | FLAG when `promotion_id` is missing; passes otherwise |
| R9 | `line_discount` >= 0 and not greater than gross amount (`abs(quantity) * unit_price`) | Critical | REJECT |
| R10 | `abs(line_amount) = abs(quantity) * unit_price - line_discount`, tolerance 0.01 (REFUND excluded) | Critical | REJECT |
| R11 | `currency_code` is a valid ISO 4217 code and equals `INR` (single-currency assumption) | Critical | REJECT |
| R12 | `original_transaction_id` present for RETURN and REFUND | Critical | REJECT |
| R13 | `original_transaction_id` found in silver | Non-critical | FLAG (original may predate our data) |
| R14 | `payment_method` not null and in allowed list **[DECIDED]**: `CARD`, `CASH`, `UPI`, `WALLET`, `GIFT_CARD` | Non-critical | FLAG, row passes |
| R15 | `customer_id`, when present, matches ID format (null is valid: guest checkout) | Non-critical | FLAG |
| R16 | Duplicates on the dedup key | Non-critical | Keep latest `_ingest_ts`; count duplicates as a metric. Same key with different amounts: FLAG |

### 5.3 Batch-level (circuit breakers)
| ID | Rule | Action |
|---|---|---|
| B1 | Rejected rows / rows read, computed **inside the job** (not by scanning quarantine afterwards). **[DECIDED]** BLOCK at 10% (owner's choice; thresholds are config). Warn at 1% **[PROPOSED]** | Custom CloudWatch metric; above 1% alert; above 10% BLOCK promotion before silver and alert via SNS to Teams/Slack/PagerDuty |
| B2 | Zero rows read, or row count outside the trailing range: compare today's row count per store (and in total) with the trailing 7-day average for the same weekday. **[PROPOSED]** flag beyond +/-30% (config) | BLOCK (zero rows) / FLAG (outside range), alert |
| B3 | Completeness: stores present vs manifest | Completeness flag on the report, alert |
| B4 | **Revenue anomaly** (catches wrong-but-valid data such as the currency bug): compare total `line_amount` per store and per region with the trailing 7-day average for the same weekday. **[PROPOSED]** flag beyond +/-30% (config) | Non-blocking at first: the report publishes, the deviation is flagged on `dq_scorecard`, a CloudWatch metric is emitted and the data owner is alerted. Can be promoted to BLOCK later |

### 5.4 Cross-source (belongs to the gold/reconciliation stage, not POS silver)
| ID | Rule | Action |
|---|---|---|
| X1 | Quantity sold vs inventory snapshot (ordered but stock = 0) | FLAG and alert the data owner. Inventory is a 4-hourly snapshot, so timing differences make this a flag, not a rejection |

### 5.5 Quarantine design
- Location: `quarantine/pos/ingest_date=YYYY-MM-DD/`.
- Stored: original raw row, `rule_id`, reason, `_source_file`, `_batch_id`, `_ingest_ts`.
- Every REJECT/FLAG count is written to `dq_scorecard` and emitted as a CloudWatch metric.

## 6. Open questions
1. (Resolved: UTC.)
2. (Resolved: ID patterns in R2.)
3. (Resolved: zero price is valid on a promoted SALE only; see R8a-c, new column `promotion_id`.)
4. B1 resolved (block at 10%, warn at 1% proposed). B2 and B4 added: owner to confirm the +/-30% band and the trailing-window approach (cold start: no history on the first days, so the check is skipped until 7 days of data exist).
5. (Resolved: payment methods in R14; currency `INR`.)
6. (Resolved: inferred "Unknown" member for late-arriving products, rule R3b; re-resolve when the catalog catches up.)
