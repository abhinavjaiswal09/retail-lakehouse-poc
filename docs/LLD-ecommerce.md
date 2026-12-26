# LLD: E-commerce Orders Pipeline (v1 DRAFT)

> **Status:** Draft v1. **[DECIDED]** = owner's decision. **[PROPOSED]** = architect's suggestion awaiting confirmation. **[OPEN]** = undecided.
> Data is synthetic. Parent documents: [HLD.md](HLD.md), [LLD-pos.md](LLD-pos.md).

## 1. Scope
Web and app orders pulled from an API once a day (by `updated_at` watermark), landed raw in bronze,
validated and flattened into silver, then modelled into gold (`fact_sales` at line grain, `fact_order_header` at order grain).

## 2. Ingestion  [DECIDED, details PROPOSED]

- **Compute:** ECS Fargate task launched by Airflow; credentials from Secrets Manager.
- **Watermark** (stored in the control table `pipeline_run_log`, not with the data):
  - Value: the highest `updated_at` actually received (never "now", and from the API's timestamps, not our clock).
  - Updated **only after** the raw files and the manifest are safely written. Failure before that leaves the watermark unchanged, so the retry re-pulls the window. This gives at-least-once delivery plus idempotent processing.
  - Pull with `updated_at >= watermark` (inclusive) **[PROPOSED]**, plus a small overlap window (e.g. 1 hour, config) to absorb late commits. Silver deduplication absorbs repeats.
- **Retry safety:**
  1. Airflow retries the task with exponential backoff.
  2. Each run writes to its own folder with deterministic file names (by page number), so a retry overwrites its own partial output.
  3. The `_manifest.json` is written last; downstream jobs read only runs that have a manifest.
  4. Silver writes are MERGE-based, so a duplicate would be harmless.
  5. Inside the task, HTTP 429 and transient errors are handled with backoff; Airflow retries cover crashes.

## 3. Bronze layout  [PROPOSED]
`ecom/orders/ingest_date=YYYY-MM-DD/run_id=<airflow_run_id>/orders_page_0001.jsonl.gz`
- JSON Lines, one order per line, exactly as received (nested items kept). No flattening in bronze.
- `_manifest.json` per run: watermark range pulled, page count, record count.
- Same retention as other bronze data (Standard 30 days, then Glacier Instant Retrieval to 1 year).

## 4. Silver tables

Grain: orders = one row per order (latest version); items = one row per order line; history = one row per status change.

### 4.1 `ecom_orders`
| Column | Type | Nullable | Notes |
|---|---|---|---|
| `order_id` | string | No | Key |
| `channel` | string | No | WEB / APP |
| `status` | string | No | See section 5 |
| `created_at` | timestamp (UTC) | No | |
| `updated_at` | timestamp (UTC) | No | Used for latest-version selection |
| `customer_id` | string | No | Required for web/app orders **[PROPOSED]**. System-generated surrogate key, **not masked [DECIDED]**; personal details live in `dim_customer` behind restricted access |
| `currency` | string(3) | No | `INR` |
| `shipping_fee` | decimal(12,2) | No | >= 0 (0 = free shipping) |
| `order_discount` | decimal(12,2) | No | >= 0 (0 is the normal case) |
| `order_total` | decimal(12,2) | No | |
| `payment_method` | string | No (flagged if outside list) | Flattened from `payment.method` |
| `payment_status` | string | No | Flattened from `payment.status` |
| `shipping_city` | string | Yes | Flattened from `shipping_address.city` |
| `shipping_pincode` | **string** | Yes | Postal code is an identifier, not a number: leading zeros matter and no arithmetic is done. **Correction to owner's integer type.** PII-sensitive: masked to a 3-digit prefix in silver **[PROPOSED]**; full value only in restricted bronze |
| `order_date` | date | No | Derived from `created_at` in UTC |

Lineage columns: `_source_file`, `_ingest_ts`, `_batch_id`, `dq_flags`.

### 4.2 `ecom_order_items`
| Column | Type | Nullable | Notes |
|---|---|---|---|
| `order_id` | string | No | Key part (missing from owner's first list) |
| `line_number` | int | No | Key part (missing from owner's first list) |
| `product_id` | string | No | |
| `quantity` | int | No | > 0 |
| `unit_price` | decimal(12,2) | No | > 0 (zero flagged) |
| `line_discount` | decimal(12,2) | No | >= 0 (missing from owner's first list) |
| `line_amount` | decimal(12,2) | No | (missing from owner's first list) |

### 4.3 `ecom_order_status_history`  [PROPOSED]
One row per status change: `order_id`, `status`, `status_ts` (from `updated_at`), `_batch_id`.
Silver keeps the **current** state in `ecom_orders` (latest `updated_at` wins); the history table keeps every transition so
cancel rate, time-in-status and return behaviour can be analysed. Iceberg time travel is an audit tool, not a business history.

### 4.4 Update handling  [PROPOSED]
- Keep only the latest version per order in a batch (by `updated_at`); ignore versions older than what silver already holds.
- **Replace all lines** of every order in the batch (delete that order's lines, insert the new set), so a removed item does not linger.

## 5. Order statuses  [DECIDED list, normalised names PROPOSED]

| Status | Meaning | Counts toward revenue? **[PROPOSED]** |
|---|---|---|
| PLACED | Order placed | Yes |
| SHIPPED | Dispatched | Yes |
| OUT_FOR_DELIVERY | With courier | Yes |
| DELIVERED | Received | Yes |
| CANCELLED | Cancelled before delivery | No |
| RETURNED | Goods returned | No (net) |
| REFUNDED | Money returned | No (net) |
| REPLACED | Replacement issued | Original: No; replacement tracked as its own order **[OPEN]** |

- Refunds are represented by **status**, with amounts staying non-negative **[PROPOSED]** (owner suggested negative amounts as refunds; one representation must be chosen, and status-based matches the status list).
- A SHIPPED to CANCELLED transition is valid: silver updates the order to CANCELLED, history records both states, gold excludes it from revenue.
- Invalid transitions (e.g. DELIVERED back to PLACED) are FLAGged, not rejected: the API is the source of truth.

## 6. Data quality rules

Actions: **REJECT** (to quarantine with rule id and reason, reprocessable), **FLAG** (passes with rule id in `dq_flags`), **BLOCK** (stops promotion, alert).

**Order atomicity [PROPOSED]:** if the header or any line fails a REJECT rule, the **whole order** (header and all lines) is quarantined,
so silver never contains half an order and totals always reconcile.

### 6.1 Run-level
| ID | Rule | Action |
|---|---|---|
| EF1 | `_manifest.json` present; rows read equals manifest record count | BLOCK run, alert |
| EF2 | **Schema guardrail:** required fields present with expected types (explicit schema, no inference) | Breaking change (field removed, renamed or type changed): BLOCK + alert. Additive change (new field): FLAG + informational alert, bronze keeps it, silver ignores it until deliberately added |
| EF3 | Line parses as JSON | REJECT line (counts toward EB1) |

### 6.2 Order-level (header and lines)
| ID | Rule | Severity | Action |
|---|---|---|---|
| ER1 | Not null: `order_id`, `customer_id`, `channel`, `status`, `created_at`, `updated_at`, `currency`, `shipping_fee`, `order_discount`, `order_total`; at least one item; per line: `line_number`, `product_id`, `quantity`, `unit_price`, `line_discount`, `line_amount` | Critical | REJECT order |
| ER2 | ID formats: `order_id` `^(WEB\|APP)-\d{8}-\d{6}$`; `customer_id` `^C\d{9}$`; `product_id` `^[A-Z]{3}-\d{6}$` **[PROPOSED]** | Critical | REJECT order |
| ER3 | Type casts succeed for every column | Critical | REJECT order |
| ER4 | `channel` in {WEB, APP}; `status` in the allowed list | Critical | REJECT order |
| ER5 | `shipping_fee` >= 0; `order_discount` >= 0; `order_total` >= 0; `quantity` > 0; `unit_price` > 0; `line_discount` >= 0 (zero `unit_price`: FLAG only, free item) | Critical | REJECT order |
| ER6 | `line_amount = quantity * unit_price - line_discount` (tolerance 0.01) | Critical | REJECT order |
| ER7 | **Header reconciliation:** `order_total = sum(line_amount) + shipping_fee - order_discount` (tolerance 0.01) | Critical | REJECT order |
| ER8 | `currency` is valid ISO 4217 and equals `INR` | Critical | REJECT order |
| ER9 | `created_at <= updated_at <= now` | Critical | REJECT order |
| ER10 | `product_id` (non-null) exists in `dim_product`. Null product id is ER1, a defect the catalog cannot fix | Non-critical | FLAG, load with "Unknown" product (`product_key = -1`), as in POS rule R3b |
| ER11 | `customer_id` exists in `dim_customer` | Non-critical | FLAG, load with "Unknown" customer member **[PROPOSED]** |
| ER12 | Status transition is valid | Non-critical | FLAG |
| ER13 | `payment_method` in {CARD, UPI, NETBANKING, WALLET, COD, GIFT_CARD}; `payment_status` in {PENDING, PAID, FAILED, REFUNDED} **[PROPOSED]** | Non-critical | FLAG |
| ER14 | Duplicate / stale versions of an order | Non-critical | Keep latest `updated_at`; count as a metric |

### 6.3 Batch-level
| ID | Rule | Action |
|---|---|---|
| EB1 | Rejected orders / orders read, computed in the job. Warn at 1% **[PROPOSED]**; **BLOCK at 10% [DECIDED]**. "Block" means the batch is not promoted: raw data stays in bronze, the run is marked failed, and it is reprocessed after the upstream fix | Custom CloudWatch metric; SNS to Teams/Slack/PagerDuty |
| EB2 | Order count vs trailing 7-day average for the same weekday, +/-30% **[PROPOSED]**; zero orders blocks | FLAG / BLOCK, alert |
| EB3 | Revenue anomaly: total `order_total` vs trailing 7-day average for the same weekday, +/-30% **[PROPOSED]** | Non-blocking flag at first, alert |

### 6.4 Quarantine
`quarantine/ecom/ingest_date=YYYY-MM-DD/`: original raw order JSON, `rule_id`, reason, `_batch_id`, `_ingest_ts`. Counts go to `dq_scorecard` and CloudWatch.

## 7. Schema drift policy  [DECIDED, details PROPOSED]
| Change | Example | Handling |
|---|---|---|
| Additive | New field `gift_wrap` | Bronze stores it as received; silver ignores it; FLAG and informational alert; deliberately added later using Iceberg schema evolution |
| Breaking | Field renamed, removed or type changed | BLOCK before processing, alert; because bronze is raw, nothing is lost and the run is reprocessed after the fix |

## 8. Open questions
1. Is `customer_id` always present on web and app orders, or are there guest checkouts? (Draft: required.)
2. Confirm refunds as status with non-negative amounts, instead of negative amounts.
3. Confirm order atomicity (quarantine the whole order if any line fails).
4. Confirm status names and the revenue treatment in section 5; how to model REPLACED.
5. Confirm masking of `shipping_pincode` to a 3-digit prefix in silver.
6. Overlap window size and the 1% / 30% thresholds.
