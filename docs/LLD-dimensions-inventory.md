# LLD: Dimensions and Inventory (v1 DRAFT)

> **Status:** Draft v1. **[DECIDED]** = owner's decision. **[ARCHITECT]** = final call made by the architect after the owner delegated it (owner may challenge).
> **[PROPOSED]** = suggestion awaiting confirmation. **[OPEN]** = undecided.
> Data is synthetic. Parent documents: [HLD.md](HLD.md), [LLD-pos.md](LLD-pos.md), [LLD-ecommerce.md](LLD-ecommerce.md).

## 1. Sources and landing

| Source | System | Format | Arrival | Volume | Landing (bronze) |
|---|---|---|---|---|---|
| Store master | Reference table in **DynamoDB** **[DECIDED]** | Table, daily export | Daily | ~400 rows | `store/ingest_date=YYYY-MM-DD/` (DynamoDB export to S3) |
| Product catalog | ERP | Parquet/CSV **full snapshot** (~200K SKUs; owner to confirm full snapshot, not a 2,000-row delta) | Daily | ~200K rows | `product/ingest_date=YYYY-MM-DD/products_<yyyymmdd>.*` |
| Customer master | CRM file export | Incremental by `updated_at`, with deleted flag | Daily | Changed customers of ~10M | `customer/ingest_date=YYYY-MM-DD/customers_<yyyymmdd>.*` |
| Inventory | Warehouse | CSV | Every 4 hours | ~2M rows per snapshot | `inventory/ingest_date=YYYY-MM-DD/inventory_<warehouse_id>_<yyyymmddHH>.csv` **[PROPOSED]** one file per warehouse |

All follow the producer-contract rules from the POS LLD: raw files never modified, lineage added in silver.
The DynamoDB store table is also read **directly** by the manifest-check Lambda (active stores and operating hours).

## 2. Cross-cutting decisions

| Decision | Choice | Status |
|---|---|---|
| Change detection | Hash of tracked columns (SHA-256 via Spark `sha2`), compared with the current silver row. Normalise before hashing: trim, treat null and empty alike, fixed decimal format | DECIDED (hash idea), ARCHITECT (SHA-256) |
| Applying changes | Iceberg `MERGE INTO`. The source of a MERGE can be any DataFrame (plain Parquet/CSV from bronze); only the target must be Iceberg | ARCHITECT |
| Surrogate keys | Each SCD2 dimension has a generated surrogate key; facts store the key of the version valid at the time of the event; natural keys are kept | ARCHITECT |
| Unknown members | `product_key = -1`, `customer_key = -1`, `store_key = -1` exist in each dimension for late-arriving keys | DECIDED (product), ARCHITECT (others) |
| No hard deletes | Rows are never physically removed from dimensions | DECIDED |

## 3. Store (`dim_store`)  [ARCHITECT]
Columns: `store_key`, `store_id`, `store_name`, `region`, `state`, `city`, `is_active`, `open_hour_utc`, `close_hour_utc`, `opened_date`, `closed_date`, `valid_from`, `valid_to`, `is_current`.
- SCD2 on `is_active`, operating hours, `region`. No PII.
- Consumers: manifest check (expected store-hours), POS rule R3a, regional reporting.
- Rules: `store_id` matches `^S\d{4}$` and is unique among current rows (REJECT); an export with zero rows BLOCKs.

## 4. Product

### 4.1 Tables  [DECIDED split, details ARCHITECT]
Split by rate of change.
- **`dim_product`** (descriptive attributes). SCD2 on `category`, `subcategory`, `brand`. Type 1 (overwrite) on `product_name`, `description` (typo fixes need no history).
  Columns: `product_key`, `product_id`, `product_name`, `brand`, `category`, `subcategory`, `product_status`, `valid_from`, `valid_to`, `is_current`.
- **`product_price_history`**: `product_id`, `price`, `valid_from`, `valid_to`, `is_current`. A new row only when the price changes.
- "Current price" is **not** stored in `dim_product` (it would duplicate the history and can drift); it is exposed through a view over `product_price_history` where `is_current = true`.

### 4.2 Two different flags
- `is_current`: which **version** of a product row is the latest.
- `product_status`: ACTIVE or DISCONTINUED, whether the **product** is still sold. A discontinued product still has a current version.

### 4.3 Discontinuation  [ARCHITECT]
- A product absent from a snapshot is **not** deleted.
- It becomes DISCONTINUED only after being absent from **3 consecutive snapshots** (config), to avoid flip-flopping.
- Absence-based logic runs **only if the completeness check P1 passed**.

### 4.4 Rules
| ID | Rule | Action |
|---|---|---|
| P1 | **Completeness:** snapshot row count >= 85% of the previous snapshot (config; owner's reasoning: 10-15% daily movement is plausible, a 90% drop is not). Warn below 95% | BLOCK promotion, alert. Prevents a partial file from mass-expiring products |
| P2 | Not null and unique: `product_id` (pattern `^[A-Z]{3}-\d{6}$`), `product_name`, `category`, `price` | REJECT row |
| P3 | `price` > 0 and decimal(12,2) | REJECT row |
| P4 | Price jump beyond +/-50% vs current price (config) | FLAG |
| P5 | Duplicate `product_id` in one snapshot | Keep one row, count metric, FLAG |
| P6 | Schema guardrail (breaking vs additive), same policy as e-commerce EF2 | BLOCK / FLAG |

## 5. Customer (`dim_customer`)

### 5.1 Attributes  [ARCHITECT, based on owner's answer]
| Column | Type | Handling |
|---|---|---|
| `customer_key`, `customer_id` | bigint, string | Key; `customer_id` not masked (HLD PII policy) |
| `region`, `state`, `city` | string | **SCD2** (history needed: sales by region as it was) |
| `loyalty_tier` | string | SCD2 **[PROPOSED]** |
| `pincode_prefix` | string | 3-digit prefix, Type 1 |
| `customer_name` | string | **PII**, Type 1, masked |
| `mobile_number` | string | **PII**, Type 1 (current value only, no history of phone numbers: data minimisation), partial mask (last 4 digits) **[DECIDED]** |
| `email` | string | **PII**, Type 1, masked |
| `customer_status` | string | ACTIVE / INACTIVE / ERASED |
| `registered_date` | date | |
| SCD columns | | `valid_from`, `valid_to`, `is_current` |

Full street address is not carried into silver or gold; raw PII stays in restricted bronze.

### 5.2 Inactive vs erased  [ARCHITECT]
Two different events:
- **INACTIVE** (customer churned or the source flagged it deleted): only the status changes. History and PII handling are unchanged.
- **ERASED** (privacy request): all PII columns are anonymised (nulled or replaced by a fixed token) **in every version row**; `customer_id`, region and sales history remain, so counts per quarter still work. Bronze files containing the raw values expire under the bronze retention rule (a known limitation, to be stated in the README).

### 5.3 Rules
| ID | Rule | Action |
|---|---|---|
| C1 | `customer_id` not null, matches `^C\d{9}$`, unique per batch (latest `updated_at` wins) | REJECT row |
| C2 | `updated_at` parses and is not in the future | REJECT row |
| C3 | Mobile number format valid (10 digits) when present | FLAG |
| C4 | Deleted flag set | Set status INACTIVE (never a physical delete) |
| C5 | Batch: rejected / read above 1% warn, **10% BLOCK** (same as other pipelines) | CloudWatch metric, BLOCK |
| C6 | Schema guardrail | BLOCK / FLAG |

## 6. Inventory

### 6.1 Grain  [ARCHITECT]
**One row per product per warehouse per snapshot time.** Arithmetic check: ~200K SKUs x ~10 warehouses = ~2M rows per snapshot, which matches the source volume,
so a product-only grain (one row per product) would collapse the warehouses.

### 6.2 Design  [ARCHITECT] (owner proposed SCD1 current-only; reasons for a different result below)
- **`silver.inventory_snapshot`**: append-only, every snapshot kept in full, partitioned by `snapshot_date`.
- **`gold.fact_inventory_snapshot`**: same grain; feeds stock-out and overstock analysis.
- **`gold.inventory_current`** (latest snapshot per product and warehouse, SCD1 behaviour) for "stock now" views.
- Monthly or daily summaries can be built from the snapshots later; they cannot replace them.

Why history is kept: (1) the reconciliation rule X1 (ordered while stock was zero) needs the stock level **at the time of the order**; (2) stock changes through receipts, adjustments, shrinkage and transfers, so it **cannot be derived from sales**; (3) cost is small: 12M rows/day compresses to roughly 250 MB/day in Parquet, about 90 GB/year.

### 6.3 Processing frequency  [ARCHITECT]
Nothing in the SLA needs inventory more often than the daily report, so snapshots are **processed in the daily run**: all snapshot files that arrived since the watermark are appended, and the end-of-day snapshot is used for "inventory as of D-1".
This avoids launching 6 transient EMR clusters a day for 2M rows. If near-real-time stock is ever required, a 4-hourly DAG can be added (record as a future extension).

### 6.4 Schema
| Column | Silver type | Nullable | Notes |
|---|---|---|---|
| `snapshot_ts` | timestamp (UTC) | No | From file name `<yyyymmddHH>` |
| `warehouse_id` | string | No | |
| `product_id` | string | No | |
| `quantity_on_hand` | int | No | May be negative: flagged |
| `reorder_level` | int | Yes | Needed for stock-out and overstock logic |
| Lineage | | | `_source_file`, `_ingest_ts`, `_batch_id`, `dq_flags` |

### 6.5 Rules
| ID | Rule | Severity | Action |
|---|---|---|---|
| I1 | Not null: `warehouse_id`, `product_id`, `quantity_on_hand`; integer type | Critical | REJECT row |
| I2 | `quantity_on_hand` < 0 | Non-critical | FLAG, pass; alert the warehouse data owner (likely oversell or system error) |
| I3 | `product_id` not in `dim_product` | Non-critical | FLAG, load with Unknown product |
| I4 | Product exists in the catalog but is **missing from the snapshot** | Non-critical | Treated as **unknown stock, never as zero**; counted in the scorecard |
| I5 | Duplicate on (`snapshot_ts`, `warehouse_id`, `product_id`) | Non-critical | Keep latest `_ingest_ts` |
| I6 | **Completeness:** every expected warehouse present for the snapshot | Critical | Completeness flag, alert |
| I7 | Row count within +/-30% of the previous snapshot | Non-critical | FLAG, alert |
| I8 | Batch: rejected / read above 1% warn, **10% BLOCK** | | CloudWatch metric, BLOCK |
| X1 | Cross-source: order line quantity vs stock at that time (stock = 0) | Non-critical | FLAG on `fact_sales` side, alert owner (gold reconciliation step) |

## 7. Open questions
1. Confirm product snapshot is a **full ~200K snapshot**, not a 2,000-row delta.
2. Confirm inventory files are one per warehouse per snapshot (needed for I6).
3. Confirm inventory history is kept and processed in the daily run (owner proposed SCD1 and a pipeline per snapshot).
4. Confirm `loyalty_tier` as SCD2 and the 3-missing-snapshots rule for discontinuation.
5. Number of warehouses (assumed ~10) and the warehouse ID pattern.
