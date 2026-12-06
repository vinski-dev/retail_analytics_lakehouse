# Power BI Serving Layer — Retail Analytics Lakehouse

## 1. Connecting Power BI Desktop to Databricks Gold (`retail_lakehouse.gold`)

### Option A — Databricks Connector in Import Mode (Recommended)
1. Open [retail_lakehouse_marts.pbids](file:///D:/dev/retail/retail_analytics_lakehouse/bi_serving/powerbi/retail_lakehouse_marts.pbids) (or in Power BI Desktop: **Get Data -> Azure -> Azure Databricks / Databricks**).
2. Enter:
   - **Server Hostname:** `<your-workspace>.cloud.databricks.com`
   - **HTTP Path:** `/sql/1.0/warehouses/dcee0e7cdff37bc1`
   - **Data Connectivity mode:** Select **Import** (recommended for Databricks Free Edition to cache the ~85k-row Gold layer in VertiPaq and avoid DBU quota exhaustion from DirectQuery).
3. Authenticate via **Personal Access Token** or **OAuth (Microsoft/Databricks)**.
4. Select `retail_lakehouse -> gold` and check:
   - `dim_date`, `dim_store`, `dim_product`, `dim_product_pricing`
   - `fct_pos_sales`, `fct_inventory_movements`
   - `mart_daily_sales`, `mart_inventory_position`, `mart_stock_replenishment`, `mart_price_realization`
5. **Timestamp Verification (`TIMESTAMP_NTZ`):** Confirm `transaction_timestamp` and `movement_timestamp` load as **Date/Time** (not Date/Time/Zone) and display `2026-01-01 12:00:00` without local-PC timezone shifts.

### Option B — Read-Only CSV Extract Fallback (Quota-Safe / Offline)
If the Free Edition SQL Warehouse is throttled or offline:
```powershell
.\.venv\Scripts\python.exe -m bi_serving.export_bi_extracts --output-dir data/bi_extracts
```
Then load the generated UTF-8 CSVs via **Get Data -> Text/CSV**.

---

## 2. Star-Schema Model Relationships (Power BI Model View)

```mermaid
erDiagram
    dim_date ||--o{ fct_pos_sales : "date_day -> sales_date"
    dim_date ||--o{ fct_inventory_movements : "date_day -> movement_date"
    dim_store ||--o{ fct_pos_sales : "store_id"
    dim_store ||--o{ fct_inventory_movements : "store_id"
    dim_store ||--o{ mart_inventory_position : "store_id"
    dim_product ||--o{ fct_pos_sales : "product_id"
    dim_product ||--o{ fct_inventory_movements : "product_id"
    dim_product ||--o{ mart_inventory_position : "product_id"
    dim_product_pricing ||--o{ fct_pos_sales : "pricing_sk"
```

| From Table (Column)                        | To Table (Column)                 | Cardinality | Cross-Filter Direction | Active |
|--------------------------------------------|--------------------------------------------------|-------|----------|-------|
| `gold dim_date` (`date_day`)               | `gold fct_pos_sales` (`sales_date`)              | `1:*` | `Single` | `Yes` |
| `gold dim_date` (`date_day`)               | `gold fct_inventory_movements` (`movement_date`) | `1:*` | `Single` | `Yes` |
| `gold dim_store` (`store_id`)              | `gold fct_pos_sales` (`store_id`)                | `1:*` | `Single` | `Yes` |
| `gold dim_store` (`store_id`)              | `gold fct_inventory_movements` (`store_id`)      | `1:*` | `Single` | `Yes` |
| `gold dim_store` (`store_id`)              | `gold mart_inventory_position` (`store_id`)      | `1:*` | `Single` | `Yes` |
| `gold dim_product` (`product_id`)          | `gold fct_pos_sales` (`product_id`)              | `1:*` | `Single` | `Yes` |
| `gold dim_product` (`product_id`)          | `gold fct_inventory_movements` (`product_id`)    | `1:*` | `Single` | `Yes` |
| `gold dim_product` (`product_id`)          | `gold mart_inventory_position` (`product_id`)    | `1:*` | `Single` | `Yes` |
| `gold dim_product_pricing` (`pricing_sk`)  | `gold fct_pos_sales` (`pricing_sk`)              | `1:*` | `Single` | `Yes` |

> **Governance Note:** Never enable bidirectional (`Both`) cross-filtering between fact tables (`fct_pos_sales`, `fct_inventory_movements`, `mart_inventory_position`), as it creates ambiguous filter paths and inflates grain totals. Always filter through conformed dimensions (`dim_date`, `dim_store`, `dim_product`).

---

## 3. Recommended 3-Page Power BI Report Layout

- **Page 1 — Executive Sales & Trend:** Recognized Gross/Net Sales, Units Sold, Transactions, Average Basket Value, Daily Trend, and Store Region Breakdown.
- **Page 2 — Inventory Position & Price Realization:** On-Hand Units (`4,249,300.26`), Stock Replenishment Status (`OUT_OF_STOCK` / `LOW_STOCK` / `HEALTHY` / `OVERSTOCK`), and Catalog vs. Realized Net Price (`mart_price_realization`).
- **Page 3 — Reconciliation & Timestamp Audit:** Opening + Receipts + Returns - Sales balance check (`Inventory Balance Variance = 0.00`) and store-local `TIMESTAMP_NTZ` transaction detail table.
