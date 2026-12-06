# Metric Governance Matrix — Retail Analytics Lakehouse

## 1. Governed MetricFlow Metrics (`dbt/models/marts/semantic_models/`)

| Business Metric | MetricFlow Name | Semantic Model | Definition & Aggregation | Grain | Filters | Additivity | Power BI DAX Equivalent | Reconciliation Baseline | Known Limitations |
|---|---|---|---|---|---|---|---|---|---|
| **Total Gross Sales** | `total_gross_sales` | `pos_sales` (`fct_pos_sales`) | `SUM(gross_line_amount)` (`ROUND_HALF_EVEN`) | POS line (`transaction_id`, `line_number`) | `is_recognized_sale = true` (`COMPLETED`) | Additive | `[Recognized Gross Sales]` | `66,950,600.25` | Preserves `0.0086` line-item rounding delta vs. unrounded `66,950,600.2414`. |
| **Total Net Sales** | `total_net_sales` | `pos_sales` (`fct_pos_sales`) | `SUM(net_line_amount)` (`ROUND_HALF_EVEN`) | POS line | `is_recognized_sale = true` | Additive | `[Recognized Net Sales]` | `66,950,600.25` | No COGS/profit/margin available in source contracts. |
| **Total Units Sold** | `total_units_sold` | `pos_sales` (`fct_pos_sales`) | `SUM(quantity)` | POS line | `is_recognized_sale = true` | Additive | `[Recognized Units Sold]` | `240,490.58` | `mf query` default `tabulate` formats 6 sig figs (`240491`); pass `--decimals 2` for `240490.58`. |
| **Sales Transaction Count** | `sales_transaction_count` | `pos_sales` (`fct_pos_sales`) | `COUNT(DISTINCT transaction_id)` | POS line -> distinct `transaction_id` | `is_recognized_sale = true` | Non-additive across lines (`COUNT_DISTINCT`) | `[Recognized Transactions]` | `11,484` | Never use `COUNT(*)` (line-item grain). |
| **Average Selling Price** | `average_selling_price` | `pos_sales` (`fct_pos_sales`) | `total_net_sales / NULLIF(total_units_sold, 0)` | Derived ratio | `is_recognized_sale = true` | Non-additive (Ratio) | `[Realized Net Selling Price]` | `278.392` | Derived ratio; must recompute at query grain. |
| **Inventory Receipts (Units)** | `inventory_receipts_units` | `inventory_movements` (`fct_inventory_movements`) | `SUM(signed_quantity)` | Movement (`movement_id`) | `movement_type = 'RECEIPT'` | Additive | `[Receipt Units]` (via mart) | `913.84` | Units only (not financial value). |
| **Inventory Returns (Units)** | `inventory_returns_units` | `inventory_movements` (`fct_inventory_movements`) | `SUM(signed_quantity)` | Movement (`movement_id`) | `movement_type = 'RETURN'` | Additive | `[Return Units]` (via mart) | `11.00` | Units only. |
| **Inventory Sales Depletion (Units)** | `inventory_sales_depletion_units` | `inventory_movements` (`fct_inventory_movements`) | `SUM(-signed_quantity)` | Movement (`movement_id`) | `movement_type = 'SALE'` | Additive | `[Sale Movement Units]` (via mart) | `240,490.58` | Negates negative `SALE` `signed_quantity` to report positive depletion; matches `total_units_sold`. |

## 2. Power BI Report-Only / Gold-Mart Measures (Outside MetricFlow)

| Business Metric | Power BI DAX Name | Source Gold Table | Definition & Aggregation | Grain | Additivity | Reconciliation Baseline | Why Outside MetricFlow |
|---|---|---|---|---|---|---|---|
| **Inventory on Hand (Units)** | `[On-Hand Inventory Units]` | `mart_inventory_position` | `SUM(on_hand_quantity)` | `(store_id, product_id)` | **Semi-additive** (sum across store/product; **never** across multiple snapshot dates) | `4,249,300.26` | Current as-of balance only; lacks daily time-series snapshot table (`fct_inventory_daily_snapshot`). |
| **Stock Replenishment Risk** | `[Out of Stock SKUs]`, `[Low Stock SKUs]`, `[Replenishment Risk Rate]` | `mart_stock_replenishment` | `COUNTROWS` filtered by `stock_status` / `DIVIDE` | `(store_id, product_id)` | Non-additive / Snapshot | `0` out-of-stock / risk rate | Pre-aggregated trailing-30d mart with no date column. |
| **Price Realization %** | `[Price Realization %]` | `mart_price_realization` | `net_sales_amount / SUMX(catalog_price * units_sold)` | `(product_id, effective_from)` | Non-additive (Ratio) | `100.0%` baseline | Deferred from Phase A/B MetricFlow scope; governed in Gold mart & DAX. |
| **Basket & Discount Presentation KPIs** | `[Average Basket Value]`, `[Discount Rate %]`, `[Recognized Discount Amount]` | `fct_pos_sales` | `DIVIDE` / `SUM` | Presentation | Ratio / Additive | `0.00` discount | Report-layer presentation KPIs. |
| **Audit & Variance Banner** | `[Inventory Balance Variance]`, `[Status Banner]` | `mart_inventory_position`, `mart_stock_replenishment` | `on_hand - (opening + receipts + returns - sales)` | Global audit | Audit invariant | `0.00` variance | Presentation-only reconciliation guard. |
