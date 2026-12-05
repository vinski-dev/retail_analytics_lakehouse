# Power BI Desktop Visual Builder Guide

## Step 0: Quick Check in Model View (15 Seconds)
1. Click the **Model view** icon (left sidebar of Power BI Desktop).
2. Wire these `1:*` **Single** cross-filter relationships:
   - Drag `date_day` from `gold dim_date` onto `sales_date` in `gold fct_pos_sales` (`1:*`, Single).
   - Drag `date_day` from `gold dim_date` onto `movement_date` in `gold fct_inventory_movements` (`1:*`, Single).
   - Drag `store_id` from `gold dim_store` onto `store_id` in `gold fct_pos_sales`, `gold fct_inventory_movements`, and `gold mart_inventory_position` (`1:*`, Single).
   - Drag `product_id` from `gold dim_product` onto `product_id` in `gold fct_pos_sales`, `gold fct_inventory_movements`, and `gold mart_inventory_position` (`1:*`, Single).
   - Drag `pricing_sk` from `gold dim_product_pricing` onto `pricing_sk` in `gold fct_pos_sales` (`1:*`, Single).
3. Click back to **Report view** (bar chart icon on top-left sidebar).

---

## Step 1: Add Core DAX Measures
In the **Data** pane, right-click `gold fct_pos_sales` -> **New measure**, and paste these 5 core measures (full catalog in [dax_measures.dax](file:///D:/dev/retail/retail_analytics_lakehouse/bi_serving/powerbi/dax_measures.dax)):

```dax
Recognized Net Sales =
CALCULATE (
    SUM ( 'gold fct_pos_sales'[net_line_amount] ),
    'gold fct_pos_sales'[is_recognized_sale] = TRUE ()
)
```

```dax
Recognized Units Sold =
CALCULATE (
    SUM ( 'gold fct_pos_sales'[quantity] ),
    'gold fct_pos_sales'[is_recognized_sale] = TRUE ()
)
```

```dax
Average Basket Value =
DIVIDE (
    [Recognized Net Sales],
    CALCULATE (
        DISTINCTCOUNT ( 'gold fct_pos_sales'[transaction_id] ),
        'gold fct_pos_sales'[is_recognized_sale] = TRUE ()
    ),
    0
)
```

```dax
On-Hand Inventory Units =
SUM ( 'gold mart_inventory_position'[on_hand_quantity] )
```

```dax
Price Realization % =
DIVIDE (
    SUM ( 'gold mart_price_realization'[net_sales_amount] ),
    SUMX (
        'gold mart_price_realization',
        'gold mart_price_realization'[catalog_price]
            * 'gold mart_price_realization'[units_sold]
    ),
    0
)
```

---

## Step 2: Build Page 1 — Executive Sales & Trend

```text
+-----------------------------------------------------------------------------------+
| [Top Blue Header]  Region Tile Slicer (1A)  |  Store Type Slicer  | Date Range    |
+--------+-----------------+-----------------+------------------+-------------------+
| [Left  | Card 1 (1B)     | Card 2 (1B)     | Card 3 (1B)      | Card 4 (1B)       |
|  Pill  | Recognized Net  | Recognized      | Recognized       | Avg Basket        |
|  Nav / | Sales           | Units Sold      | Transactions     | Value             |
| Slicer]+-----------------+-----------------+------------------+-------------------+
|  Box]  | [Middle-Left Combo Chart - 1C]    | [Middle-Right Bar Chart - 1E]        |
|        | Net Sales (Bars) &                | Recognized Net Sales by Region       |
|        | Avg Basket Value (Line) by Date   | (Clustered Horizontal Bar Chart)     |
|        +-----------------------------------+--------------------------------------+
|        | [Bottom Full-Width Table - 1D]                                           |
|        | Store Performance Leaderboard (Store, Region, Net Sales, Units, Discount %)|
+--------+--------------------------------------------------------------------------+
```

- **Visual 1A (Top Header Slicers):** Add Slicer with `gold dim_store[region]` -> *Format visual -> Slicer settings -> Options -> Style -> Tile*. Add `gold dim_date[date_day]` (Between).
- **Visual 1B (4 Top KPI Cards):** `[Recognized Net Sales]`, `[Recognized Units Sold]`, `[Recognized Transactions]`, `[Average Basket Value]`.
- **Visual 1C (Line and Clustered Column Chart):** `X-axis`: `gold dim_date[date_day]`; `Column y-axis`: `[Recognized Net Sales]`; `Line y-axis`: `[Average Basket Value]`.
- **Visual 1E (Clustered Bar Chart):** `Y-axis`: `gold dim_store[region]`; `X-axis`: `[Recognized Net Sales]`; sort descending.
- **Visual 1D (Table):** Columns in order: 1. `store_id`, 2. `store_name`, 3. `region`, 4. `store_type`, 5. `total_transactions`, 6. `units_sold`, 7. `gross_sales_amount`, 8. `discount_amount`, 9. `net_sales_amount`, 10. `discount_rate` (from `gold mart_store_performance`). Sort descending by `net_sales_amount`.
- **Far-Left Vertical Pill Box:** Place `gold dim_product[category_name]` and `gold dim_store[store_status]` vertical list slicers inside a left sidebar shape.

---

## Step 3: Build Page 2 — Inventory Position & Price Realization (`+` Page 2)
- **Visual 2A (Banner + 3 KPI Cards):** `[Status Banner]`, `[On-Hand Inventory Units]` (`4,249,300.26`), `[Out of Stock SKUs]`, `[Price Realization %]`.
- **Visual 2B (Clustered Bar Chart — Stock Status):** `Y-axis`: `gold mart_stock_replenishment[stock_status]`; `X-axis`: count of `product_id`; conditional formatting background color for `OUT_OF_STOCK`.
- **Visual 2C (Clustered Column Chart — Movement Type):** `X-axis`: `gold fct_inventory_movements[movement_type]`; `Y-axis`: `SUM(quantity)`.
- **Visual 2D (Detail Table — `gold mart_price_realization`):** `product_id`, `product_name`, `category_name`, `catalog_price`, `units_sold`, `discount_amount`, `net_sales_amount`, `realized_net_selling_price`, `price_realization_pct`. Sort descending by `net_sales_amount`.

---

## Step 4: Build Page 3 — Reconciliation & `TIMESTAMP_NTZ` Audit (`+` Page 3)
- **Visual 3A (KPI Cards):** `[Opening Inventory Units]` (`4,488,866.00`), `[Receipt Units]` (`913.84`), `[Return Units]` (`11.00`), `[Sale Movement Units]` (`240,490.58`), `[Inventory Balance Variance]` (`0.00`).
- **Visual 3B (Record-Level `TIMESTAMP_NTZ` Inspector Table — `gold fct_pos_sales`):**
  1. `transaction_id`, 2. `line_number`, 3. `store_id`, 4. `product_id`, 5. `status`, 6. `quantity`, 7. `unit_price`, 8. `discount_amount`, 9. `gross_line_amount`, 10. `net_line_amount`, 11. `transaction_timestamp` (verify wall-clock `2026-01-01 12:00:00` displays without timezone shift).
