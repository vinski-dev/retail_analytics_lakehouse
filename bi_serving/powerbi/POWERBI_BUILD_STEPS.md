# Power BI Desktop Implementation Guide — Retail Performance Overview

**Target Report:** `bi_serving/powerbi/retail_analytics_lakehouse.pbix`  
**Target Dashboard Page:** **Retail Performance Overview**  
**Semantic Layer Alignment:** `dbt/models/marts/semantic_models/` & `dbt/target/semantic_manifest.json`  
**DAX Catalog Reference:** [dax_measures.dax](file:///D:/dev/retail/retail_analytics_lakehouse/bi_serving/powerbi/dax_measures.dax)  
**Governance Reference:** [metric_governance_matrix.md](file:///D:/dev/retail/retail_analytics_lakehouse/docs/architecture/metric_governance_matrix.md)

---

## 1. Background Asset & Canvas Setup (16:9)

### 1.1 Background Asset Variants Identified

Inspection of `retail_analytics_lakehouse.pbix` (`Report/StaticResources/RegisteredResources/`) confirms two 16:9 background PNGs:

| Variant | Internal Resource Name | Native Resolution | Aspect Ratio | Usage |
|---|---|---:|---|---|
| **Clean Layout (Primary Target)** | `a_clean_dashboard_background_l36679800970405463.png` (imported as `a_clean_dashboard_background_layout_graphic_for_a.png`) | **1672 × 941 px** | 16:9 (1.777) | **Use this.** Pre-renders the dark-blue header, left slicer sidebar, 4 KPI frames with light-blue value pills, Daily Sales Performance frame, Sales by Region, Sales by Category, Store Performance, and Inventory Health frames with blank visual areas. |
| **Wireframe Variant** | `powerbi_canvas_background_12805255235844902375.png` | **1280 × 720 px** | 16:9 (1.778) | Generic blank card grid without Retail Performance Overview labels or sidebar slicers (currently on `Page 1` of the PBIX). |

> **Table Naming Note:** [dax_measures.dax](file:///D:/dev/retail/retail_analytics_lakehouse/bi_serving/powerbi/dax_measures.dax) uses `'gold <table_name>'[column]` syntax, whereas `retail_analytics_lakehouse.pbix` imports the Gold tables using unprefixed names (`'fct_pos_sales'`, `'dim_date'`, `'dim_store'`, `'dim_product'`, `'fct_inventory_movements'`, `'mart_inventory_position'`, `'mart_stock_replenishment'`, `'mart_price_realization'`). All DAX formulas in Sections 3 and 4 below use the unprefixed table names so they are directly copy-pasteable into `retail_analytics_lakehouse.pbix` (users of schema-qualified models should add the `gold ` prefix).

---

### 1.2 Canvas Background vs. Wallpaper

- **Canvas background** applies strictly inside the 16:9 report page boundary, scales with the page canvas (`1280×720` or `1920×1080`), and sits permanently behind all report visuals.
- **Wallpaper** applies to the outer viewport margin *outside* the report canvas (visible when the browser or Power BI window aspect ratio differs from 16:9).
- **Correct Choice:** Apply the clean PNG as **Canvas background** (not Wallpaper). Leave **Wallpaper** as solid white (`#FFFFFF`, `Transparency: 0%`).

---

### 1.3 Step-by-Step Canvas Configuration

1. Open `bi_serving/powerbi/retail_analytics_lakehouse.pbix` in **Power BI Desktop**.
2. Select the target report page (e.g., `Retail Performance Overview`, or `Page 2` where the clean background is registered).
3. Deselect all visuals by clicking empty canvas space, then open the **Format your report page** pane (paint-roller icon in **Visualizations**).
4. Expand **Canvas settings**:
   - **Type:** `16:9` (recommended **1280 × 720 px**) — or `Custom` **1920 × 1080 px** (currently used on `Page 2` of the PBIX; matches the `1672 × 941` 16:9 aspect ratio).
   - **Vertical alignment:** `Top`.
5. Expand **Canvas background**:
   - **Image:** Click **Browse** and select the clean dashboard PNG (`a_clean_dashboard_background_layout_graphic_for_a.png`).
   - **Image fit:** `Fill` (ensures exact edge-to-edge 16:9 alignment).
   - **Transparency:** `0%` (critical—do not leave at default `100%`).
6. **Layering & Locking:**
   - Power BI's **Canvas background** is inherently locked beneath all report visuals and cannot be accidentally dragged.
   - If you add any supplemental shapes or text boxes, open **View -> Selection**, click the **Lock** icon beside each static element, and keep them at the bottom of the layer order (**Format -> Send backward -> Send to back**).
7. **Visual Transparency Rule:** For every visual placed over a pre-printed placeholder, set **Format visual -> General -> Effects -> Background = Off** (or `Transparency = 100%`) and **Border = Off** so the clean PNG card frames, icons, and light-blue KPI pills remain visible underneath.

---

## 2. Exact Layout Map & Normalized Coordinates

All coordinates below are measured directly from the **1672 × 941 px** clean PNG (`a_clean_dashboard_background_l36679800970405463.png`) and expressed as percentages of canvas width/height so they translate cleanly to **1280 × 720** or **1920 × 1080**.

> **Placement Tip:** Because the clean PNG pre-prints each card's icon and title (e.g., `Net Sales`, `Daily Sales Performance`), you have two clean options:
> - **Option 1 (Recommended — Inner Plot Area):** Turn the Power BI visual's **Title = Off** and place the visual inside the inner area below the pre-printed PNG header.
> - **Option 2 (Full Card Frame):** Place the visual over the outer card border (`X%`, `Y%`, `W%`, `H%` below) with **Title = Off** and **Top padding** adjusted so data does not overlap the pre-printed PNG title.

### 2.1 Master Layout Specification Table

| Visual ID | Dashboard Section | X % | Y % | Width % | Height % | 1280×720 (X, Y, W, H px) | 1920×1080 (X, Y, W, H px) | Power BI Visual |
|---|---|---:|---:|---:|---:|---|---|---|
| **A** | Header & Dashboard Title | 0.0% | 0.0% | 100.0% | 11.5% | `0, 0, 1280, 83` | `0, 0, 1920, 124` | Pre-rendered in PNG (optional Text box for context) |
| **B** | Date Slicer (`Date Range`) | 1.5% | 20.8% | 13.3% | 4.0% | `19, 150, 170, 29` | `29, 225, 255, 43` | Slicer (Between, Slider Off) |
| **C** | Region Slicer (`Region`) | 1.5% | 33.8% | 13.3% | 4.0% | `19, 243, 170, 29` | `29, 365, 255, 43` | Slicer (Dropdown) |
| **D** | Store Type Slicer (`Store Type`) | 1.5% | 46.7% | 13.3% | 4.0% | `19, 336, 170, 29` | `29, 504, 255, 43` | Slicer (Dropdown) |
| **E** | Product Category Slicer (`Product Category`) | 1.5% | 59.4% | 13.3% | 4.0% | `19, 428, 170, 29` | `29, 642, 255, 43` | Slicer (Dropdown) |
| **F** | Net Sales KPI (Card / Inner Pill) | 17.2% | 13.4% *(20.0%)* | 20.0% *(18.0%)* | 14.8% *(6.5%)* | `220, 96, 256, 107` *(pill: `233, 144, 230, 47`)* | `330, 145, 384, 160` *(pill: `349, 216, 346, 70`)* | Card |
| **G** | Units Sold KPI (Card / Inner Pill) | 37.9% | 13.4% *(20.0%)* | 19.9% *(17.9%)* | 14.8% *(6.5%)* | `485, 96, 255, 107` *(pill: `498, 144, 229, 47`)* | `728, 145, 382, 160` *(pill: `747, 216, 344, 70`)* | Card |
| **H** | Transactions KPI (Card / Inner Pill) | 58.6% | 13.4% *(20.0%)* | 19.9% *(17.9%)* | 14.8% *(6.5%)* | `750, 96, 255, 107` *(pill: `763, 144, 229, 47`)* | `1125, 145, 382, 160` *(pill: `1144, 216, 344, 70`)* | Card |
| **I** | Avg Selling Price KPI (Card / Inner Pill) | 79.2% | 13.4% *(20.0%)* | 20.0% *(18.0%)* | 14.8% *(6.5%)* | `1014, 96, 256, 107` *(pill: `1027, 144, 230, 47`)* | `1521, 145, 384, 160` *(pill: `1540, 216, 346, 70`)* | Card |
| **J** | Daily Sales Trend (`Daily Sales Performance`) | 17.2% | 29.6% *(34.0%)* | 82.1% | 22.0% *(17.2%)* | `220, 213, 1051, 158` *(plot Y: `245`, H: `124`)* | `330, 320, 1576, 238` *(plot Y: `367`, H: `186`)* | Line and clustered column chart (or Line chart) |
| **K** | Sales by Region | 17.2% | 53.1% *(57.5%)* | 40.6% | 18.4% *(13.6%)* | `220, 382, 520, 132` *(plot Y: `414`, H: `98`)* | `330, 573, 780, 199` *(plot Y: `621`, H: `147`)* | Clustered bar chart |
| **L** | Sales by Category | 58.7% | 53.1% *(57.5%)* | 40.6% | 18.4% *(13.6%)* | `751, 382, 520, 132` *(plot Y: `414`, H: `98`)* | `1127, 573, 780, 199` *(plot Y: `621`, H: `147`)* | Clustered bar chart |
| **M** | Store Performance | 17.2% | 72.9% *(77.3%)* | 40.6% | 19.4% *(14.6%)* | `220, 525, 520, 140` *(plot Y: `557`, H: `105`)* | `330, 787, 780, 210` *(plot Y: `835`, H: `158`)* | Table |
| **N** | Inventory Health | 58.7% | 72.9% *(77.3%)* | 40.6% | 19.4% *(14.6%)* | `751, 525, 520, 140` *(plot Y: `557`, H: `105`)* | `1127, 787, 780, 210` *(plot Y: `835`, H: `158`)* | Card (new) / Multi-row card |

*(Values in parentheses show the inner value-pill or plot-area coordinates below the PNG's pre-printed card titles.)*

### 2.2 ASCII Layout Hierarchy Diagram

```text
+---------------------------------------------------------------------------------------------------+
| [A] Retail Analytics Lakehouse | Retail Performance Overview                                      |
|                                  Sales • Inventory • Store Performance • Replenishment            |
+------------------+--------------------------------------------------------------------------------+
| [Sidebar]        | [F] Net Sales     | [G] Units Sold    | [H] Transactions  | [I] Avg Selling  |
|                  |   [ Value Pill ]  |   [ Value Pill ]  |   [ Value Pill ]  |   Price [ Pill ] |
| [B] Date Range   +-------------------+-------------------+-------------------+--------------------+
|   [All v]        | [J] Daily Sales Performance (Full-Width Combo / Line Chart)                    |
| [C] Region       |     X: dim_date[date_day] | Y1: [Recognized Net Sales] | Y2: [Avg Sell Price]|
|   [All v]        +---------------------------------------+----------------------------------------+
| [D] Store Type   | [K] Sales by Region                   | [L] Sales by Category                  |
|   [All v]        |     Clustered Bar Chart (Desc)        |     Clustered Bar Chart (Desc)         |
| [E] Product Cat  +---------------------------------------+----------------------------------------+
|   [All v]        | [M] Store Performance                 | [N] Inventory Health                   |
|                  |     Dynamic Table (fct_pos_sales)     |     4-KPI Card (mart_inventory_pos +   |
|  [Shopping Bags] |                                       |     mart_stock_replenishment)          |
+------------------+--------------------------------------------------------------------------------+
```

---

## 3. Detailed Visual-to-Semantic Mapping & Build Instructions

### Visual A — Header & Dashboard Title
1. **Visual ID & Title:** `A` — Retail Performance Overview
2. **Purpose / Business Question:** Establishes report identity, domain scope, and optional reporting context.
3. **Background Placeholder:** Top dark-blue banner (`0.0%, 0.0%, 100.0%, 11.5%`).
4. **Position & Size:** Pre-rendered in the clean PNG. No overlapping title visual is required.
   - *Optional Reporting Context:* If you want a dynamic data-refresh timestamp or warehouse label, insert a **Text box** in the top-right wave area (`X: 72.0%`, `Y: 2.0%`, `W: 26.0%`, `H: 6.0%`).
5. **Visual Type:** Pre-rendered PNG (optional **Text box**).
6. **Gold Source / Fields / DAX / MetricFlow:** None (static header; never fabricate reporting dates).
7. **Format Settings (if adding optional context):** **Background = Off**, font `Segoe UI`, `10 pt`, color `#E2E8F0`, right-aligned.
8. **Slicer Interactions:** None.
9. **Common Mistakes:** Adding a duplicate `"Retail Performance Overview"` Text box on top of the PNG text (causes double-text blur).

---

### Visual B — Date Slicer (`Date Range`)
1. **Visual ID & Title:** `B` — Date Range
2. **Purpose / Business Question:** Filters POS sales and historical inventory movement metrics by calendar date (`dim_date[date_day]`).
3. **Background Placeholder:** Left sidebar, first dropdown slot (`Date Range`).
4. **Position & Size:** `X: 1.5%`, `Y: 20.8%`, `W: 13.3%`, `H: 4.0%` (`19, 150, 170, 29` at 1280×720; `29, 225, 255, 43` at 1920×1080). Do **not** expand the visual vertically or overlap the pre-rendered `"Date Range"` label above it.
5. **Power BI Visual Type:** **Slicer** (`Between`).
6. **Gold Source Table:** `dim_date`.
7. **Dimension Field:** `dim_date[date_day]`.
8. **DAX / MetricFlow Mapping:** Maps to MetricFlow time spine `dim_date` (`date_day`, granularity `day`).
9. **Field-Well Configuration:** Drag `dim_date[date_day]` into **Field**.
10. **Format Settings:**
    - **Format visual -> Slicer settings -> Options -> Style:** `Between`.
    - **Format visual -> Slicer settings -> Slider -> Off** (required so the two date input controls fit cleanly inside the `4.0%` height allocation without overlapping the pre-rendered `"Date Range"` label).
    - *Fallback (if your Power BI Desktop version does not expose the Slider toggle):* Use **Style: Dropdown** or **Relative Date** within the exact same `Y: 20.8%`, `H: 4.0%` allocation.
    - **Slicer header:** `Off` (since `Date Range` is pre-printed on the PNG).
    - **Values:** `Segoe UI`, `9–10 pt`, `#0F172A`, **Background:** `#FFFFFF`.
    - **General -> Effects -> Background:** `Off`.
11. **Sorting:** Chronological ascending (default for `Date` type).
12. **Tooltip:** Default.
13. **Slicer Interactions:**
    - **Filters:** `F`, `G`, `H`, `I`, `J`, `K`, `L`, `M`.
    - **MUST NOT Filter:** `N` (**Inventory Health** — `mart_inventory_position` and `mart_stock_replenishment` are current as-of snapshots with no date relationship). Configure via **Format -> Edit interactions -> select Date Slicer -> click None (circle-slash) on Visual N**.
14. **Validation:** Confirm both the start date and end date input controls can be selected independently (e.g., `2026-01-01` to `2026-01-31` filters `F–M`), and clearing the date slicer restores the full-period baseline (`2026-01-01` to `2026-03-31`).
15. **Common Mistakes:** Leaving the date slider `On` (overflows `4.0%` height), expanding the slicer over the `"Date Range"` label, or leaving `mart_inventory_position` / `mart_stock_replenishment` filtered by date.

---

### Visual C — Region Slicer (`Region`)
1. **Visual ID & Title:** `C` — Region
2. **Purpose / Business Question:** Filters sales and current inventory by store geographic region.
3. **Background Placeholder:** Left sidebar, second dropdown slot (`Region`).
4. **Position & Size:** `X: 1.5%`, `Y: 33.8%`, `W: 13.3%`, `H: 4.0%` (`19, 243, 170, 29` at 1280×720; `29, 365, 255, 43` at 1920×1080).
5. **Power BI Visual Type:** **Slicer**.
6. **Gold Source Table:** `dim_store`.
7. **Dimension Field:** `dim_store[region]`.
8. **DAX / MetricFlow Mapping:** `dim_store.region` (categorical dimension in `sem_dimensions.yml`).
9. **Field-Well Configuration:** Drag `dim_store[region]` into **Field**.
10. **Format Settings:**
    - **Slicer settings -> Options -> Style:** `Dropdown`.
    - **Selection:** `Multi-select with CTRL` = On (or Off for click-to-toggle), **Show "Select all" option** = `On`, **Single select** = `Off`.
    - **Slicer header:** `Off` (pre-printed in PNG).
    - **Values -> Background:** `#FFFFFF`, font `10 pt`.
    - **General -> Effects -> Background:** `Off`.
11. **Sorting:** Alphabetical ascending (`... -> Sort axis -> region -> Sort ascending`).
12. **Tooltip:** Default.
13. **Slicer Interactions:** Filters `F`, `G`, `H`, `I`, `J`, `K`, `L`, `M`, and `N` (cross-filters both sales and current inventory via `dim_store[store_id]`).
14. **Validation:** Selecting `All` restores `66,950,600.25` Net Sales and `4,249,300.26` On-Hand Units.
15. **Common Mistakes:** Using `mart_store_performance[region]` instead of conformed `dim_store[region]` (breaks filtering on `fct_pos_sales` and `mart_inventory_position`).

---

### Visual D — Store Type Slicer (`Store Type`)
1. **Visual ID & Title:** `D` — Store Type
2. **Purpose / Business Question:** Segments sales and inventory by store format/channel (`dim_store[store_type]`).
3. **Background Placeholder:** Left sidebar, third dropdown slot (`Store Type`).
4. **Position & Size:** `X: 1.5%`, `Y: 46.7%`, `W: 13.3%`, `H: 4.0%` (`19, 336, 170, 29` at 1280×720; `29, 504, 255, 43` at 1920×1080).
5. **Power BI Visual Type:** **Slicer**.
6. **Gold Source Table:** `dim_store`.
7. **Dimension Field:** `dim_store[store_type]`.
8. **DAX / MetricFlow Mapping:** `dim_store.store_type`.
9. **Field-Well Configuration:** Drag `dim_store[store_type]` into **Field**.
10. **Format Settings:**
    - **Slicer settings -> Options -> Style:** `Dropdown`.
    - **Selection:** **Multi-select** enabled, **Show "Select all" option** = `On`, **Single select** = `Off`.
    - **Slicer header:** `Off`.
    - **General -> Effects -> Background:** `Off`.
11. **Sorting:** Alphabetical ascending.
12. **Tooltip:** Default.
13. **Slicer Interactions:** Filters `F`, `G`, `H`, `I`, `J`, `K`, `L`, `M`, and `N`.
14. **Validation:** Verify all store types appear when no other filters are active.
15. **Common Mistakes:** Turning on Single Select unnecessarily, preventing side-by-side comparison of two store formats.

---

### Visual E — Product Category Slicer (`Product Category`)
1. **Visual ID & Title:** `E` — Product Category
2. **Purpose / Business Question:** Filters sales and current inventory by product category (`dim_product[category_name]`).
3. **Background Placeholder:** Left sidebar, fourth dropdown slot (`Product Category`).
4. **Position & Size:** `X: 1.5%`, `Y: 59.4%`, `W: 13.3%`, `H: 4.0%` (`19, 428, 170, 29` at 1280×720; `29, 642, 255, 43` at 1920×1080).
5. **Power BI Visual Type:** **Slicer**.
6. **Gold Source Table:** `dim_product`.
7. **Dimension Field:** `dim_product[category_name]`.
8. **DAX / MetricFlow Mapping:** `dim_product.category_name`.
9. **Field-Well Configuration:** Drag `dim_product[category_name]` into **Field**.
10. **Format Settings:**
    - **Slicer settings -> Options -> Style:** `Dropdown`.
    - **Search:** Click the `...` menu on the slicer visual -> **Search** = `On` (recommended for quick category lookup).
    - **Selection:** **Show "Select all" option** = `On`, **Single select** = `Off`.
    - **Slicer header:** `Off`.
    - **General -> Effects -> Background:** `Off`.
11. **Sorting:** Alphabetical ascending.
12. **Tooltip:** Default.
13. **Slicer Interactions:** Filters `F`, `G`, `H`, `I`, `J`, `K`, `L`, `M`, and `N`.
14. **Validation:** Selecting a category updates both POS sales KPIs (`F–M`) and Inventory Health (`N`) via `dim_product[product_id]`.
15. **Common Mistakes:** Using `mart_price_realization[category_name]` instead of conformed `dim_product[category_name]`.

---

### Visual F — KPI 1: Net Sales
1. **Visual ID & Title:** `F` — Net Sales
2. **Purpose / Business Question:** What is total recognized net POS sales revenue after discounts?
3. **Background Placeholder:** Row 1, Card 1 (`Net Sales` + light-blue pill).
4. **Position & Size:** Inner pill `X: 18.2%`, `Y: 20.0%`, `W: 18.0%`, `H: 6.5%` (`233, 144, 230, 47` at 1280×720; `349, 216, 346, 70` at 1920×1080).
5. **Power BI Visual Type:** **Card**.
6. **Gold Source Table:** `fct_pos_sales`.
7. **Dimension Fields:** None (filtered by `is_recognized_sale = TRUE()` inside DAX).
8. **DAX Measure:** `[Recognized Net Sales]`
   ```dax
   Recognized Net Sales =
   CALCULATE (
       SUM ( 'fct_pos_sales'[net_line_amount] ),
       'fct_pos_sales'[is_recognized_sale] = TRUE ()
   )
   ```
9. **MetricFlow Metric Mapping:** `total_net_sales` (`pos_sales` semantic model).
10. **Field-Well Configuration:** Drag `[Recognized Net Sales]` into **Fields**.
11. **Format Settings:**
    - **Measure format:** `₱#,##0.00` (PHP Currency, 2 decimal places).
    - **Callout value:** `Segoe UI Bold`, `20–24 pt`, `#0F172A`, **Display units:** `None` (or `Millions` with `2` decimals if compact display is preferred; `None` recommended for exact reconciliation).
    - **Category label:** `Off` (since `Net Sales` is pre-printed in the PNG).
    - **General -> Title:** `Off`, **Background:** `Off`.
12. **Sorting:** N/A (single scalar card).
13. **Tooltip:** Default or Off.
14. **Slicer Interactions:** Responds to `B` (Date), `C` (Region), `D` (Store Type), `E` (Product Category).
15. **Expected Full-Period Value:** **`₱66,950,600.25`** (preserves `+0.0086` `ROUND_HALF_EVEN` delta vs. unrounded `66,950,600.2414`).
16. **Common Mistakes:** Summing `net_line_amount` without `is_recognized_sale = TRUE()`, which includes `CANCELLED` and `PENDING` transactions.

---

### Visual G — KPI 2: Units Sold
1. **Visual ID & Title:** `G` — Units Sold
2. **Purpose / Business Question:** How many total recognized product units were sold?
3. **Background Placeholder:** Row 1, Card 2 (`Units Sold` + light-blue pill).
4. **Position & Size:** Inner pill `X: 38.9%`, `Y: 20.0%`, `W: 17.9%`, `H: 6.5%` (`498, 144, 229, 47` at 1280×720; `747, 216, 344, 70` at 1920×1080).
5. **Power BI Visual Type:** **Card**.
6. **Gold Source Table:** `fct_pos_sales`.
7. **Dimension Fields:** None.
8. **DAX Measure:** `[Recognized Units Sold]`
   ```dax
   Recognized Units Sold =
   CALCULATE (
       SUM ( 'fct_pos_sales'[quantity] ),
       'fct_pos_sales'[is_recognized_sale] = TRUE ()
   )
   ```
9. **MetricFlow Metric Mapping:** `total_units_sold` (`pos_sales` semantic model).
10. **Field-Well Configuration:** Drag `[Recognized Units Sold]` into **Fields**.
11. **Format Settings:**
    - **Measure format:** `#,##0.00` (numeric units, **NOT** currency).
    - **Callout value:** `Segoe UI Bold`, `20–24 pt`, `#0F172A`, **Display units:** `None`.
    - **Category label:** `Off`, **Title:** `Off`, **Background:** `Off`.
12. **Sorting:** N/A.
13. **Tooltip:** Default or Off.
14. **Slicer Interactions:** Responds to `B`, `C`, `D`, `E`.
15. **Expected Full-Period Value:** **`240,490.58`** units.
16. **Common Mistakes:** Formatting units as currency (`₱`), or omitting `is_recognized_sale = TRUE()`.

---

### Visual H — KPI 3: Transactions
1. **Visual ID & Title:** `H` — Transactions
2. **Purpose / Business Question:** How many distinct completed POS checkout transactions occurred?
3. **Background Placeholder:** Row 1, Card 3 (`Transactions` + light-blue pill).
4. **Position & Size:** Inner pill `X: 59.6%`, `Y: 20.0%`, `W: 17.9%`, `H: 6.5%` (`763, 144, 229, 47` at 1280×720; `1144, 216, 344, 70` at 1920×1080).
5. **Power BI Visual Type:** **Card**.
6. **Gold Source Table:** `fct_pos_sales`.
7. **Dimension Fields:** None.
8. **DAX Measure:** `[Recognized Transactions]`
   ```dax
   Recognized Transactions =
   CALCULATE (
       DISTINCTCOUNT ( 'fct_pos_sales'[transaction_id] ),
       'fct_pos_sales'[is_recognized_sale] = TRUE ()
   )
   ```
9. **MetricFlow Metric Mapping:** `sales_transaction_count` (`pos_sales` semantic model).
10. **Field-Well Configuration:** Drag `[Recognized Transactions]` into **Fields**.
11. **Format Settings:**
    - **Measure format:** `#,##0` (whole number, 0 decimal places).
    - **Callout value:** `Segoe UI Bold`, `20–24 pt`, `#0F172A`, **Display units:** `None`.
    - **Category label:** `Off`, **Title:** `Off`, **Background:** `Off`.
12. **Sorting:** N/A.
13. **Tooltip:** Default or Off.
14. **Slicer Interactions:** Responds to `B`, `C`, `D`, `E`.
15. **Expected Full-Period Value:** **`11,484`**.
16. **Common Mistakes:** Using `COUNTROWS('fct_pos_sales')` which counts line items (`32,209`) instead of distinct transactions (`11,484`).

---

### Visual I — KPI 4: Average Selling Price
1. **Visual ID & Title:** `I` — Avg Selling Price
2. **Purpose / Business Question:** What is the realized net selling price per unit across recognized sales?
3. **Background Placeholder:** Row 1, Card 4 (`Avg Selling Price` + light-blue pill).
4. **Position & Size:** Inner pill `X: 80.2%`, `Y: 20.0%`, `W: 18.0%`, `H: 6.5%` (`1027, 144, 230, 47` at 1280×720; `1540, 216, 346, 70` at 1920×1080).
5. **Power BI Visual Type:** **Card**.
6. **Gold Source Table:** `fct_pos_sales`.
7. **Dimension Fields:** None.
8. **DAX Measure:** `[Realized Net Selling Price]`
   ```dax
   Realized Net Selling Price =
   DIVIDE ( [Recognized Net Sales], [Recognized Units Sold], 0 )
   ```
9. **MetricFlow Metric Mapping:** `average_selling_price` (`total_net_sales / nullif(total_units_sold, 0)`).
10. **Field-Well Configuration:** Drag `[Realized Net Selling Price]` into **Fields**.
11. **Format Settings:**
    - **Measure format:** `₱#,##0.00` (or `₱#,##0.000` for 3-decimal precision matching `278.392`).
    - **Callout value:** `Segoe UI Bold`, `20–24 pt`, `#0F172A`, **Display units:** `None`.
    - **Category label:** `Off`, **Title:** `Off`, **Background:** `Off`.
12. **Sorting:** N/A.
13. **Tooltip:** Default or Off.
14. **Slicer Interactions:** Responds to `B`, `C`, `D`, `E`.
15. **Expected Full-Period Value:** **Approximately `₱278.392`** (`66,950,600.25 / 240,490.58 = 278.39178...`).
16. **Common Mistakes:** Averaging `unit_price` directly across rows (`AVERAGE(...)`) instead of computing the ratio of sums (`DIVIDE([Recognized Net Sales], [Recognized Units Sold], 0)`).

---

### Visual J — Daily Sales Trend (`Daily Sales Performance`)
1. **Visual ID & Title:** `J` — Daily Sales Performance
2. **Purpose / Business Question:** How do recognized net sales and realized average selling price trend day-by-day?
3. **Background Placeholder:** Row 2, full-width card (`Daily Sales Performance`).
4. **Position & Size:** Plot area `X: 17.2%`, `Y: 34.0%`, `W: 82.1%`, `H: 17.2%` (`220, 245, 1051, 124` at 1280×720; `330, 367, 1576, 186` at 1920×1080).
5. **Power BI Visual Type:** **Line and clustered column chart** (or **Line chart** if showing Net Sales alone).
6. **Gold Source Table:** `fct_pos_sales` joined through `dim_date`.
7. **Dimension Field:** `dim_date[date_day]`.
8. **DAX Measures:**
   - Primary: `[Recognized Net Sales]`
   - Optional Secondary: `[Realized Net Selling Price]`
9. **MetricFlow Metric Mapping:** `total_net_sales` and `average_selling_price` grouped by `dim_date.date_day`.
10. **Field-Well Configuration:**
    - **X-axis:** `dim_date[date_day]` (remove auto Date Hierarchy: click dropdown on `date_day` -> select `date_day` instead of `Date Hierarchy`).
    - **Column y-axis** (or **Y-axis** for Line chart): `[Recognized Net Sales]`.
    - **Line y-axis** (optional): `[Realized Net Selling Price]`.
    - **Tooltips:** `[Recognized Units Sold]`, `[Recognized Transactions]`.
11. **Format Settings:**
    - **X-axis -> Type:** `Continuous` (ensures true chronological timeline without gaps; switch to `Categorical` only if discrete daily bars are required).
    - **Y-axis:** Display units `Auto` or `Thousands` (`K`), `#64748B`.
    - **Columns / Line color:** Primary `#1D4ED8` (blue), Secondary line `#0EA5E9` or `#F59E0B`.
    - **Data labels:** `Off` (prevents clutter across 90 days).
    - **General -> Title:** `Off`, **Background:** `Off`.
12. **Sorting:** Chronological ascending (`... -> Sort axis -> date_day -> Sort ascending`).
13. **Tooltip:** Show `date_day`, `[Recognized Net Sales]`, `[Realized Net Selling Price]`, `[Recognized Units Sold]`, `[Recognized Transactions]`.
14. **Slicer Interactions:** Responds to `B`, `C`, `D`, `E`.
15. **Validation:** Sum of all daily bars equals `₱66,950,600.25`.
16. **Common Mistakes:**
    - **Using `mart_daily_sales` instead of `fct_pos_sales`:** `mart_daily_sales` is pre-aggregated by `(sales_date, store_id)` and has no `product_id`, so selecting `Product Category` (`E`) would **fail to filter** the daily trend. Always bind to `fct_pos_sales` measures via `dim_date`.
    - Leaving Power BI's default `Date Hierarchy` active (collapses daily points to Year/Quarter).

---

### Visual K — Sales by Region
1. **Visual ID & Title:** `K` — Sales by Region
2. **Purpose / Business Question:** Which geographic regions generate the highest recognized net sales?
3. **Background Placeholder:** Row 3, left card (`Sales by Region`).
4. **Position & Size:** Plot area `X: 17.2%`, `Y: 57.5%`, `W: 40.6%`, `H: 13.6%` (`220, 414, 520, 98` at 1280×720; `330, 621, 780, 147` at 1920×1080).
5. **Power BI Visual Type:** **Clustered bar chart**.
6. **Gold Source Table:** `fct_pos_sales` filtered by `dim_store`.
7. **Dimension Field:** `dim_store[region]`.
8. **DAX Measures:** `[Recognized Net Sales]` (Tooltips: `[Recognized Units Sold]`, `[Recognized Transactions]`).
9. **MetricFlow Metric Mapping:** `total_net_sales` by `dim_store.region`.
10. **Field-Well Configuration:**
    - **Y-axis:** `dim_store[region]`.
    - **X-axis:** `[Recognized Net Sales]`.
    - **Tooltips:** `[Recognized Units Sold]`, `[Recognized Transactions]`.
11. **Format Settings:**
    - **Bars -> Color:** `#1E40AF`.
    - **Data labels:** `On`, **Position:** `Outside end`, **Display units:** `Millions` (`2` decimals), `9 pt`.
    - **X-axis:** `Off` (when data labels are On) or `Auto`.
    - **General -> Title:** `Off`, **Background:** `Off`.
12. **Sorting:** `... -> Sort axis -> Recognized Net Sales -> Sort descending`.
13. **Tooltip:** `region`, `[Recognized Net Sales]`, `[Recognized Units Sold]`, `[Recognized Transactions]`.
14. **Slicer Interactions:** Responds to `B`, `C`, `D`, `E` (and cross-filters other visuals on bar click).
15. **Validation:** Sum across all regions equals `₱66,950,600.25`.
16. **Common Mistakes:** Sorting alphabetically by `region` instead of descending by `[Recognized Net Sales]`.

---

### Visual L — Sales by Category
1. **Visual ID & Title:** `L` — Sales by Category
2. **Purpose / Business Question:** Which product categories drive the largest share of net sales?
3. **Background Placeholder:** Row 3, right card (`Sales by Category`).
4. **Position & Size:** Plot area `X: 58.7%`, `Y: 57.5%`, `W: 40.6%`, `H: 13.6%` (`751, 414, 520, 98` at 1280×720; `1127, 621, 780, 147` at 1920×1080).
5. **Power BI Visual Type:** **Clustered bar chart**.
6. **Gold Source Table:** `fct_pos_sales` filtered by `dim_product`.
7. **Dimension Field:** `dim_product[category_name]`.
8. **DAX Measures:** `[Recognized Net Sales]` (Tooltip: `[Recognized Units Sold]`).
9. **MetricFlow Metric Mapping:** `total_net_sales` by `dim_product.category_name`.
10. **Field-Well Configuration:**
    - **Y-axis:** `dim_product[category_name]`.
    - **X-axis:** `[Recognized Net Sales]`.
    - **Tooltips:** `[Recognized Units Sold]`.
11. **Format Settings:**
    - **Bars -> Color:** `#0284C7`.
    - **Data labels:** `On`, **Position:** `Outside end`, **Display units:** `Millions` (`2` decimals), `9 pt`.
    - **General -> Title:** `Off`, **Background:** `Off`.
12. **Sorting:** `... -> Sort axis -> Recognized Net Sales -> Sort descending`.
13. **Tooltip:** `category_name`, `[Recognized Net Sales]`, `[Recognized Units Sold]`.
14. **Slicer Interactions:** Responds to `B`, `C`, `D`, `E`.
15. **Validation:** Sum across all categories equals `₱66,950,600.25`.
16. **Common Mistakes:** Using `mart_product_performance` columns instead of dynamic DAX measures (breaks date filtering).

---

### Visual M — Store Performance
1. **Visual ID & Title:** `M` — Store Performance
2. **Purpose / Business Question:** How does each individual store rank on net sales, units sold, transactions, realized price, and discount rate?
3. **Background Placeholder:** Row 4, left card (`Store Performance`).
4. **Position & Size:** Plot area `X: 17.2%`, `Y: 77.3%`, `W: 40.6%`, `H: 14.6%` (`220, 557, 520, 105` at 1280×720; `330, 835, 780, 158` at 1920×1080).
5. **Power BI Visual Type:** **Table**.
6. **Gold Source Table:** `fct_pos_sales` + `dim_store`.
7. **Dimension Fields:** `dim_store[store_id]`, `dim_store[store_name]`, `dim_store[region]`.
8. **DAX Measures:** `[Recognized Net Sales]`, `[Recognized Units Sold]`, `[Recognized Transactions]`, `[Realized Net Selling Price]`, `[Discount Rate %]`.
9. **MetricFlow Metric Mapping:** `total_net_sales`, `total_units_sold`, `sales_transaction_count`, `average_selling_price` (`[Discount Rate %]` is Power BI-only).
10. **Field-Well Configuration (Columns in exact order):**
    1. `dim_store[store_id]`
    2. `dim_store[store_name]`
    3. `dim_store[region]`
    4. `[Recognized Net Sales]`
    5. `[Recognized Units Sold]`
    6. `[Recognized Transactions]`
    7. `[Realized Net Selling Price]`
    8. `[Discount Rate %]`
11. **Format Settings:**
    - **Style presets:** `Minimal`.
    - **Grid -> Options -> Row padding:** `2 px` (compact), **Font size:** `8–9 pt` (headers `9 pt Bold`).
    - **Number formatting:** Net Sales `₱#,##0.00`, Units `#,##0.00`, Transactions `#,##0`, Avg Selling Price `₱#,##0.00`, Discount Rate `0.00%`.
    - **Conditional formatting:** Right-click `[Recognized Net Sales]` in Columns well -> **Conditional formatting -> Data bars** (soft blue `#BFDBFE`).
    - **Totals:** `On` (verifies `₱66,950,600.25`, `240,490.58`, `11,484`).
    - **General -> Title:** `Off`, **Background:** `Off`.
12. **Sorting:** Click the `[Recognized Net Sales]` column header to sort descending.
13. **Tooltip:** Default (or Report page tooltip if configured).
14. **Slicer Interactions:** Responds to `B`, `C`, `D`, `E`.
15. **Validation:** Table Total row must match KPI cards `F`, `G`, `H`, `I` exactly.
16. **Common Mistakes:** Dragging pre-aggregated columns from `mart_store_performance` instead of dynamic DAX measures over `fct_pos_sales`—doing so prevents `Date Range` (`B`) and `Product Category` (`E`) slicers from filtering the table.

---

### Visual N — Inventory Health
1. **Visual ID & Title:** `N` — Inventory Health
2. **Purpose / Business Question:** What is the current on-hand inventory balance and how many store-SKU pairs face stockout or low-stock replenishment risk?
3. **Background Placeholder:** Row 4, right card (`Inventory Health`).
4. **Position & Size:** Plot area `X: 58.7%`, `Y: 77.3%`, `W: 40.6%`, `H: 14.6%` (`751, 557, 520, 105` at 1280×720; `1127, 835, 780, 158` at 1920×1080).
5. **Power BI Visual Type:** **Card (new)** configured as a 2×2 grid (or **Multi-row card**).
6. **Gold Source Tables:** `mart_inventory_position` and `mart_stock_replenishment`.
7. **Dimension Fields:** None on visual (filtered by `dim_store` and `dim_product`).
8. **DAX Measures:**
   - `[On-Hand Inventory Units]` (`SUM('mart_inventory_position'[on_hand_quantity])`)
   - `[Out of Stock SKUs]` (`COUNTROWS` where `stock_status = "OUT_OF_STOCK"`)
   - `[Low Stock SKUs]` (`COUNTROWS` where `stock_status = "LOW_STOCK"`)
   - `[Replenishment Risk Rate]` (`DIVIDE([Out of Stock SKUs] + [Low Stock SKUs], COUNTROWS('mart_stock_replenishment'), 0)`)
9. **MetricFlow Metric Mapping:** **None (Power BI-only report measures).** `mart_inventory_position` and `mart_stock_replenishment` are outside MetricFlow scope.
10. **Field-Well Configuration:** Add `[On-Hand Inventory Units]`, `[Out of Stock SKUs]`, `[Low Stock SKUs]`, `[Replenishment Risk Rate]` to **Data** (Card new) or **Fields** (Multi-row card).
11. **Format Settings:**
    - **Layout (Card new):** `Grid`, `2 rows × 2 columns`, **Background:** `Off`.
    - **Formats:** On-Hand Units `#,##0.00` (units, **not currency**), Out of Stock SKUs `#,##0`, Low Stock SKUs `#,##0`, Replenishment Risk Rate `0.0%`.
    - **Conditional formatting:** Accent bar or callout color red (`#DC2626`) if `[Out of Stock SKUs] > 0`, amber (`#D97706`) for Low Stock.
    - **General -> Title:** `Off`, **Background:** `Off`.
12. **Sorting:** Fixed 2×2 order (`On-Hand Units`, `Out of Stock SKUs`, `Low Stock SKUs`, `Replenishment Risk Rate`).
13. **Tooltip:** Default.
14. **Slicer Interactions:**
    - **Responds to:** `C` (Region), `D` (Store Type), `E` (Product Category).
    - **DOES NOT respond to:** `B` (Date Range).
15. **Expected Full-Period Value:** `[On-Hand Inventory Units]` = **`4,249,300.26`** units.
16. **Common Mistakes:**
    - Confusing **Current Inventory Balance** (`mart_inventory_position`, as-of snapshot), **Inventory Movements Over Time** (`fct_inventory_movements`, event-level receipts/returns/sales by `movement_date`), and **Replenishment Risk** (`mart_stock_replenishment`, trailing-30d days-of-supply classification).
    - Allowing `Date Range` (`B`) to imply historical inventory balances.

---

## 4. Complete MetricFlow-to-DAX Mapping

> **PBIX Compatibility Note:** All DAX formulas below use unprefixed table names (`'fct_pos_sales'`, `'fct_inventory_movements'`, `'mart_inventory_position'`, `'mart_stock_replenishment'`, `'mart_price_realization'`) matching `retail_analytics_lakehouse.pbix`. If you are building in a model with schema-prefixed tables (as in [dax_measures.dax](file:///D:/dev/retail/retail_analytics_lakehouse/bi_serving/powerbi/dax_measures.dax)), prepend `gold ` to each table name.

### 4.1 Governed MetricFlow Metrics (8 Total)

| MetricFlow Metric | Semantic Model | Power BI DAX Measure | Gold Source Table | Exact DAX Formula |
|---|---|---|---|---|
| `total_gross_sales` | `pos_sales` | `[Recognized Gross Sales]` | `fct_pos_sales` | `CALCULATE ( SUM ( 'fct_pos_sales'[gross_line_amount] ), 'fct_pos_sales'[is_recognized_sale] = TRUE () )` |
| `total_net_sales` | `pos_sales` | `[Recognized Net Sales]` | `fct_pos_sales` | `CALCULATE ( SUM ( 'fct_pos_sales'[net_line_amount] ), 'fct_pos_sales'[is_recognized_sale] = TRUE () )` |
| `total_units_sold` | `pos_sales` | `[Recognized Units Sold]` | `fct_pos_sales` | `CALCULATE ( SUM ( 'fct_pos_sales'[quantity] ), 'fct_pos_sales'[is_recognized_sale] = TRUE () )` |
| `sales_transaction_count` | `pos_sales` | `[Recognized Transactions]` | `fct_pos_sales` | `CALCULATE ( DISTINCTCOUNT ( 'fct_pos_sales'[transaction_id] ), 'fct_pos_sales'[is_recognized_sale] = TRUE () )` |
| `average_selling_price` | `pos_sales` | `[Realized Net Selling Price]` | `fct_pos_sales` | `DIVIDE ( [Recognized Net Sales], [Recognized Units Sold], 0 )` |
| `inventory_receipts_units` | `inventory_movements` | `[Receipt Units]` | `fct_inventory_movements` | `CALCULATE ( SUM ( 'fct_inventory_movements'[signed_quantity] ), 'fct_inventory_movements'[movement_type] = "RECEIPT" )` |
| `inventory_returns_units` | `inventory_movements` | `[Return Units]` | `fct_inventory_movements` | `CALCULATE ( SUM ( 'fct_inventory_movements'[signed_quantity] ), 'fct_inventory_movements'[movement_type] = "RETURN" )` |
| `inventory_sales_depletion_units` | `inventory_movements` | `[Sale Movement Units]` | `fct_inventory_movements` | `CALCULATE ( -SUM ( 'fct_inventory_movements'[signed_quantity] ), 'fct_inventory_movements'[movement_type] = "SALE" )` |

> **Inventory Movement Source Note:** For time-sliced inventory movement analysis (`dim_date[date_day]`), always use `fct_inventory_movements` (`signed_quantity` + `movement_type`) as shown above—matching `sem_inventory_movements.yml`. Note that [dax_measures.dax](file:///D:/dev/retail/retail_analytics_lakehouse/bi_serving/powerbi/dax_measures.dax) also provides `[Receipt Units]`, `[Return Units]`, and `[Sale Movement Units]` summed from `mart_inventory_position` (`receipt_qty`, `return_qty`, `sale_qty`) for global as-of reconciliation.

---

### 4.2 Power BI-Only Report Calculations (Outside MetricFlow)

These **12 measures** are defined exclusively in Power BI / Gold marts and **must not** be presented as MetricFlow semantic metrics:

1. **`[Recognized Discount Amount]`:** `CALCULATE ( SUM ( 'fct_pos_sales'[discount_amount] ), 'fct_pos_sales'[is_recognized_sale] = TRUE () )`
2. **`[Average Basket Value]`:** `DIVIDE ( [Recognized Net Sales], [Recognized Transactions], 0 )`
3. **`[Discount Rate %]`:** `DIVIDE ( [Recognized Discount Amount], [Recognized Gross Sales], 0 )`
4. **`[Catalog List Price (Avg)]`:** `AVERAGE ( 'mart_price_realization'[catalog_price] )`
5. **`[Price Realization %]`:** `DIVIDE ( SUM ( 'mart_price_realization'[net_sales_amount] ), SUMX ( 'mart_price_realization', 'mart_price_realization'[catalog_price] * 'mart_price_realization'[units_sold] ), 0 )`
6. **`[Opening Inventory Units]`:** `SUM ( 'mart_inventory_position'[opening_quantity] )`
7. **`[On-Hand Inventory Units]`:** `SUM ( 'mart_inventory_position'[on_hand_quantity] )`
8. **`[Out of Stock SKUs]`:** `CALCULATE ( COUNTROWS ( 'mart_stock_replenishment' ), 'mart_stock_replenishment'[stock_status] = "OUT_OF_STOCK" )`
9. **`[Low Stock SKUs]`:** `CALCULATE ( COUNTROWS ( 'mart_stock_replenishment' ), 'mart_stock_replenishment'[stock_status] = "LOW_STOCK" )`
10. **`[Replenishment Risk Rate]`:** `DIVIDE ( [Out of Stock SKUs] + [Low Stock SKUs], COUNTROWS ( 'mart_stock_replenishment' ), 0 )`
11. **`[Inventory Balance Variance]`:** `[On-Hand Inventory Units] - ( [Opening Inventory Units] + [Receipt Units] + [Return Units] - [Sale Movement Units] )`
12. **`[Status Banner]`:** `IF ( ABS ( [Inventory Balance Variance] ) > 0.01 || [Out of Stock SKUs] > 0, "WARNING — CHECK INVENTORY VARIANCE OR STOCKOUTS", "HEALTHY — INVENTORY RECONCILED (4,249,300.26 UNITS)" )`

---

## 5. Relationship & Slicer Interaction Matrix

### 5.1 Star-Schema Model Relationships (Model View)

Configure all **11 relationships** in **Model view** with **Single** cross-filter direction and **Active = Yes**. Never enable bidirectional (`Both`) cross-filtering between fact/mart tables.

| # | From Table (Column) | To Table (Column) | Cardinality | Active | Cross-Filter Direction |
|---:|---|---|---:|:---:|---|
| 1 | `dim_date` (`date_day`) | `fct_pos_sales` (`sales_date`) | `1:*` | Yes | `Single` |
| 2 | `dim_date` (`date_day`) | `fct_inventory_movements` (`movement_date`) | `1:*` | Yes | `Single` |
| 3 | `dim_store` (`store_id`) | `fct_pos_sales` (`store_id`) | `1:*` | Yes | `Single` |
| 4 | `dim_store` (`store_id`) | `fct_inventory_movements` (`store_id`) | `1:*` | Yes | `Single` |
| 5 | `dim_store` (`store_id`) | `mart_inventory_position` (`store_id`) | `1:*` | Yes | `Single` |
| 6 | `dim_store` (`store_id`) | `mart_stock_replenishment` (`store_id`) | `1:*` | Yes | `Single` |
| 7 | `dim_product` (`product_id`) | `fct_pos_sales` (`product_id`) | `1:*` | Yes | `Single` |
| 8 | `dim_product` (`product_id`) | `fct_inventory_movements` (`product_id`) | `1:*` | Yes | `Single` |
| 9 | `dim_product` (`product_id`) | `mart_inventory_position` (`product_id`) | `1:*` | Yes | `Single` |
| 10 | `dim_product` (`product_id`) | `mart_stock_replenishment` (`product_id`) | `1:*` | Yes | `Single` |
| 11 | `dim_product_pricing` (`pricing_sk`) | `fct_pos_sales` (`pricing_sk`) | `1:*` | Yes | `Single` |

---

### 5.2 Slicer Interaction Matrix

Configure via **Format -> Edit interactions** with each slicer selected:

| Slicer | Sales KPIs (`F–I`) | Sales Trend (`J`) | Region (`K`) | Category (`L`) | Store Table (`M`) | Current Inventory (`N`) |
|---|---|---|---|---|---|---|
| **Date (`B`)** | Yes | Yes | Yes | Yes | Yes | **No** *(None)* |
| **Region (`C`)** | Yes | Yes | Yes | Yes | Yes | Yes |
| **Store Type (`D`)** | Yes | Yes | Yes | Yes | Yes | Yes |
| **Product Category (`E`)** | Yes | Yes | Yes | Yes | Yes | Yes |

> **Why Date -> Current Inventory = No:** `mart_inventory_position` and `mart_stock_replenishment` hold current as-of balances without a date key. Explicitly setting **None** prevents misleading UI state and ensures no accidental cross-filtering if a secondary date-bound visual is added later.

---

## 6. Validation Baselines & Reconciliation

With **all slicers cleared** (full period `2026-01-01` to `2026-03-31`), verify every metric matches the Databricks Gold warehouse baseline:

| Metric | Expected Full-Period Value | Unit / Format |
|---|---:|---|
| **Recognized Gross Sales** | `66,950,600.25` | PHP (`₱`) |
| **Recognized Net Sales** | `66,950,600.25` | PHP (`₱`) |
| **Recognized Units Sold** | `240,490.58` | Units (not currency) |
| **Recognized Transactions** | `11,484` | Whole number |
| **Realized Net Selling Price** | Approximately `278.392` | PHP / unit |
| **Receipt Units** | `913.84` | Units (not currency) |
| **Return Units** | `11.00` | Units (not currency) |
| **Sale Movement Units** | `240,490.58` | Units (not currency) |
| **On-Hand Inventory Units** | `4,249,300.26` | Units (not currency) |

- **Inventory Reconciliation Invariant (Physical Quantities, Not Monetary):**
  `4,488,866.00 (Opening) + 913.84 (Receipts) + 11.00 (Returns) - 240,490.58 (Sale Movements) = 4,249,300.26 (On-Hand Inventory Units)` (`[Inventory Balance Variance] = 0.00`).
- **Known POS Rounding Delta:**
  - Unrounded source net sales: `66,950,600.2414`
  - Silver/Gold line-rounded net sales (`ROUND_HALF_EVEN`): `66,950,600.25`
  - Documented difference: **`+0.0086`** (expected and preserved by `assert_pos_sales_reconciles.sql`).

---

## 7. Final Build Sequence Checklist

Execute in this exact order inside Power BI Desktop:

1. **Verify report page dimensions:** Open **Format page -> Canvas settings** -> set `16:9` (`1280 × 720 px`) or `Custom` (`1920 × 1080 px`).
2. **Apply the clean PNG background:** **Format page -> Canvas background -> Image -> Browse** (`a_clean_dashboard_background_layout_graphic_for_a.png`), **Image fit:** `Fill`, **Transparency:** `0%`.
3. **Verify and lock background placement:** Confirm the Canvas background sits behind all visuals and Wallpaper is solid white (`0%` transparency).
4. **Add the header:** Confirm the pre-rendered PNG header (`Retail Performance Overview`) is crisp; optionally add a transparent reporting-context Text box in the top-right wave area.
5. **Configure all four slicers (`B–E`):** `Page 2` of `retail_analytics_lakehouse.pbix` already contains four draft slicers for `B–E`. Inspect the existing slicers first via **View -> Selection**, reposition and resize them to match the documented coordinates in Table 2.1, and update their fields (`dim_date[date_day]`, `dim_store[region]`, `dim_store[store_type]`, `dim_product[category_name]`) and formatting (`Between` with `Slider = Off` for `B`, `Dropdown` for `C–E`, `Headers Off`, `Background Off`). Do **not** create duplicate slicers unless an existing slicer is missing or unusable.
6. **Add the four governed KPI cards (`F–I`):** Place `[Recognized Net Sales]`, `[Recognized Units Sold]`, `[Recognized Transactions]`, and `[Realized Net Selling Price]` inside the 4 Row-1 light-blue value pills.
7. **Add Daily Sales Trend (`J`):** Place the Line & clustered column chart (or Line chart) in Row 2 using `dim_date[date_day]` (continuous, non-hierarchy) and `[Recognized Net Sales]`.
8. **Add Sales by Region (`K`):** Place the Clustered bar chart in Row 3 Left (`dim_store[region]`, `[Recognized Net Sales]`, sorted descending).
9. **Add Sales by Category (`L`):** Place the Clustered bar chart in Row 3 Right (`dim_product[category_name]`, `[Recognized Net Sales]`, sorted descending).
10. **Add Store Performance table (`M`):** Place the Table in Row 4 Left using `dim_store` columns + dynamic `fct_pos_sales` DAX measures, sorted descending by `[Recognized Net Sales]`.
11. **Add Inventory Health (`N`):** Place the 2×2 Card (new) or Multi-row card in Row 4 Right (`[On-Hand Inventory Units]`, `[Out of Stock SKUs]`, `[Low Stock SKUs]`, `[Replenishment Risk Rate]`).
12. **Add optional inventory movement visuals (if layout permits / secondary page):** Use `fct_inventory_movements` (`[Receipt Units]`, `[Return Units]`, `[Sale Movement Units]`) by `dim_date[date_day]` or `movement_type`.
13. **Configure interactions:** Use **Format -> Edit interactions** to ensure Date Slicer (`B`) has **None** on Inventory Health (`N`), while Region (`C`), Store Type (`D`), and Category (`E`) filter all visuals.
14. **Format and align all visuals:** Use **Format visual -> General -> Properties -> Position & Size** to snap every visual cleanly inside its PNG placeholder with **Background = Off**.
15. **Validate metrics against warehouse totals:** Clear all slicers and verify every value matches Section 6 (`66,950,600.25`, `240,490.58`, `11,484`, `~278.392`, `4,249,300.26`).
16. **Save the PBIX:** Press `Ctrl+S` to save `bi_serving/powerbi/retail_analytics_lakehouse.pbix`.
17. **Perform final dashboard quality review:** Test each slicer (`B–E`), confirm `Inventory Health` (`N`) ignores Date (`B`) and responds to `C–E`, and verify no overlapping labels or clipped decimals.

---

## 8. Troubleshooting Guide

| Symptom | Likely Cause | Fix |
|---|---|---|
| **Background PNG looks washed out or invisible** | Canvas background **Transparency** is set to `100%` (Power BI default). | **Format page -> Canvas background -> Transparency = `0%`**. |
| **Visuals have white boxes covering PNG card borders** | Visual **Background** is `On` (`0%` transparency). | **Format visual -> General -> Effects -> Background = Off**. |
| **Net Sales or Transactions are too high** | Missing `is_recognized_sale = TRUE()` filter or using `COUNTROWS` instead of `DISTINCTCOUNT(transaction_id)`. | Verify DAX uses `[Recognized Net Sales]` and `[Recognized Transactions]`. |
| **Product Category slicer does not filter Daily Trend or Store Table** | Visual was bound to `mart_daily_sales` or `mart_store_performance` instead of `fct_pos_sales` DAX measures. | Replace mart columns with dynamic DAX measures over `fct_pos_sales`. |
| **Date slicer breaks or empties Inventory Health** | `mart_inventory_position` / `mart_stock_replenishment` has no date column or improper interaction. | Select Date Slicer -> **Format -> Edit interactions -> None** on Inventory Health (`N`). |
| **Units Sold or On-Hand Inventory shows `₱` currency symbol** | Measure formatted as Currency instead of Decimal Number. | Set format to `#,##0.00` (units only). |
| **Store / Product slicer does not filter Inventory Health** | Missing relationship between `dim_store` / `dim_product` and `mart_stock_replenishment` or `mart_inventory_position`. | Verify all 11 relationships in **Model view** (Section 5.1). |
