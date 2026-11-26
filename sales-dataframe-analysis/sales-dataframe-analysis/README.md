# Sales Data Processing and Business Intelligence Using Spark DataFrames

**Big Data Analytics (23AID302) - Assignment 2: DataFrame Operations and Spark Architecture**

A Scala + Apache Spark application that analyses retail sales transactions from multiple store locations with
**Spark DataFrames**: data quality checks, revenue by category, product and location, high-value transactions, and
further grouping / aggregation / sorting / filtering. It then compares RDDs with DataFrames on the same query
(results, time, shuffle size, memory), examines the execution plan and DAG in the Spark UI, and demonstrates lazy
evaluation and the Catalyst optimizer using the real plans Spark produced.

| | |
|---|---|
| Language / build | Scala 2.12.18, sbt 1.9.9 |
| Framework | Apache Spark 3.5.10 (`spark-sql`: DataFrame API, Spark SQL, Catalyst, AQE) |
| Dataset | [`data/sales_transactions.csv`](data/sales_transactions.csv) - 9,994 transactions, 1.5 MB, prepared from the Kaggle *Superstore* dataset |
| Output of all operations | [`output/console_output.txt`](output/console_output.txt) and [`output/prepare_dataset_output.txt`](output/prepare_dataset_output.txt) |
| Spark UI screenshots | [`docs/images/`](docs/images) - taken from the same run as the console output |

---

## Contents

1. [Assignment tasks and where they are implemented](#1-assignment-tasks-and-where-they-are-implemented)
2. [Project structure](#2-project-structure)
3. [Dataset](#3-dataset)
4. [How to run](#4-how-to-run)
5. [Results of all analytical operations (Tasks 2-4)](#5-results-of-all-analytical-operations-tasks-2-4)
6. [Task 5 - RDD vs DataFrame](#6-task-5---rdd-vs-dataframe)
7. [Task 6 - Execution plan and DAG in the Spark UI](#7-task-6---execution-plan-and-dag-in-the-spark-ui)
8. [Task 7 - Lazy evaluation and query optimisation](#8-task-7---lazy-evaluation-and-query-optimisation)
9. [Troubleshooting](#9-troubleshooting)
10. [References](#10-references)

---

## 1. Assignment tasks and where they are implemented

| # | Task | Implementation | Result |
|---|------|----------------|--------|
| 1 | CSV dataset with Transaction ID, Product Name, Category, Store Location, Quantity Sold, Unit Price, Transaction Date | [`PrepareDataset.scala`](src/main/scala/bda/assignment2/PrepareDataset.scala) | `data/sales_transactions.csv` |
| 2 | Spark DataFrame from the CSV | `spark.read.schema(TransactionSchema).csv(...)` with PERMISSIVE mode + corrupt-record column | 9,994 rows, 0 jobs until the first action |
| 3a | Schema and structure | `printSchema`, `dtypes`, `show`, `describe` | 14 typed columns |
| 3b | Missing or invalid values | null / blank counts per column, rule checks, duplicate and ID-reuse detection, then cleaning | 0 missing; 273 names with bad spacing, 1 duplicate line, 32 reused product IDs |
| 3c | Total sales amount per transaction | `withColumn("total_sales", quantity x unit_price x (1 - discount))` | total revenue Rs 190.64 million |
| 3d | Revenue by product category | `groupBy("category").agg(sum(...))` | Technology leads (36.4 %) |
| 3e | Top 5 best-selling products | `groupBy("product_name")` -> `orderBy(desc("units_sold"))` -> `limit(5)` | Staples (215 units) |
| 3f | Location-wise revenue | by region, state and store location (city + state) | West leads (31.6 %) |
| 3g | Transactions above Rs 10,000 | `filter(col("total_sales") > 10000)` | 3,441 transactions = 89.9 % of revenue |
| 4 | Grouping, aggregation, sorting, filtering | yearly trend, window ranking, pivot, discount bands, HAVING-style filter | Section 5 |
| 5 | Compare RDDs and DataFrames | same query both ways at 1x and 100x scale: results, time, shuffle bytes, cache size | Section 6 |
| 6 | Execution plan and DAG in the Spark UI | `explain("formatted")`, jobs/stages captured by a `SparkListener`, 6 Spark UI screenshots | Section 7 |
| 7 | Lazy evaluation and Spark's optimisation | job counts, analyzed vs optimized vs physical plans, pushdown, pruning, constant folding, SQL = API, AQE | Section 8 |

---

## 2. Project structure

```text
sales-dataframe-analysis/
|-- build.sbt                          Scala 2.12.18, spark-sql 3.5.10, forked run with the JDK 17+ flags Spark needs
|-- project/build.properties
|-- data/
|   |-- sales_transactions.csv         the dataset used by the analysis (Task 1 output)
|   `-- raw/Sample - Superstore.csv    original Kaggle download, kept unchanged
|-- src/main/scala/bda/assignment2/
|   |-- PrepareDataset.scala           Task 1 - builds the CSV with the required attributes
|   |-- SalesAnalysis.scala            Tasks 2-7 - main program
|   |-- SparkJobMonitor.scala          SparkListener: counts jobs, records stages and shuffle bytes (evidence)
|   `-- Report.scala                   console formatting helpers
|-- src/main/resources/log4j2.properties
|-- output/                            console output of the documented runs
`-- docs/images/                       Spark UI screenshots
```

---

## 3. Dataset

**Source:** *Superstore Dataset* on Kaggle, https://www.kaggle.com/datasets/vivek468/superstore-dataset-final
("Sample - Superstore.csv"). It contains 9,994 order lines from a retail chain with 604 store locations (city + state) in
4 regions of the United States, covering 2014-2017, with 21 columns.

**Problems with the raw file**, all handled by `PrepareDataset`:

* **Encoding.** The file is Windows-1252, not UTF-8. It contains curly quotes, accented letters and non-breaking
  spaces. Reading it as UTF-8 corrupts 278 product names, and reading it as ISO-8859-1 turns the curly quotes into
  control characters. It is read with `option("encoding", "windows-1252")` and written out as UTF-8.
* **No Unit Price column.** The file stores the discounted line total (`Sales`). The list price per unit is derived
  exactly as `unit_price = Sales / (Quantity x (1 - Discount))`. The check printed below confirms that
  `Quantity x unit_price x (1 - Discount)` reproduces every recorded `Sales` value (maximum error 3.6 x 10^-12).
* **Currency.** Amounts are in US dollars, while the assignment asks for a Rs 10,000 threshold. All amounts are
  converted at a **fixed rate of Rs 83 per US$** (the constant `UsdToInr` in `PrepareDataset.scala`).

**Prepared file `data/sales_transactions.csv`**, with the 7 required attributes plus supporting columns:

| Required attribute | Column | Raw source |
|---|---|---|
| Transaction ID | `transaction_id` | `Row ID` - one row per order line, unique |
| Product Name | `product_name` | `Product Name` |
| Category | `category` | `Category` (also `sub_category`) |
| Store Location | `store_location` | `City` (also `state`, `region`) |
| Quantity Sold | `quantity_sold` | `Quantity` |
| Unit Price | `unit_price` (Rs) | `Sales / (Quantity x (1 - Discount)) x 83` |
| Transaction Date | `transaction_date` (yyyy-MM-dd) | `Order Date` (M/d/yyyy) |
| *(supporting)* | `order_id`, `product_id`, `discount`, `profit` (Rs) | `Order ID`, `Product ID`, `Discount`, `Profit x 83` |

Only the encoding is repaired. The real data-quality problems are **kept on purpose** so that Task 3 can find and
clean them. Output of `sbt "runMain bda.assignment2.PrepareDataset"`:

```text
Raw file            : data/raw/Sample - Superstore.csv (9994 rows, 21 columns, windows-1252)
Prepared file       : data/sales_transactions.csv (9994 rows, 14 columns, UTF-8)
Columns             : transaction_id, order_id, transaction_date, product_id, product_name, category, sub_category, store_location, state, region, quantity_sold, unit_price, discount, profit
Currency            : US$ x 83.0 = Rs
Unit price check    : max |Quantity x UnitPrice x (1 - Discount) - Sales| = 3.64e-12 (US$)
```

---

## 4. How to run

**Prerequisites:** JDK 17 (11 also works; the documented run used JDK 21) and sbt 1.9+ (https://www.scala-sbt.org/download).
sbt downloads Scala and Spark itself.

```bash
git clone https://github.com/<your-username>/sales-dataframe-analysis.git
cd sales-dataframe-analysis
sbt run                                       # Tasks 2-7 on data/sales_transactions.csv (local[4])
sbt "run --keep-alive"                        # same, then keeps the Spark UI open at http://localhost:4040
sbt "runMain bda.assignment2.PrepareDataset"  # Task 1 - rebuilds the CSV from data/raw (already included)
```

**With spark-submit:**

```bash
sbt package
spark-submit --class bda.assignment2.SalesAnalysis --master "local[4]" --driver-memory 2g \
  target/scala-2.12/sales-dataframe-analysis_2.12-1.0.0.jar data/sales_transactions.csv
```

**IntelliJ IDEA:** open the folder as an sbt project and use `run` in the sbt shell. If you use the green Run button
instead, copy the `--add-opens ...` options from `build.sbt` into *Run Configuration -> VM options*.

A full run takes about one minute. Most of that is the RDD vs DataFrame benchmark on about 1 million rows.

---

## 5. Results of all analytical operations (Tasks 2-4)

All excerpts are copied from [`output/console_output.txt`](output/console_output.txt) (Spark 3.5.10, local[4]). All
amounts are in rupees.

### Task 2 - DataFrame created from the CSV

```text

```

### Task 3.1 - Schema and structure

```text
root
 |-- transaction_id: integer (nullable = true)
 |-- order_id: string (nullable = true)
 |-- transaction_date: date (nullable = true)
 |-- product_id: string (nullable = true)
 |-- product_name: string (nullable = true)
 |-- category: string (nullable = true)
 |-- sub_category: string (nullable = true)
 |-- store_location: string (nullable = true)
 |-- state: string (nullable = true)
 |-- region: string (nullable = true)
 |-- quantity_sold: integer (nullable = true)
 |-- unit_price: double (nullable = true)
 |-- discount: double (nullable = true)
 |-- profit: double (nullable = true)

  Rows         : 9994
  Columns      : 14
  Column types : 1 x DateType, 2 x IntegerType, 3 x DoubleType, 8 x StringType
```

The full output also shows the first 5 records and `describe()` statistics.

### Task 3.2 - Missing and invalid values

```text
  Missing values per column (a value that fails type conversion is also read as null):
  +------------------+--------+-------------------+---------------+
  | Column           | Type   | Null / unparsable | Blank strings |
  +------------------+--------+-------------------+---------------+
  | transaction_id   | int    |                 0 |             - |
  | order_id         | string |                 0 |             0 |
  | transaction_date | date   |                 0 |             - |
  | product_id       | string |                 0 |             0 |
  | product_name     | string |                 0 |             0 |
  | category         | string |                 0 |             0 |
  | sub_category     | string |                 0 |             0 |
  | store_location   | string |                 0 |             0 |
  | state            | string |                 0 |             0 |
  | region           | string |                 0 |             0 |
  | quantity_sold    | int    |                 0 |             - |
  | unit_price       | double |                 0 |             - |
  | discount         | double |                 0 |             - |
  | profit           | double |                 0 |             - |
  +------------------+--------+-------------------+---------------+

  Validity checks:
  +--------------------+---------------------------------------+------------+--------------------------------------+
  | Check              | Rule                                  |    Flagged | Action                               |
  +--------------------+---------------------------------------+------------+--------------------------------------+
  | Missing values     | any column is null                    |          0 | rows with nulls would be dropped     |
  | Malformed CSV rows | _corrupt_record is not null           |          0 | -                                    |
  | Quantity           | quantity_sold <= 0                    |          0 | would be dropped                     |
  | Unit price         | unit_price <= 0                       |          0 | would be dropped                     |
  | Discount           | discount < 0 or >= 1                  |          0 | would be dropped                     |
  | Date               | transaction_date in the future        |          0 | would be dropped                     |
  | Product name text  | non-breaking / repeated / edge spaces |        273 | normalised                           |
  | Duplicate lines    | identical except transaction_id       | 1 group(s) | keep lowest transaction_id           |
  | Product ID reuse   | one product_id, several names         |     32 IDs | reported; analysis uses product_name |
  +--------------------+---------------------------------------+------------+--------------------------------------+
  > Dates run from 2014-01-03 to 2017-12-30. 225 product names contain non-breaking spaces (U+00A0)
    carried over from the original Windows-1252 export. 1871 lines have negative profit: these are
    genuine loss-making sales, not invalid data, so they are kept.

  Duplicated order line(s):
+---------------+--------------+----------------+-------------------------------------------------------------------------------+-------------+----------+------+
|transaction_ids|order_id      |transaction_date|product_name                                                                   |quantity_sold|unit_price|copies|
+---------------+--------------+----------------+-------------------------------------------------------------------------------+-------------+----------+------+
|[3406, 3407]   |US-2014-150119|2014-04-23      |Global Leather Highback Executive Chair with Pneumatic Height Adjustment, Black|2            |16681.34  |2     |
+---------------+--------------+----------------+-------------------------------------------------------------------------------+-------------+----------+------+

  Product IDs reused for different products (3 of 32 shown):
+---------------+-----------------------------------------------------------------------------------------+
|     product_id|                                                                            product_names|
+---------------+-----------------------------------------------------------------------------------------+
|FUR-BO-10002213|[DMI Eclipse Executive Suite Bookcases, Sauder Forest Hills Library, Woodland Oak Finish]|
|FUR-CH-10001146|                  [Global Task Chair, Black, Global Value Mid-Back Manager's Chair, Gray]|
|FUR-FU-10001473|        [DAX Wood Document Frame, Eldon Executive Woodline II Desk Accessories, Mahogany]|
+---------------+-----------------------------------------------------------------------------------------+
only showing top 3 rows
```

**Cleaning applied:** rows with nulls or rule violations are dropped (there are none); product names are normalised
(non-breaking spaces replaced, repeated spaces collapsed, ends trimmed); the duplicated line is removed with a window
function (`row_number()` over the identical columns, keeping the lowest `transaction_id`). The result is
**9,993 clean rows**, cached as the view `sales_clean`. The 1,871 lines with negative profit are genuine
loss-making sales, not invalid data, so they are kept.

### Task 3.3 - Total sales amount for each transaction

`total_sales = quantity_sold x unit_price x (1 - discount)`, plus `gross_amount` and `discount_amount`.

```text
+--------------+-----------------------------------+-------------+----------+--------+------------+---------------+-----------+
|transaction_id|                       product_name|quantity_sold|unit_price|discount|gross_amount|discount_amount|total_sales|
+--------------+-----------------------------------+-------------+----------+--------+------------+---------------+-----------+
|             1|  Bush Somerset Collection Bookcase|            2|  10871.34|     0.0|    21742.68|            0.0|   21742.68|
|             2|Hon Deluxe Fabric Upholstered St...|            3|  20250.34|     0.0|    60751.02|            0.0|   60751.02|
|             3|Self-Adhesive Address Labels for...|            2|    606.73|     0.0|     1213.46|            0.0|    1213.46|
|             4|Bretford CR4500 Series Slim Rect...|            5|  28901.43|    0.45|   144507.15|       65028.22|   79478.93|
|             5|     Eldon Fold 'N Roll Cart System|            2|   1160.34|     0.2|     2320.68|         464.14|    1856.54|
|             6|Eldon Expressions Wood and Plast...|            7|    579.34|     0.0|     4055.38|            0.0|    4055.38|
|             7|                         Newell 322|            4|    151.06|     0.0|      604.24|            0.0|     604.24|
|             8|     Mitel 5320 IP Phone VoIP phone|            6|  15686.17|     0.2|    94117.02|        18823.4|   75293.62|
|             9|DXL Angle-View Binders with Lock...|            3|    639.93|     0.2|     1919.79|         383.96|    1535.83|
|            10|   Belkin F5C206VTEL 6 Outlet Surge|            5|   1907.34|     0.0|      9536.7|            0.0|     9536.7|
+--------------+-----------------------------------+-------------+----------+--------+------------+---------------+-----------+
only showing top 10 rows

  Total revenue (all transactions) : Rs 190,644,317.52
  Average sale per transaction     : Rs 19,077.79
  Smallest / largest transaction   : Rs 36.85 / Rs 1,878,993.84
  Total discount given             : Rs 47,028,928.12
```

### Task 3.4 - Revenue by product category

```text
+---------------+------------+----------+-------------+---------+-------------+----------+
|category       |transactions|units_sold|revenue_inr  |share_pct|profit_inr   |margin_pct|
+---------------+------------+----------+-------------+---------+-------------+----------+
|Technology     |1847        |6939      |69,400,784.73|36.4     |12,072,760.78|17.4      |
|Furniture      |2120        |8026      |61,562,629.24|32.3     |1,532,456.59 |2.5       |
|Office Supplies|6026        |22906     |59,680,903.55|31.3     |10,166,737.65|17.0      |
+---------------+------------+----------+-------------+---------+-------------+----------+
```

### Task 3.5 - Top five best-selling products

```text
  By units sold (ties broken by revenue):
+--------------------------+----------+------+-----------+
|product_name              |units_sold|orders|revenue_inr|
+--------------------------+----------+------+-----------+
|Staples                   |215       |46    |62,704.02  |
|Staple envelope           |170       |48    |140,005.40 |
|Easy-staple paper         |150       |46    |207,847.95 |
|Staples in misc. colors   |86        |19    |39,741.39  |
|KI Adjustable-Height Table|74        |18    |377,869.20 |
+--------------------------+----------+------+-----------+

  For comparison - top five by revenue:
+---------------------------------------------------------------------------+----------+------+------------+
|product_name                                                               |units_sold|orders|revenue_inr |
+---------------------------------------------------------------------------+----------+------+------------+
|Canon imageCLASS 2200 Advanced Copier                                      |20        |5     |5,112,785.39|
|Fellowes PB500 Electric Punch Plastic Comb Binding Machine with Manual Bind|31        |10    |2,278,630.87|
|Cisco TelePresence System EX90 Videoconferencing Unit                      |6         |1     |1,878,993.84|
|HON 5400 Series Task Chairs for Big and Tall                               |39        |8     |1,815,257.81|
|GBC DocuBind TL300 Electric Binding System                                 |37        |11    |1,645,348.77|
+---------------------------------------------------------------------------+----------+------+------------+
```

"Best-selling" is measured in units sold, with ties broken by revenue. The revenue ranking is shown as well, because the products selling the
most units (staples, envelopes) are cheap, while the highest earners are copiers and binding machines.

### Task 3.6 - Location-wise revenue

```text
  By region:
+-------+---------------+------------+-------------+---------+------------+
|region |store_locations|transactions|revenue_inr  |share_pct|profit_inr  |
+-------+---------------+------------+-------------+---------+------------+
|West   |170            |3203        |60,212,999.44|31.6     |8,998,731.63|
|East   |114            |2847        |56,315,489.15|29.5     |7,597,392.04|
|Central|186            |2323        |41,602,910.86|21.8     |3,295,628.35|
|South  |134            |1620        |32,512,918.07|17.1     |3,880,203.00|
+-------+---------------+------------+-------------+---------+------------+

  Top 10 states:
+------------+------------+-------------+-------------+
|state       |transactions|revenue_inr  |profit_inr   |
+------------+------------+-------------+-------------+
|California  |2001        |37,988,073.39|6,339,655.46 |
|New York    |1128        |25,802,730.46|6,145,199.75 |
|Texas       |985         |14,125,607.71|-2,135,536.55|
|Washington  |506         |11,507,225.43|2,772,420.21 |
|Pennsylvania|587         |9,670,488.94 |-1,291,476.60|
|Florida     |383         |7,426,317.75 |-282,141.98  |
|Illinois    |492         |6,653,786.39 |-1,046,454.53|
|Ohio        |468         |6,472,071.46 |-1,407,623.36|
|Michigan    |255         |6,330,377.97 |2,030,444.66 |
|Virginia    |224         |5,862,847.76 |1,543,629.88 |
+------------+------------+-------------+-------------+

  Top 10 of the 604 store locations (city + state, because e.g. several states have a 'Springfield'):
+--------------+------------+------------+-------------+
|store_location|state       |transactions|revenue_inr  |
+--------------+------------+------------+-------------+
|New York City |New York    |915         |21,278,557.30|
|Los Angeles   |California  |747         |14,595,661.29|
|Seattle       |Washington  |428         |9,921,881.60 |
|San Francisco |California  |510         |9,351,534.64 |
|Philadelphia  |Pennsylvania|537         |9,053,392.17 |
|Houston       |Texas       |377         |5,353,895.10 |
|Chicago       |Illinois    |314         |4,028,781.87 |
|San Diego     |California  |170         |3,944,245.42 |
|Detroit       |Michigan    |115         |3,523,096.35 |
|Jacksonville  |Florida     |75          |3,248,066.23 |
+--------------+------------+------------+-------------+
```

Store locations are grouped by city **and** state, because several states have a city with the same name (for
example Springfield). Texas, Pennsylvania, Illinois, Ohio and Florida are among the top revenue states but make a loss.

### Task 3.7 - Transactions above Rs 10,000

```text
  Transactions above Rs 10,000 : 3441 of 9993 (34.4 % of transactions)
  Revenue from them            : Rs 171,434,521.17 (89.9 % of revenue)

  The 10 largest:
+--------------+----------------+------------------------------+---------------+--------------+-------------+----------+--------+-----------+
|transaction_id|transaction_date|                  product_name|       category|store_location|quantity_sold|unit_price|discount|total_sales|
+--------------+----------------+------------------------------+---------------+--------------+-------------+----------+--------+-----------+
|          2698|      2014-03-18|Cisco TelePresence System E...|     Technology|  Jacksonville|            6| 626331.28|     0.5| 1878993.84|
|          6827|      2016-10-02|Canon imageCLASS 2200 Advan...|     Technology|     Lafayette|            5| 290499.17|     0.0| 1452495.85|
|          8154|      2017-03-23|Canon imageCLASS 2200 Advan...|     Technology|       Seattle|            4| 290499.17|     0.0| 1161996.68|
|          2624|      2017-10-22|Canon imageCLASS 2200 Advan...|     Technology| New York City|            4| 290499.17|     0.2|  929597.34|
|          4191|      2017-11-17|Canon imageCLASS 2200 Advan...|     Technology|        Newark|            3| 290499.17|     0.0|  871497.51|
|          9040|      2016-12-17|GBC Ibimaster 500 Manual Pr...|Office Supplies|       Detroit|           13|  63161.34|     0.0|  821097.42|
|          4099|      2014-09-23|Ibico EPK-21 Electric Bindi...|Office Supplies|   Minneapolis|            5| 156869.17|     0.0|  784345.85|
|          4278|      2016-04-16|3D Systems Cube Printer, 2n...|     Technology|      Lakewood|            7| 107899.17|     0.0|  755294.19|
|          8489|      2016-02-02|HP Designjet T520 Inkjet La...|     Technology|     Arlington|            5| 145249.17|     0.0|  726245.85|
|          6426|      2016-05-23|Canon imageCLASS 2200 Advan...|     Technology|  Philadelphia|            4| 290499.17|     0.4|  697198.01|
+--------------+----------------+------------------------------+---------------+--------------+-------------+----------+--------+-----------+
only showing top 10 rows

  High-value transactions per category:
+---------------+------------+-------------+
|category       |transactions|revenue_inr  |
+---------------+------------+-------------+
|Furniture      |1256        |58,419,747.60|
|Office Supplies|1112        |47,444,335.27|
|Technology     |1073        |65,570,438.30|
+---------------+------------+-------------+
```

### Task 4 - Grouping, aggregation, sorting and filtering

```text
  +------+--------+-------------+---------------+-------------------------+--------------+--------+
  | Year | Orders | Order lines |  Revenue (Rs) | Growth vs previous year |  Profit (Rs) | Margin |
  +------+--------+-------------+---------------+-------------------------+--------------+--------+
  | 2014 |    969 |        1992 | 40,169,188.50 |                       - | 4,113,150.78 | 10.2 % |
  | 2015 |   1038 |        2102 | 39,054,198.15 |                  -2.8 % | 5,114,344.44 | 13.1 % |
  | 2016 |   1315 |        2587 | 50,564,064.65 |                 +29.5 % | 6,788,999.53 | 13.4 % |
  | 2017 |   1687 |        3312 | 60,856,866.22 |                 +20.4 % | 7,755,460.27 | 12.7 % |
  +------+--------+-------------+---------------+-------------------------+--------------+--------+

--- 4.2  Top 3 products in every category          window: dense_rank() over (partition by category order by revenue desc) 
+---------------+----+---------------------------------------------------------------------------+-----+------------+
|category       |rank|product_name                                                               |units|revenue_inr |
+---------------+----+---------------------------------------------------------------------------+-----+------------+
|Furniture      |1   |HON 5400 Series Task Chairs for Big and Tall                               |39   |1,815,257.81|
|Furniture      |2   |Riverside Palais Royal Lawyers Bookcase, Royale Cherry Finish              |24   |1,295,710.14|
|Furniture      |3   |Bretford Rectangular Conference Table Tops                                 |46   |1,078,609.20|
|Office Supplies|1   |Fellowes PB500 Electric Punch Plastic Comb Binding Machine with Manual Bind|31   |2,278,630.87|
|Office Supplies|2   |GBC DocuBind TL300 Electric Binding System                                 |37   |1,645,348.77|
|Office Supplies|3   |GBC Ibimaster 500 Manual ProClick Binding System                           |48   |1,579,033.48|
|Technology     |1   |Canon imageCLASS 2200 Advanced Copier                                      |20   |5,112,785.39|
|Technology     |2   |Cisco TelePresence System EX90 Videoconferencing Unit                      |6    |1,878,993.84|
|Technology     |3   |Hewlett Packard LaserJet 3310 Copier                                       |38   |1,563,693.94|
+---------------+----+---------------------------------------------------------------------------+-----+------------+


--- 4.3  Category x region revenue matrix          groupBy(category).pivot(region) -----------------
+---------------+----------+----------+----------+----------+
|category       |Central   |East      |South     |West      |
+---------------+----------+----------+----------+----------+
|Furniture      |13,595,165|17,264,816|9,735,791 |20,966,858|
|Office Supplies|13,863,192|17,057,833|10,429,059|18,330,820|
|Technology     |14,144,554|21,992,840|12,348,068|20,915,322|
+---------------+----------+----------+----------+----------+


--- 4.4  Effect of discounts on profit          derived column + groupBy + sort --------------------
+-------------+------------+-------------+-------------+----------+
|discount_band|transactions|revenue_inr  |profit_inr   |margin_pct|
+-------------+------------+-------------+-------------+----------+
|no discount  |4798        |90,296,403.01|26,641,971.73|29.5      |
|1 - 20 %     |3803        |70,261,345.80|8,365,195.00 |11.9      |
|21 - 40 %    |459         |19,410,091.68|-2,971,848.64|-15.3     |
|above 40 %   |933         |10,676,477.03|-8,263,363.07|-77.4     |
+-------------+------------+-------------+-------------+----------+


--- 4.5  Loss-making sub-categories          groupBy + filter on the aggregate (SQL HAVING) + sort ascending 
  +--------------+--------------+---------------+---------------+------------------+
  | Sub-category | Transactions |  Revenue (Rs) |   Profit (Rs) | Average discount |
  +--------------+--------------+---------------+---------------+------------------+
  | Tables       |          319 | 17,178,139.22 | -1,471,214.89 |           26.1 % |
  | Bookcases    |          228 |  9,535,039.67 |   -288,222.10 |           21.1 % |
  | Supplies     |          190 |  3,873,903.65 |    -98,695.15 |            7.7 % |
  +--------------+--------------+---------------+---------------+------------------+
  > Insight: margins fall steeply as discounts rise and every band above 20 % discount loses money
    (4.4). Loss-making sub-categories sold at an average discount above 20 %: Tables (26.1 %),
    Bookcases (21.1 %). Supplies (7.7 %) loses money despite a low average discount, so discounting
    alone does not explain every loss.
```

| Analysis | Operations used |
|---|---|
| 4.1 Yearly performance | `groupBy(year(...))`, `countDistinct`, `sum`, `orderBy` |
| 4.2 Top 3 products per category | `groupBy` + window `dense_rank()` over `partitionBy("category").orderBy(desc("revenue"))` + `filter(rank <= 3)` |
| 4.3 Category x region matrix | `groupBy("category").pivot("region")` |
| 4.4 Discount bands | derived column with `when(...)`, `groupBy`, ratio column, custom sort order |
| 4.5 Loss-making sub-categories | `groupBy` + `filter` on an aggregate (SQL `HAVING`) + ascending sort |

---

## 6. Task 5 - RDD vs DataFrame

### Data representation and processing

| Aspect | RDD | DataFrame |
|---|---|---|
| Data representation | distributed collection of JVM objects (here `SaleRecord`) | distributed table of rows with named, typed columns |
| Schema | unknown to Spark - it exists only in your code | known to Spark (`printSchema`) and used for optimisation |
| In-memory format | Java objects (object headers, pointers, `String` objects) | Tungsten binary rows; the cache is columnar and compressed |
| API style | functional lambdas: `map`, `filter`, `reduceByKey` | declarative: `select`, `filter`, `groupBy`, `agg`, SQL |
| Optimisation | none - the lambdas run exactly as written | Catalyst optimizer, whole-stage code generation, Adaptive Query Execution |
| Type safety | at compile time (case-class fields) | column names checked when the plan is analysed |
| Best suited to | unstructured data, fine-grained control | structured data, aggregation, SQL-style analytics |

### The same query both ways, executed and measured

The same query (revenue and units per category) was run as an RDD and as a DataFrame. This was done on the clean
data (1x) and on the data replicated 100 times (999,300 rows), with both versions cached in memory. Each figure is the median
of 5 timed runs after a warm-up run.

```text
  RDD:        salesRdd.map(r => (r.category, (r.totalSales, r.quantity.toLong)))
                     .reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2))
                     .collect()                         // then sorted by revenue on the driver

  DataFrame:  salesDf.groupBy("category")
                    .agg(sum("total_sales").as("revenue"), sum("quantity_sold").as("units"))
                    .collect()                          // then sorted by revenue on the driver

  +-----------------+------------------+------------------------+-----------+-----------------+
  | Category        | RDD revenue (Rs) | DataFrame revenue (Rs) | RDD units | DataFrame units |
  +-----------------+------------------+------------------------+-----------+-----------------+
  | Technology      |    69,400,784.73 |          69,400,784.73 |      6939 |            6939 |
  | Furniture       |    61,562,629.24 |          61,562,629.24 |      8026 |            8026 |
  | Office Supplies |    59,680,903.55 |          59,680,903.55 |     22906 |           22906 |
  +-----------------+------------------+------------------------+-----------+-----------------+
  > Results identical: true. The RDD side needs a case class and positional field access to rebuild
    structure that the DataFrame already knows from its schema.

--- 5.2  Measured execution: original data and data replicated 100x (both cached in memory) --------
  +---------------------------+----------+----------------+------------+------------------+
  | Metric                    | RDD (1x) | DataFrame (1x) | RDD (100x) | DataFrame (100x) |
  +---------------------------+----------+----------------+------------+------------------+
  | Rows                      |     9993 |           9993 |     999300 |           999300 |
  | Median time of 5 runs     | 117.8 ms |       243.0 ms |   208.1 ms |         390.5 ms |
  | Shuffle data written      |   2.3 KB |         1.1 KB |     2.3 KB |           1.1 KB |
  | Size of the cached data   |  2.22 MB |        1.18 MB |  225.04 MB |         16.05 MB |
  | Partitions held in memory |      4/4 |            4/4 |        4/4 |              4/4 |
  +---------------------------+----------+----------------+------------+------------------+
  > At 100x the DataFrame query (390 ms) was 1.9x slower than the RDD query (208 ms), shuffled 2.1x
    less data, and its cache used 14.0x less memory (Storage tab of the Spark UI). Adding 989,307
    rows cost the RDD 90 ms and the DataFrame 147 ms. (At 1x the 'sales_clean' cache holds all 17
    columns; the RDD keeps only 6 fields.)
  * Why the RDD is not slower in this test: its MEMORY_ONLY cache keeps ready-made Java objects, so
    the lambdas do no decoding at all - paid for with far more memory. Every DataFrame query also
    pays a fixed cost for Catalyst planning, code generation and AQE (which runs the shuffle as a
    separate job); that cost is visible in the 1x column, and the extra time per extra row is
    similar for both.
  * Where DataFrames pay off: the much smaller cache lets far more data stay in memory (an object
    RDD spills or recomputes much sooner and puts pressure on the garbage collector), shuffles are
    smaller, and when reading files Catalyst prunes columns and pushes filters into the scan (Task
    7), whereas an RDD must read and parse every field of every line. The optimizer also rewrites
    complex multi-step queries and chooses join strategies, which hand-written RDD code cannot get
    for free.
```

![Storage tab - cached RDD vs cached DataFrame](docs/images/05_task5_storage_rdd_vs_dataframe_cache.png)

**Conclusions from the measurements**

* **Results are identical.** The DataFrame code is shorter and declarative. The RDD needs a case class and positional
  field access to rebuild structure the DataFrame already knows from its schema.
* **Memory: the DataFrame wins clearly.** The 1-million-row DataFrame cache takes **16.0 MiB**, versus **225.0 MiB** for
  the RDD (14x less). The Storage tab confirms this, with both caches 100 % in memory. Columnar, compressed binary storage
  is far more compact than Java objects. More data fits in memory and the garbage collector has much less work.
* **Shuffle: the DataFrame writes about 2x less data**, because it shuffles compact binary rows.
* **Speed: the RDD was faster in this particular test.** This is the measured result, not hidden. A `MEMORY_ONLY` RDD
  cache holds ready-made Java objects, so its lambdas do no decoding at all; that is exactly what costs the 14x memory.
  Every DataFrame query also pays a fixed cost for Catalyst planning, code generation and AQE, which runs each shuffle
  as a separate job. The 1x column shows this: 243 ms even for 10 k rows. Going from 10 k to 1 million rows added a similar
  amount of time to both (+90 ms for the RDD, +147 ms for the DataFrame). Timings vary slightly between runs;
  the memory and shuffle figures do not.
* **Where DataFrames pay off in practice:** data too large to keep as objects (an object RDD spills or recomputes much
  sooner), reading from files (column pruning and predicate pushdown, Task 7, while an RDD must read and parse every field
  of every line), and complex multi-step queries, which the optimizer rewrites and for which it picks join strategies
  automatically.

---

## 7. Task 6 - Execution plan and DAG in the Spark UI

The query "revenue by category" is run **directly on the CSV file** so that the plan starts at the file scan:

```text
--- Physical plan of 'revenue by category'          query.explain("formatted") ---------------------
== Physical Plan ==
AdaptiveSparkPlan (8)
+- Sort (7)
   +- Exchange (6)
      +- HashAggregate (5)
         +- Exchange (4)
            +- HashAggregate (3)
               +- Project (2)
                  +- Scan csv  (1)
```

(The full `explain("formatted")` output, with the details of every operator, is in the console output.) The jobs and
stages this one query launched, as captured by the `SparkListener`:

```text
  Jobs and stages it launched (captured by the SparkListener):
    Job 129
      Stage 315  ResultStage        1 task(s)   EXECUTED          [collect at SalesAnalysis.scala:616]
    Job 130
      Stage 316  ShuffleMapStage    1 task(s)   SKIPPED (reused)  [collect at SalesAnalysis.scala:616]
      Stage 317  ResultStage        1 task(s)   EXECUTED          [collect at SalesAnalysis.scala:616]
    Job 131
      Stage 318  ShuffleMapStage    1 task(s)   SKIPPED (reused)  [collect at SalesAnalysis.scala:616]
      Stage 319  ResultStage        1 task(s)   EXECUTED          [collect at SalesAnalysis.scala:616]
    Job 132
      Stage 320  ShuffleMapStage    1 task(s)   SKIPPED (reused)  [collect at SalesAnalysis.scala:616]
      Stage 321  ShuffleMapStage    1 task(s)   SKIPPED (reused)  [collect at SalesAnalysis.scala:616]
      Stage 322  ResultStage        1 task(s)   EXECUTED          [collect at SalesAnalysis.scala:616]
  Result: Technology=Rs 69,400,785, Furniture=Rs 61,585,983, Office Supplies=Rs 59,680,904
```

**How to read it.** The plan is read bottom-up:

1. **Scan csv** reads only the 4 columns the query needs.
2. **Project** computes `total_sales`.
3. **HashAggregate (partial)** pre-aggregates inside each partition.
4. **Exchange hashpartitioning** is the shuffle, and therefore a stage boundary.
5. **HashAggregate (final)** merges the partial results.
6. **Exchange rangepartitioning + Sort** implement `orderBy`.

Operators inside a **WholeStageCodegen** box are fused into a single generated Java function. **AQE** runs each shuffle
as its own small job and then re-plans from the real statistics. The 200 configured shuffle partitions are coalesced
into 1, and stages that are already computed appear as **skipped**.

| SQL / DataFrame tab - all queries | Query 51 - plan graph with run-time metrics |
|---|---|
| ![SQL tab](docs/images/01_sql_dataframe_tab.png) | ![Query 51 plan](docs/images/02_task6_sql_plan_graph_revenue_by_category.png) |

**DAG of job 132.** Stage 320 (`Scan csv -> WholeStageCodegen (1) -> Exchange`) and Stage 321 are skipped because their
shuffle output was produced by the earlier jobs of the same query. Only the final stage runs:

![Job 132 DAG](docs/images/03_task6_job132_dag_aqe_skipped_stages.png)

The other tabs: [Jobs tab](docs/images/06_jobs_tab.png) (every action carries a job description naming its task) and the
Storage tab (Section 6).

---

## 8. Task 7 - Lazy evaluation and query optimisation

### Lazy evaluation

```text
  +----------------------------------------------------+---------------+
  | Code                                               | Jobs launched |
  +----------------------------------------------------+---------------+
  | spark.read.option("inferSchema", "true").csv(path) |             2 |
  | spark.read.schema(TransactionSchema).csv(path)     |             0 |
  +----------------------------------------------------+---------------+
  > Schema inference must scan the file, so it runs jobs immediately. With an explicit schema,
    reading is a pure transformation: nothing is read until an action.

--- 7.2  Transformations build a plan; only the action executes it ---------------------------------
  val techByRegion = fileDf.filter(col("category") === "Technology")
    .withColumn("total_sales", col("quantity_sold") * col("unit_price") * (lit(1.0) - col("discount")))
    .groupBy("region").agg(round(sum("total_sales"), 2).as("technology_revenue"))
    .orderBy(desc("technology_revenue"))
    .select(col("region"), format_number(col("technology_revenue"), 2).as("technology_revenue_inr"))
  Time to define 5 transformations : 30.1 ms
  Jobs launched                    : 0

  techByRegion.show()  - the action:
+-------+----------------------+
| region|technology_revenue_inr|
+-------+----------------------+
|   East|         21,992,840.42|
|   West|         20,915,322.06|
|Central|         14,144,553.90|
|  South|         12,348,068.36|
+-------+----------------------+

  Jobs launched by show() : 2
```

Transformations (`filter`, `withColumn`, `groupBy/agg`, `orderBy`, `select`) only build a **logical plan**, so defining
five of them launched **0 jobs**. The action `show()` made Spark optimise and execute the plan. Reading a CSV is also lazy when the
schema is given; `inferSchema` must scan the file and therefore runs jobs straight away. Laziness is what makes
optimisation possible: Spark sees the whole query before running anything, so it can reorder and remove work.

### How Spark optimises DataFrame queries

Every DataFrame or SQL query passes through the **Catalyst optimizer**:

1. **Analysis.** Column names and types are resolved against the schema (the *analyzed logical plan*).
2. **Logical optimisation.** Rule-based rewrites: combining filters, predicate pushdown, column pruning, constant
   folding and removing unused expressions (the *optimized logical plan*).
3. **Physical planning.** Spark chooses operators, such as hash aggregation and the shuffle/exchange strategy.
4. **Code generation.** Whole-stage codegen fuses operators into compiled Java code.
5. **Adaptive Query Execution (at run time).** The plan is re-optimised using real shuffle statistics, for example by
   coalescing partitions or switching join strategy.

A deliberately inefficient query, with the plans Spark actually produced:

```text
  val query = fileDf
    .withColumn("gross_amount", col("quantity_sold") * col("unit_price"))
    .withColumn("gst_rate", lit(0.09) * lit(2))          // constant expression, never used later
    .filter(col("quantity_sold") >= 5)                   // two separate filters ...
    .filter(col("region") === "West")                    // ... written after the projections
    .select("category", "region", "quantity_sold", "gross_amount", "gst_rate")
    .groupBy("category").agg(round(sum("gross_amount"), 2).as("west_bulk_revenue"))

  == Analyzed logical plan (what was written) ==
    Aggregate [category#22518], [category#22518, round(sum(gross_amount#22598), 2) AS west_bulk_revenue#22642]
    +- Project [category#22518, region#22522, quantity_sold#22523, gross_amount#22598, gst_rate#22614]
       +- Filter (region#22522 = West)
          +- Filter (quantity_sold#22523 >= 5)
             +- Project [transaction_id#22513, order_id#22514, transaction_date#22515, product_id#22516, product_name#22517, category#22518, sub_category#22519, store_location#22520, state#22521, region#22522, quantity_sold#22523, unit_price#22524, discount#22525, profit#22526, gross_amount#22598, (0.09 * cast(2 as double)) AS gst_rate#22614]
                +- Project [transaction_id#22513, order_id#22514, transaction_date#22515, product_id#22516, product_name#22517, category#22518, sub_category#22519, store_location#22520, state#22521, region#22522, quantity_sold#22523, unit_price#22524, discount#22525, profit#22526, (cast(quantity_sold#22523 as double) * unit_price#22524) AS gross_amount#22598]
                   +- Relation [transaction_id#22513,order_id#22514,transaction_date#22515,product_id#22516,product_name#22517,category#22518,sub_category#22519,store_location#22520,state#22521,region#22522,quantity_sold#22523,unit_price#22524,discount#22525,profit#22526] csv
  == Optimized logical plan (after Catalyst) ==
    Aggregate [category#22518], [category#22518, round(sum(gross_amount#22598), 2) AS west_bulk_revenue#22642]
    +- Project [category#22518, (cast(quantity_sold#22523 as double) * unit_price#22524) AS gross_amount#22598]
       +- Filter ((isnotnull(quantity_sold#22523) AND isnotnull(region#22522)) AND ((quantity_sold#22523 >= 5) AND (region#22522 = West)))
          +- Relation [transaction_id#22513,order_id#22514,transaction_date#22515,product_id#22516,product_name#22517,category#22518,sub_category#22519,store_location#22520,state#22521,region#22522,quantity_sold#22523,unit_price#22524,discount#22525,profit#22526] csv
  == Physical plan ==
    AdaptiveSparkPlan isFinalPlan=false
    +- HashAggregate(keys=[category#22518], functions=[sum(gross_amount#22598)], output=[category#22518, west_bulk_revenue#22642])
       +- Exchange hashpartitioning(category#22518, 200), ENSURE_REQUIREMENTS, [plan_id=4148]
          +- HashAggregate(keys=[category#22518], functions=[partial_sum(gross_amount#22598)], output=[category#22518, sum#22646])
             +- Project [category#22518, (cast(quantity_sold#22523 as double) * unit_price#22524) AS gross_amount#22598]
                +- Filter (((isnotnull(quantity_sold#22523) AND isnotnull(region#22522)) AND (quantity_sold#22523 >= 5)) AND (region#22522 = West))
                   +- FileScan csv [category#22518,region#22522,quantity_sold#22523,unit_price#22524] Batched: false, DataFilters: [isnotnull(quantity_sold#22523), isnotnull(region#22522), (quantity_sold#22523 >= 5), (region#225..., Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/claude/sales-dataframe-analysis/data/sales_transactions.csv], PartitionFilters: [], PushedFilters: [IsNotNull(quantity_sold), IsNotNull(region), GreaterThanOrEqual(quantity_sold,5), EqualTo(region..., ReadSchema: struct<category:string,region:string,quantity_sold:int,unit_price:double>
  +-------------------------+----------------------------------------------------------------------------------------------------------------------------------------------------+
  | Optimisation            | Evidence from the plans above                                                                                                                      |
  +-------------------------+----------------------------------------------------------------------------------------------------------------------------------------------------+
  | Combine filters         | Filter operators: 2 in the analyzed plan -> 1 after optimisation                                                                                   |
  | Predicate pushdown      | pushed into the CSV scan - PushedFilters: [IsNotNull(quantity_sold), IsNotNull(region), GreaterThanOrEqual(quantity_sold,5), EqualTo(region,West)] |
  | Column pruning          | only 4 of 14 columns are read - ReadSchema: struct<category:string,region:string,quantity_sold:int,unit_price:double>                              |
  | Dead-column elimination | 'gst_rate' appears in the optimized plan: false                                                                                                    |
  | Filter before compute   | gross_amount is now calculated only for rows that pass the filter                                                                                  |
  | Whole-stage codegen     | operators marked *(n) in the physical plan run as one generated function                                                                           |
  +-------------------------+----------------------------------------------------------------------------------------------------------------------------------------------------+
```

```text
  Written   : col("unit_price") * (lit(100) - lit(18)) / lit(100)
  Optimized : Project [((unit_price#22524 * 82.0) / 100.0) AS price_after_18pct_off#22647]
  > Catalyst evaluated 100 - 18 = 82 once at planning time instead of once per row.

--- 7.5  The DataFrame API and Spark SQL compile to the same optimized plan ------------------------
  SQL : SELECT category, ROUND(SUM(quantity_sold * unit_price), 2) ... WHERE quantity_sold >= 5 AND region = 'West' GROUP BY category
  API : fileDf.filter(...).groupBy("category").agg(round(sum(col("quantity_sold") * col("unit_price")), 2))
  Optimized plans identical (ignoring expression IDs) : true
```

![Query 55 - optimised query; the Scan csv node shows the pushed filters](docs/images/04_task7_sql_plan_optimised_query_pushdown.png)

```text
  Result: Office Supplies=Rs 11,083,217, Furniture=Rs 13,546,993, Technology=Rs 12,297,799
  Final plan after execution:
    AdaptiveSparkPlan isFinalPlan=true
    +- == Final Plan ==
       *(2) HashAggregate(keys=[category#22518], functions=[sum(gross_amount#22598)], output=[category#22518, west_bulk_revenue#22642])
       +- AQEShuffleRead coalesced
          +- ShuffleQueryStage 0
             +- Exchange hashpartitioning(category#22518, 200), ENSURE_REQUIREMENTS, [plan_id=4167]
                +- *(1) HashAggregate(keys=[category#22518], functions=[partial_sum(gross_amount#22598)], output=[category#22518, sum#22646])
                   +- *(1) Project [category#22518, (cast(quantity_sold#22523 as double) * unit_price#22524) AS gross_amount#22598]
                      +- *(1) Filter (((isnotnull(quantity_sold#22523) AND isnotnull(region#22522)) AND (quantity_sold#22523 >= 5)) AND (region#22522 = West))
                         +- FileScan csv [category#22518,region#22522,quantity_sold#22523,unit_price#22524] Batched: false, DataFilters: [isnotnull(quantity_sold#22523), isnotnull(region#22522), (quantity_sold#22523 >= 5), (region#225..., Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/claude/sales-dataframe-analysis/data/sales_transactions.csv], PartitionFilters: [], PushedFilters: [IsNotNull(quantity_sold), IsNotNull(region), GreaterThanOrEqual(quantity_sold,5), EqualTo(region..., ReadSchema: struct<category:string,region:string,quantity_sold:int,unit_price:double>
    +- == Initial Plan ==
       HashAggregate(keys=[category#22518], functions=[sum(gross_amount#22598)], output=[category#22518, west_bulk_revenue#22642])
       +- Exchange hashpartitioning(category#22518, 200), ENSURE_REQUIREMENTS, [plan_id=4148]
          +- HashAggregate(keys=[category#22518], functions=[partial_sum(gross_amount#22598)], output=[category#22518, sum#22646])
             +- Project [category#22518, (cast(quantity_sold#22523 as double) * unit_price#22524) AS gross_amount#22598]
                +- Filter (((isnotnull(quantity_sold#22523) AND isnotnull(region#22522)) AND (quantity_sold#22523 >= 5)) AND (region#22522 = West))
                   +- FileScan csv [category#22518,region#22522,quantity_sold#22523,unit_price#22524] Batched: false, DataFilters: [isnotnull(quantity_sold#22523), isnotnull(region#22522), (quantity_sold#22523 >= 5), (region#225..., Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/claude/sales-dataframe-analysis/data/sales_transactions.csv], PartitionFilters: [], PushedFilters: [IsNotNull(quantity_sold), IsNotNull(region), GreaterThanOrEqual(quantity_sold,5), EqualTo(region..., ReadSchema: struct<category:string,region:string,quantity_sold:int,unit_price:double>
  > isFinalPlan=true: AQE replaced the initial plan using real shuffle statistics - the shuffle read
    was coalesced from 200 partitions into far fewer.
```

---

## 9. Troubleshooting

| Problem | Cause and fix |
|---|---|
| `IllegalAccessError: ... cannot access class sun.nio.ch.DirectBuffer` | Spark 3.x on JDK 17+ was started without its module options (for example with IntelliJ's Run button). Use `sbt run` or `spark-submit`, or copy the `--add-opens` options from `build.sbt` into the VM options. |
| `OutOfMemoryError` or "Partitions held in memory" below 100 % in Task 5 | The 1-million-row RDD cache needs about 225 MB. `sbt run` already uses `-Xmx2g`; with spark-submit add `--driver-memory 2g`. |
| Garbled product names | The raw Kaggle file is Windows-1252. Use the prepared UTF-8 file, or read the raw file with `option("encoding", "windows-1252")`. |
| `Did not find winutils.exe` (Windows) | Harmless in local mode. The program writes no files through Hadoop. `PrepareDataset` writes its CSV with plain Java I/O for exactly this reason. |
| Spark UI on port 4041 | Another Spark application already uses port 4040. Use the URL printed at start-up. |

---

## 10. References

1. Superstore Dataset, Kaggle. https://www.kaggle.com/datasets/vivek468/superstore-dataset-final
2. Apache Spark 3.5 - Spark SQL, DataFrames and Datasets Guide. https://spark.apache.org/docs/3.5.1/sql-programming-guide.html
3. Apache Spark 3.5 - Performance Tuning (Adaptive Query Execution). https://spark.apache.org/docs/3.5.1/sql-performance-tuning.html
4. Armbrust, M. et al. (2015). Spark SQL: Relational Data Processing in Spark. *Proceedings of ACM SIGMOD 2015*, 1383-1394. https://doi.org/10.1145/2723372.2742797
