package bda.assignment2

import java.io.{FileDescriptor, FileOutputStream, PrintStream}

import org.apache.spark.SparkConf
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.plans.logical.{Filter => LogicalFilter, LogicalPlan}
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession}
import org.apache.spark.storage.StorageLevel

import scala.collection.mutable.ArrayBuffer

/** Typed record used on the RDD side of the RDD-vs-DataFrame comparison (Task 5). */
final case class SaleRecord(category: String, region: String, productName: String, quantity: Int, totalSales: Double, profit: Double)

/**
 * Big Data Analytics (23AID302) - Assignment 2
 * Sales Data Processing and Business Intelligence Using Spark DataFrames
 *
 *   sbt run                                   -> local[4], data/sales_transactions.csv
 *   sbt "run --keep-alive"                    -> keep the Spark UI open at the end
 *   spark-submit --class bda.assignment2.SalesAnalysis --master local[4] <jar> [csv-path]
 */
object SalesAnalysis {

  val DefaultDataPath    = "data/sales_transactions.csv"
  val HighValueThreshold = 10000.0   // Rs
  val ScaleFactor        = 100       // Task 5: data replicated 100x (~1 million rows) for the performance comparison
  val TimedRuns          = 5

  /** Explicit schema: no inference job, correct types, and unparsable values become null (detectable). */
  val TransactionSchema: StructType = StructType(Seq(
    StructField("transaction_id", IntegerType),
    StructField("order_id", StringType),
    StructField("transaction_date", DateType),
    StructField("product_id", StringType),
    StructField("product_name", StringType),
    StructField("category", StringType),
    StructField("sub_category", StringType),
    StructField("store_location", StringType),
    StructField("state", StringType),
    StructField("region", StringType),
    StructField("quantity_sold", IntegerType),
    StructField("unit_price", DoubleType),
    StructField("discount", DoubleType),
    StructField("profit", DoubleType)))

  private val KeyColumns: Seq[String] = TransactionSchema.fieldNames.filterNot(_ == "transaction_id").toSeq

  /** product_name with non-breaking spaces replaced, repeated spaces collapsed and ends trimmed. */
  private val NormalisedName: Column =
    trim(regexp_replace(regexp_replace(col("product_name"), "\u00A0", " "), " {2,}", " "))

  def main(args: Array[String]): Unit = {
    val utf8Out = new PrintStream(new FileOutputStream(FileDescriptor.out), true, "UTF-8")
    Console.withOut(utf8Out) { run(args) }
  }

  private def run(args: Array[String]): Unit = {
    val keepAlive = args.contains("--keep-alive")
    val dataPath  = args.find(a => !a.startsWith("--")).getOrElse(DefaultDataPath)

    val conf = new SparkConf()
      .setAppName("SalesBusinessIntelligenceDataFrames")
      .setIfMissing("spark.master", "local[4]")
      .setIfMissing("spark.ui.showConsoleProgress", "false")
      .setIfMissing("spark.sql.debug.maxToStringFields", "100")   // print plans without truncation
    if (conf.get("spark.master").startsWith("local"))
      conf.setIfMissing("spark.driver.host", "localhost").setIfMissing("spark.driver.bindAddress", "127.0.0.1")

    val spark = SparkSession.builder().config(conf).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    val monitor = new SparkJobMonitor
    spark.sparkContext.addSparkListener(monitor)

    try {
      printEnvironment(spark, dataPath)
      val loaded = task2Load(spark, dataPath, monitor)
      task3Schema(loaded)
      val clean = task3QualityAndCleaning(spark, loaded)
      task3Analytics(spark, clean)
      task4GroupingAggregationSortingFiltering(spark, clean)
      task5RddVsDataFrame(spark, clean, monitor)
      task6ExecutionPlanAndDag(spark, dataPath, monitor)
      task7LazyEvaluationAndOptimisation(spark, dataPath, monitor)
      printSummary(monitor)

      if (keepAlive) {
        println()
        println(s"Spark UI is live at ${spark.sparkContext.uiWebUrl.getOrElse("(disabled)")} - see the SQL / DataFrame, Jobs, Stages and Storage tabs.")
        println("Press ENTER to stop the application...")
        scala.io.StdIn.readLine()
      }
    } finally spark.stop()
  }

  // ---------------------------------------------------------------------------------------------
  private def described[T](spark: SparkSession, text: String)(body: => T): T = {
    spark.sparkContext.setJobDescription(text)
    try body finally spark.sparkContext.setJobDescription(null)
  }

  private def money(c: Column): Column = format_number(c, 2)

  private def printEnvironment(spark: SparkSession, dataPath: String): Unit = {
    Report.banner("SALES DATA PROCESSING AND BUSINESS INTELLIGENCE USING SPARK DATAFRAMES")
    println("                          Big Data Analytics (23AID302) - Assignment 2")
    println()
    Report.keyValue(
      "Spark version"            -> spark.version,
      "Scala version"            -> scala.util.Properties.versionNumberString,
      "Java version"             -> sys.props("java.version"),
      "Master"                   -> spark.sparkContext.master,
      "Application ID"           -> spark.sparkContext.applicationId,
      "Shuffle partitions"       -> spark.conf.get("spark.sql.shuffle.partitions"),
      "Adaptive query execution" -> spark.conf.get("spark.sql.adaptive.enabled"),
      "Spark UI"                 -> spark.sparkContext.uiWebUrl.getOrElse("(disabled)"),
      "Dataset"                  -> dataPath
    )
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 2
  // ---------------------------------------------------------------------------------------------
  private def task2Load(spark: SparkSession, path: String, monitor: SparkJobMonitor): DataFrame = {
    Report.section("TASK 2 - CREATE A SPARK DATAFRAME BY LOADING THE CSV DATASET")
    println("""  val salesDf = spark.read
              |    .option("header", "true")
              |    .option("escape", "\"")                          // product names contain quoted inch marks
              |    .option("mode", "PERMISSIVE")                     // keep bad rows, record them instead of failing
              |    .option("columnNameOfCorruptRecord", "_corrupt_record")
              |    .schema(TransactionSchema)                        // explicit types - no inference pass
              |    .csv("data/sales_transactions.csv")""".stripMargin)

    monitor.sync()
    val jobsBefore = monitor.jobsStarted
    val df = spark.read
      .option("header", "true")
      .option("escape", "\"")
      .option("mode", "PERMISSIVE")
      .option("columnNameOfCorruptRecord", "_corrupt_record")
      .schema(TransactionSchema.add(StructField("_corrupt_record", StringType)))
      .csv(path)
    monitor.sync()
    val readJobs = monitor.jobsStarted - jobsBefore

    df.createOrReplaceTempView("sales_raw")
    spark.catalog.cacheTable("sales_raw")
    val loaded = spark.table("sales_raw")
    val rows   = described(spark, "Task 2 - load and cache the CSV")(loaded.count())

    println()
    Report.keyValue(
      "Rows loaded"                      -> rows,
      "Columns"                          -> TransactionSchema.length,
      "Partitions"                       -> loaded.rdd.getNumPartitions,
      "Jobs launched by spark.read(...)" -> s"$readJobs (lazy - the file is only read by the first action)",
      "Cached as"                        -> "temporary view 'sales_raw' (spark.catalog.cacheTable)"
    )
    loaded
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 3.1
  // ---------------------------------------------------------------------------------------------
  private def task3Schema(loaded: DataFrame): Unit = {
    Report.section("TASK 3 - DATAFRAME OPERATIONS")
    Report.subSection("3.1  Schema and structure of the dataset          printSchema / dtypes / show / describe")
    val data = loaded.drop("_corrupt_record")
    data.printSchema()
    val types = data.dtypes.groupBy(_._2).map { case (t, cs) => s"${cs.length} x $t" }.toSeq.sorted.mkString(", ")
    Report.keyValue("Rows" -> data.count(), "Columns" -> data.columns.length, "Column types" -> types)
    println()
    println("  First 5 records:")
    data.show(5, 25)
    println("  Summary statistics of the numeric columns (describe):")
    data.select("quantity_sold", "unit_price", "discount", "profit").describe().show()
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 3.2
  // ---------------------------------------------------------------------------------------------
  private def task3QualityAndCleaning(spark: SparkSession, loaded: DataFrame): DataFrame = {
    Report.subSection("3.2  Identify missing or invalid values")
    val cols       = TransactionSchema.fieldNames.toSeq
    val stringCols = TransactionSchema.fields.filter(_.dataType == StringType).map(_.name).toSet

    val nulls  = loaded.select(cols.map(c => sum(when(col(c).isNull, 1).otherwise(0)).as(c)): _*).first()
    val blanks = loaded.select(stringCols.toSeq.map(c => sum(when(trim(col(c)) === "", 1).otherwise(0)).as(c)): _*).first()
    println("  Missing values per column (a value that fails type conversion is also read as null):")
    Report.table(
      Seq("Column", "Type", "Null / unparsable", "Blank strings"),
      cols.map { c =>
        Seq(c, TransactionSchema(c).dataType.simpleString, nulls.getAs[Long](c),
          if (stringCols.contains(c)) blanks.getAs[Long](c) else "-")
      },
      rightAlign = Set(2, 3))

    val corrupt = loaded.filter(col("_corrupt_record").isNotNull).count()
    val checks = loaded.agg(
      sum(when(col("quantity_sold") <= 0, 1).otherwise(0)).as("bad_qty"),
      sum(when(col("unit_price") <= 0, 1).otherwise(0)).as("bad_price"),
      sum(when(col("discount") < 0 || col("discount") >= 1, 1).otherwise(0)).as("bad_discount"),
      sum(when(col("transaction_date") > current_date(), 1).otherwise(0)).as("future_date"),
      sum(when(col("product_name") =!= NormalisedName, 1).otherwise(0)).as("bad_spaces"),
      sum(when(col("product_name").contains("\u00A0"), 1).otherwise(0)).as("nbsp"),
      sum(when(col("profit") < 0, 1).otherwise(0)).as("loss_lines"),
      min("transaction_date").as("first_date"),
      max("transaction_date").as("last_date")).first()

    val duplicates = loaded
      .groupBy(KeyColumns.map(col): _*)
      .agg(count(lit(1)).as("copies"), sort_array(collect_list("transaction_id")).as("transaction_ids"))
      .filter(col("copies") > 1)
    val dupGroups = duplicates.count()

    val idConflicts = loaded
      .groupBy("product_id")
      .agg(countDistinct("product_name").as("names"), sort_array(collect_set("product_name")).as("product_names"))
      .filter(col("names") > 1)
    val conflictCount = idConflicts.count()

    println()
    println("  Validity checks:")
    Report.table(
      Seq("Check", "Rule", "Flagged", "Action"),
      Seq(
        Seq("Missing values", "any column is null", nulls.toSeq.map(_.asInstanceOf[Long]).sum, "rows with nulls would be dropped"),
        Seq("Malformed CSV rows", "_corrupt_record is not null", corrupt, "-"),
        Seq("Quantity", "quantity_sold <= 0", checks.getAs[Long]("bad_qty"), "would be dropped"),
        Seq("Unit price", "unit_price <= 0", checks.getAs[Long]("bad_price"), "would be dropped"),
        Seq("Discount", "discount < 0 or >= 1", checks.getAs[Long]("bad_discount"), "would be dropped"),
        Seq("Date", "transaction_date in the future", checks.getAs[Long]("future_date"), "would be dropped"),
        Seq("Product name text", "non-breaking / repeated / edge spaces", checks.getAs[Long]("bad_spaces"), "normalised"),
        Seq("Duplicate lines", "identical except transaction_id", s"$dupGroups group(s)", "keep lowest transaction_id"),
        Seq("Product ID reuse", "one product_id, several names", s"$conflictCount IDs", "reported; analysis uses product_name")
      ),
      rightAlign = Set(2))
    Report.note(s"Dates run from ${checks.get(checks.fieldIndex("first_date"))} to ${checks.get(checks.fieldIndex("last_date"))}. " +
      s"${checks.getAs[Long]("nbsp")} product names contain non-breaking spaces (U+00A0) carried over from the original " +
      s"Windows-1252 export. ${checks.getAs[Long]("loss_lines")} lines have negative profit: these are genuine " +
      "loss-making sales, not invalid data, so they are kept.")

    println()
    println("  Duplicated order line(s):")
    duplicates.select("transaction_ids", "order_id", "transaction_date", "product_name", "quantity_sold", "unit_price", "copies")
      .show(false)
    println(s"  Product IDs reused for different products (3 of $conflictCount shown):")
    idConflicts.orderBy("product_id").select("product_id", "product_names").show(3, 110)

    // ---- cleaning ---------------------------------------------------------------------------
    val firstOfDuplicates = Window.partitionBy(KeyColumns.map(col): _*).orderBy("transaction_id")
    val cleaned = loaded.drop("_corrupt_record")
      .na.drop(cols)
      .filter(col("quantity_sold") > 0 && col("unit_price") > 0 && col("discount") >= 0 && col("discount") < 1)
      .withColumn("product_name", NormalisedName)
      .withColumn("copy_no", row_number().over(firstOfDuplicates))
      .filter(col("copy_no") === 1)
      .drop("copy_no")
      // TASK 3.3 - total sales amount of each transaction
      .withColumn("gross_amount", round(col("quantity_sold") * col("unit_price"), 2))
      .withColumn("total_sales", round(col("quantity_sold") * col("unit_price") * (lit(1.0) - col("discount")), 2))
      .withColumn("discount_amount", round(col("gross_amount") - col("total_sales"), 2))
      // The de-duplication window shuffles into spark.sql.shuffle.partitions (200) partitions, and AQE does not
      // shrink a cached plan's partitioning - so merge back to 4 partitions before caching (narrow, no shuffle).
      .coalesce(4)

    cleaned.createOrReplaceTempView("sales_clean")
    spark.catalog.cacheTable("sales_clean")
    val clean     = spark.table("sales_clean")
    val cleanRows = described(spark, "Task 3.2 - clean and cache")(clean.count())
    Report.note(s"Clean DataFrame: ${loaded.count()} -> $cleanRows rows (cached as temporary view 'sales_clean').")
    clean
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 3.3 - 3.7
  // ---------------------------------------------------------------------------------------------
  private def task3Analytics(spark: SparkSession, clean: DataFrame): Unit = {
    Report.subSection("3.3  Total sales amount for each transaction          total_sales = quantity x unit_price x (1 - discount)")
    described(spark, "Task 3.3 - total sales per transaction") {
      clean.orderBy("transaction_id")
        .select(col("transaction_id"), col("product_name"), col("quantity_sold"), col("unit_price"), col("discount"),
          col("gross_amount"), col("discount_amount"), col("total_sales"))
        .show(10, 35)
    }
    val totals = clean.agg(sum("total_sales"), avg("total_sales"), min("total_sales"), max("total_sales"), sum("discount_amount")).first()
    val grandTotal = totals.getDouble(0)
    Report.keyValue(
      "Total revenue (all transactions)" -> f"Rs ${totals.getDouble(0)}%,.2f",
      "Average sale per transaction"     -> f"Rs ${totals.getDouble(1)}%,.2f",
      "Smallest / largest transaction"   -> f"Rs ${totals.getDouble(2)}%,.2f / Rs ${totals.getDouble(3)}%,.2f",
      "Total discount given"             -> f"Rs ${totals.getDouble(4)}%,.2f"
    )

    Report.subSection("3.4  Total revenue generated by each product category          groupBy(category).agg(sum(total_sales))")
    described(spark, "Task 3.4 - revenue by category") {
      clean.groupBy("category")
        .agg(count(lit(1)).as("transactions"), sum("quantity_sold").as("units_sold"),
          sum("total_sales").as("revenue"), sum("profit").as("profit"))
        .orderBy(desc("revenue"))
        .select(col("category"), col("transactions"), col("units_sold"), money(col("revenue")).as("revenue_inr"),
          format_number(col("revenue") / grandTotal * 100, 1).as("share_pct"), money(col("profit")).as("profit_inr"),
          format_number(col("profit") / col("revenue") * 100, 1).as("margin_pct"))
        .show(false)
    }

    Report.subSection("3.5  Top five best-selling products          groupBy(product_name) -> orderBy(units_sold desc) -> limit(5)")
    val products = clean.groupBy("product_name")
      .agg(sum("quantity_sold").as("units_sold"), countDistinct("order_id").as("orders"), sum("total_sales").as("revenue"))
    println("  By units sold (ties broken by revenue):")
    described(spark, "Task 3.5 - top 5 products by units") {
      products.orderBy(desc("units_sold"), desc("revenue")).limit(5)
        .select(col("product_name"), col("units_sold"), col("orders"), money(col("revenue")).as("revenue_inr"))
        .show(false)
    }
    println("  For comparison - top five by revenue:")
    described(spark, "Task 3.5 - top 5 products by revenue") {
      products.orderBy(desc("revenue")).limit(5)
        .select(col("product_name"), col("units_sold"), col("orders"), money(col("revenue")).as("revenue_inr"))
        .show(false)
    }

    Report.subSection("3.6  Location-wise revenue          groupBy(region) / groupBy(state) / groupBy(store_location, state)")
    println("  By region:")
    described(spark, "Task 3.6 - revenue by region") {
      clean.groupBy("region")
        .agg(countDistinct("store_location", "state").as("store_locations"), count(lit(1)).as("transactions"),
          sum("total_sales").as("revenue"), sum("profit").as("profit"))
        .orderBy(desc("revenue"))
        .select(col("region"), col("store_locations"), col("transactions"), money(col("revenue")).as("revenue_inr"),
          format_number(col("revenue") / grandTotal * 100, 1).as("share_pct"), money(col("profit")).as("profit_inr"))
        .show(false)
    }
    println("  Top 10 states:")
    described(spark, "Task 3.6 - revenue by state") {
      clean.groupBy("state").agg(count(lit(1)).as("transactions"), sum("total_sales").as("revenue"), sum("profit").as("profit"))
        .orderBy(desc("revenue")).limit(10)
        .select(col("state"), col("transactions"), money(col("revenue")).as("revenue_inr"), money(col("profit")).as("profit_inr"))
        .show(false)
    }
    val locations = clean.select("store_location", "state").distinct().count()
    println(s"  Top 10 of the $locations store locations (city + state, because e.g. several states have a 'Springfield'):")
    described(spark, "Task 3.6 - revenue by store location") {
      clean.groupBy("store_location", "state").agg(count(lit(1)).as("transactions"), sum("total_sales").as("revenue"))
        .orderBy(desc("revenue")).limit(10)
        .select(col("store_location"), col("state"), col("transactions"), money(col("revenue")).as("revenue_inr"))
        .show(false)
    }

    Report.subSection(f"3.7  Transactions where the total sales amount exceeds Rs ${HighValueThreshold}%,.0f          filter(total_sales > 10000)")
    val high = clean.filter(col("total_sales") > HighValueThreshold)
    val hs   = described(spark, "Task 3.7 - high-value transactions")(high.agg(count(lit(1)), sum("total_sales")).first())
    val all  = clean.count()
    Report.keyValue(
      "Transactions above Rs 10,000" -> f"${hs.getLong(0)} of $all (${100.0 * hs.getLong(0) / all}%.1f %% of transactions)",
      "Revenue from them"            -> f"Rs ${hs.getDouble(1)}%,.2f (${100.0 * hs.getDouble(1) / grandTotal}%.1f %% of revenue)"
    )
    println()
    println("  The 10 largest:")
    described(spark, "Task 3.7 - largest transactions") {
      high.orderBy(desc("total_sales"))
        .select(col("transaction_id"), col("transaction_date"), col("product_name"), col("category"), col("store_location"),
          col("quantity_sold"), col("unit_price"), col("discount"), col("total_sales"))
        .show(10, 30)
    }
    println("  High-value transactions per category:")
    high.groupBy("category").agg(count(lit(1)).as("transactions"), sum("total_sales").as("revenue"))
      .orderBy(desc("transactions")).select(col("category"), col("transactions"), money(col("revenue")).as("revenue_inr"))
      .show(false)
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 4
  // ---------------------------------------------------------------------------------------------
  private def task4GroupingAggregationSortingFiltering(spark: SparkSession, clean: DataFrame): Unit = {
    Report.section("TASK 4 - GROUPING, AGGREGATION, SORTING AND FILTERING")

    Report.subSection("4.1  Yearly performance          groupBy(year) + countDistinct / sum, sorted by year")
    val yearly = described(spark, "Task 4.1 - yearly performance") {
      clean.groupBy(year(col("transaction_date")).as("year"))
        .agg(countDistinct("order_id").as("orders"), count(lit(1)).as("lines"), sum("total_sales").as("revenue"), sum("profit").as("profit"))
        .orderBy("year").collect()
    }
    Report.table(
      Seq("Year", "Orders", "Order lines", "Revenue (Rs)", "Growth vs previous year", "Profit (Rs)", "Margin"),
      yearly.toSeq.zipWithIndex.map { case (r, i) =>
        val growth = if (i == 0) "-" else f"${(r.getDouble(3) / yearly(i - 1).getDouble(3) - 1) * 100}%+.1f %%"
        Seq(r.getInt(0), r.getLong(1), r.getLong(2), f"${r.getDouble(3)}%,.2f", growth, f"${r.getDouble(4)}%,.2f",
          f"${r.getDouble(4) / r.getDouble(3) * 100}%.1f %%")
      },
      rightAlign = Set(1, 2, 3, 4, 5, 6))

    Report.subSection("4.2  Top 3 products in every category          window: dense_rank() over (partition by category order by revenue desc)")
    val rankInCategory = Window.partitionBy("category").orderBy(desc("revenue"))
    described(spark, "Task 4.2 - top 3 products per category") {
      clean.groupBy("category", "product_name").agg(sum("quantity_sold").as("units"), sum("total_sales").as("revenue"))
        .withColumn("rank", dense_rank().over(rankInCategory))
        .filter(col("rank") <= 3)
        .orderBy(col("category"), col("rank"))
        .select(col("category"), col("rank"), col("product_name"), col("units"), money(col("revenue")).as("revenue_inr"))
        .show(false)
    }

    Report.subSection("4.3  Category x region revenue matrix          groupBy(category).pivot(region)")
    val regions = Seq("Central", "East", "South", "West")
    described(spark, "Task 4.3 - category x region pivot") {
      clean.groupBy("category").pivot("region", regions).agg(sum("total_sales"))
        .orderBy("category")
        .select(col("category") +: regions.map(r => format_number(col(r), 0).as(r)): _*)
        .show(false)
    }

    Report.subSection("4.4  Effect of discounts on profit          derived column + groupBy + sort")
    val bandOrder = when(col("discount") === 0, 1).when(col("discount") <= 0.2, 2).when(col("discount") <= 0.4, 3).otherwise(4)
    val bandName  = when(col("discount") === 0, "no discount").when(col("discount") <= 0.2, "1 - 20 %")
      .when(col("discount") <= 0.4, "21 - 40 %").otherwise("above 40 %")
    described(spark, "Task 4.4 - discount bands") {
      clean.groupBy(bandOrder.as("band_order"), bandName.as("discount_band"))
        .agg(count(lit(1)).as("transactions"), sum("total_sales").as("revenue"), sum("profit").as("profit"))
        .orderBy("band_order")
        .select(col("discount_band"), col("transactions"), money(col("revenue")).as("revenue_inr"),
          money(col("profit")).as("profit_inr"), format_number(col("profit") / col("revenue") * 100, 1).as("margin_pct"))
        .show(false)
    }

    Report.subSection("4.5  Loss-making sub-categories          groupBy + filter on the aggregate (SQL HAVING) + sort ascending")
    val losses = described(spark, "Task 4.5 - loss-making sub-categories") {
      clean.groupBy("sub_category")
        .agg(count(lit(1)).as("transactions"), sum("total_sales").as("revenue"), sum("profit").as("profit"), avg("discount").as("avg_discount"))
        .filter(col("profit") < 0)
        .orderBy("profit")
        .collect()
    }
    Report.table(
      Seq("Sub-category", "Transactions", "Revenue (Rs)", "Profit (Rs)", "Average discount"),
      losses.toSeq.map(r => Seq(r.getString(0), r.getLong(1), f"${r.getDouble(2)}%,.2f", f"${r.getDouble(3)}%,.2f", f"${r.getDouble(4) * 100}%.1f %%")),
      rightAlign = Set(1, 2, 3, 4))
    // The insight is generated from the results, not written in advance.
    val (heavy, light) = losses.partition(_.getDouble(4) > 0.2)
    def names(rs: Array[Row]): String = rs.map(r => f"${r.getString(0)} (${r.getDouble(4) * 100}%.1f %%)").mkString(", ")
    Report.note("Insight: margins fall steeply as discounts rise and every band above 20 % discount loses money (4.4). " +
      (if (heavy.nonEmpty) s"Loss-making sub-categories sold at an average discount above 20 %: ${names(heavy)}. " else "") +
      (if (light.nonEmpty) s"${names(light)} ${if (light.length == 1) "loses" else "lose"} money despite a low average " +
        "discount, so discounting alone does not explain every loss." else ""))
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 5
  // ---------------------------------------------------------------------------------------------
  private def task5RddVsDataFrame(spark: SparkSession, clean: DataFrame, monitor: SparkJobMonitor): Unit = {
    Report.section("TASK 5 - RDDs vs DATAFRAMES: DATA REPRESENTATION AND PROCESSING")
    Report.table(
      Seq("Aspect", "RDD", "DataFrame"),
      Seq(
        Seq("Data representation", "distributed collection of JVM objects (here SaleRecord)", "distributed table of rows with named, typed columns"),
        Seq("Schema", "unknown to Spark - lives only in your code", "known to Spark (printSchema) and used for optimisation"),
        Seq("In-memory format", "Java objects: headers, pointers, String objects", "Tungsten binary rows; cache is columnar + compressed"),
        Seq("API style", "functional lambdas: map, filter, reduceByKey", "declarative: select, filter, groupBy, agg, SQL"),
        Seq("Optimisation", "none - lambdas run exactly as written", "Catalyst optimizer, whole-stage code generation, AQE"),
        Seq("Type safety", "compile time (case-class fields)", "column names checked when the plan is analysed"),
        Seq("Best suited to", "unstructured data, fine-grained control", "structured data, aggregation, SQL-style analytics")
      ))

    val recordCols = Seq("category", "region", "product_name", "quantity_sold", "total_sales", "profit")
    val toRecord   = (r: Row) => SaleRecord(r.getString(0), r.getString(1), r.getString(2), r.getInt(3), r.getDouble(4), r.getDouble(5))

    // Both versions aggregate in Spark and sort the 3 result rows on the driver, so the timing compares the
    // distributed processing itself (a distributed sort of 3 rows would only add scheduling overhead).
    def rddQuery(rdd: RDD[SaleRecord]): Array[(String, Double, Long)] =
      rdd.map(r => (r.category, (r.totalSales, r.quantity.toLong)))
        .reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2))
        .collect()
        .map { case (c, (revenue, units)) => (c, revenue, units) }
        .sortBy(-_._2)

    def dfQuery(df: DataFrame): Array[(String, Double, Long)] =
      df.groupBy("category")
        .agg(sum("total_sales").as("revenue"), sum("quantity_sold").as("units"))
        .collect()
        .map(r => (r.getString(0), r.getDouble(1), r.getLong(2)))
        .sortBy(-_._2)

    Report.subSection("5.1  The same question - revenue and units per category - written both ways")
    println("""  RDD:        salesRdd.map(r => (r.category, (r.totalSales, r.quantity.toLong)))
              |                     .reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2))
              |                     .collect()                         // then sorted by revenue on the driver
              |
              |  DataFrame:  salesDf.groupBy("category")
              |                    .agg(sum("total_sales").as("revenue"), sum("quantity_sold").as("units"))
              |                    .collect()                          // then sorted by revenue on the driver""".stripMargin)

    val rdd1 = clean.select(recordCols.map(col): _*).rdd.map(toRecord).setName("sales_rdd").persist(StorageLevel.MEMORY_ONLY)
    described(spark, "Task 5 - materialise RDD cache")(rdd1.count())
    val rddResult = described(spark, "Task 5 - RDD query")(rddQuery(rdd1))
    val dfResult  = described(spark, "Task 5 - DataFrame query")(dfQuery(clean))
    val identical = rddResult.length == dfResult.length && rddResult.zip(dfResult).forall { case (a, b) =>
      a._1 == b._1 && math.abs(a._2 - b._2) < 0.01 && a._3 == b._3
    }
    println()
    Report.table(
      Seq("Category", "RDD revenue (Rs)", "DataFrame revenue (Rs)", "RDD units", "DataFrame units"),
      rddResult.toSeq.zip(dfResult.toSeq).map { case (a, b) => Seq(a._1, f"${a._2}%,.2f", f"${b._2}%,.2f", a._3, b._3) },
      rightAlign = Set(1, 2, 3, 4))
    Report.note(s"Results identical: $identical. The RDD side needs a case class and positional field access to rebuild " +
      "structure that the DataFrame already knows from its schema.")

    Report.subSection(s"5.2  Measured execution: original data and data replicated ${ScaleFactor}x (both cached in memory)")
    val scaled = clean.select(recordCols.map(col): _*)
      .crossJoin(spark.range(ScaleFactor).withColumnRenamed("id", "replica"))
      .drop("replica")
    scaled.createOrReplaceTempView("sales_scaled_df")
    spark.catalog.cacheTable("sales_scaled_df")
    val dfScaled    = spark.table("sales_scaled_df")
    val scaledRows  = described(spark, "Task 5 - materialise scaled DataFrame cache")(dfScaled.count())
    val rddScaled   = dfScaled.rdd.map(toRecord).setName("sales_scaled_rdd").persist(StorageLevel.MEMORY_ONLY)
    described(spark, "Task 5 - materialise scaled RDD cache")(rddScaled.count())

    def bench(label: String)(body: => Any): (Double, Long) = described(spark, s"Task 5 - benchmark $label") {
      body // warm-up run (JIT, code generation)
      val times = ArrayBuffer.empty[Double]
      var shuffleBytes = 0L
      (1 to TimedRuns).foreach { i =>
        monitor.sync()
        val before = monitor.shuffleBytesWritten
        val t0     = System.nanoTime()
        body
        times += (System.nanoTime() - t0) / 1e6
        monitor.sync()
        if (i == 1) shuffleBytes = monitor.shuffleBytesWritten - before
      }
      (times.sorted.apply(times.size / 2), shuffleBytes)
    }

    val (rddMs1, rddShuffle1) = bench("RDD 1x")(rddQuery(rdd1))
    val (dfMs1, dfShuffle1)   = bench("DataFrame 1x")(dfQuery(clean))
    val (rddMsN, rddShuffleN) = bench(s"RDD ${ScaleFactor}x")(rddQuery(rddScaled))
    val (dfMsN, dfShuffleN)   = bench(s"DataFrame ${ScaleFactor}x")(dfQuery(dfScaled))

    val storage = spark.sparkContext.getRDDStorageInfo
    def memOf(p: String => Boolean): Long = storage.find(i => p(i.name)).map(_.memSize).getOrElse(-1L)
    def cachedOf(p: String => Boolean): String =
      storage.find(i => p(i.name)).map(i => s"${i.numCachedPartitions}/${i.numPartitions}").getOrElse("n/a")
    val rddMem1 = memOf(_ == "sales_rdd")
    val rddMemN = memOf(_ == "sales_scaled_rdd")
    val dfMem1  = memOf(_.contains("sales_clean"))
    val dfMemN  = memOf(_.contains("sales_scaled_df"))
    def mb(b: Long): String = if (b < 0) "n/a" else f"${b / 1048576.0}%.2f MB"
    def kb(b: Long): String = f"${b / 1024.0}%.1f KB"

    Report.table(
      Seq("Metric", "RDD (1x)", "DataFrame (1x)", s"RDD (${ScaleFactor}x)", s"DataFrame (${ScaleFactor}x)"),
      Seq(
        Seq("Rows", rdd1.count(), clean.count(), scaledRows, scaledRows),
        Seq(s"Median time of $TimedRuns runs", f"$rddMs1%.1f ms", f"$dfMs1%.1f ms", f"$rddMsN%.1f ms", f"$dfMsN%.1f ms"),
        Seq("Shuffle data written", kb(rddShuffle1), kb(dfShuffle1), kb(rddShuffleN), kb(dfShuffleN)),
        Seq("Size of the cached data", mb(rddMem1), mb(dfMem1), mb(rddMemN), mb(dfMemN)),
        Seq("Partitions held in memory", cachedOf(_ == "sales_rdd"), cachedOf(_.contains("sales_clean")),
          cachedOf(_ == "sales_scaled_rdd"), cachedOf(_.contains("sales_scaled_df")))
      ),
      rightAlign = Set(1, 2, 3, 4))
    val speed = if (dfMsN <= rddMsN) f"was ${rddMsN / dfMsN}%.1fx faster than" else f"was ${dfMsN / rddMsN}%.1fx slower than"
    Report.note(f"At ${ScaleFactor}x the DataFrame query ($dfMsN%.0f ms) $speed the RDD query ($rddMsN%.0f ms), shuffled " +
      f"${rddShuffleN.toDouble / dfShuffleN}%.1fx less data, and its cache used ${rddMemN.toDouble / dfMemN}%.1fx less memory " +
      f"(Storage tab of the Spark UI). Adding ${scaledRows - clean.count()}%,d rows cost the RDD ${rddMsN - rddMs1}%.0f ms and the " +
      f"DataFrame ${dfMsN - dfMs1}%.0f ms. (At 1x the 'sales_clean' cache holds all 17 columns; the RDD keeps only 6 fields.)")
    if (dfMsN <= rddMsN)
      Report.bullet("Why the DataFrame is faster: Catalyst knows the schema and the whole query, so it reads only the " +
        "needed columns from the compact columnar cache, aggregates binary rows with whole-stage generated code and " +
        "shuffles small pre-aggregated rows, while the RDD runs opaque lambdas over individual Java objects.")
    else
      Report.bullet("Why the RDD is not slower in this test: its MEMORY_ONLY cache keeps ready-made Java objects, so the " +
        "lambdas do no decoding at all - paid for with far more memory. Every DataFrame query also pays a fixed cost for " +
        "Catalyst planning, code generation and AQE (which runs the shuffle as a separate job); that cost is visible in " +
        "the 1x column, and the extra time per extra row is similar for both.")
    Report.bullet("Where DataFrames pay off: the much smaller cache lets far more data stay in memory (an object RDD " +
      "spills or recomputes much sooner and puts pressure on the garbage collector), shuffles are smaller, and when " +
      "reading files Catalyst prunes columns and pushes filters into the scan (Task 7), whereas an RDD must read and " +
      "parse every field of every line. The optimizer also rewrites complex multi-step queries and chooses join " +
      "strategies, which hand-written RDD code cannot get for free.")
    println()
    println("  RDD lineage (Spark only sees a chain of opaque functions - nothing to optimise):")
    println(rdd1.map(r => (r.category, (r.totalSales, r.quantity.toLong))).reduceByKey((a, b) => (a._1 + b._1, a._2 + b._2))
      .toDebugString.split("\n").map("    " + _).mkString("\n"))
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 6
  // ---------------------------------------------------------------------------------------------
  private def task6ExecutionPlanAndDag(spark: SparkSession, path: String, monitor: SparkJobMonitor): Unit = {
    Report.section("TASK 6 - EXECUTION PLAN AND DAG (SPARK UI)")
    Report.bullet("SQL / DataFrame tab: one entry per query with its physical plan drawn as a graph (scan, aggregate, " +
      "exchange = shuffle, sort) and per-operator metrics. Jobs / Stages tabs: the DAG of stages and tasks each query " +
      "ran. Storage tab: cached DataFrames and RDDs with their memory size. Screenshots are in docs/images.")

    // Run straight from the CSV (no cache) so the plan and the DAG show every step, starting with the file scan.
    val query = spark.read.option("header", "true").option("escape", "\"").schema(TransactionSchema).csv(path)
      .withColumn("total_sales", round(col("quantity_sold") * col("unit_price") * (lit(1.0) - col("discount")), 2))
      .groupBy("category")
      .agg(count(lit(1)).as("transactions"), sum("total_sales").as("revenue"))
      .orderBy(desc("revenue"))
    println("""  val query = spark.read.schema(TransactionSchema).csv("data/sales_transactions.csv")
              |    .withColumn("total_sales", round(col("quantity_sold") * col("unit_price") * (lit(1.0) - col("discount")), 2))
              |    .groupBy("category").agg(count(lit(1)).as("transactions"), sum("total_sales").as("revenue"))
              |    .orderBy(desc("revenue"))""".stripMargin)
    Report.note("Run directly on the CSV file (not the cached clean table) so the plan starts at the file scan; its " +
      "totals therefore still include the one duplicate line that Task 3 removes.")

    Report.subSection("Physical plan of 'revenue by category'          query.explain(\"formatted\")")
    query.explain("formatted")

    val (result, stages) = monitor.capture(described(spark, "Task 6 - revenue by category (plan and DAG)")(query.collect()))
    println("  Jobs and stages it launched (captured by the SparkListener):")
    stages.groupBy(_.jobId).toSeq.sortBy(_._1).foreach { case (jobId, st) =>
      println(s"    Job $jobId")
      st.foreach(v => println(f"      Stage ${v.stageId}%-4d ${v.kind}%-16s ${v.tasks}%3d task(s)   ${v.status}%-17s [${v.callSite}]"))
    }
    println(s"  Result: ${result.map(r => f"${r.getString(0)}=Rs ${r.getDouble(2)}%,.0f").mkString(", ")}")
    println()
    Report.bullet("Reading the plan bottom-up: Scan csv reads only the 4 needed columns; Project computes total_sales; HashAggregate (partial) " +
      "pre-aggregates inside each partition; Exchange hashpartitioning(category) is the shuffle (a stage boundary); " +
      "HashAggregate (final) merges the partial sums; Exchange rangepartitioning + Sort implement orderBy. Operators " +
      "marked * (n) are fused by whole-stage code generation into a single generated Java function.")
    Report.bullet("AdaptiveSparkPlan: Adaptive Query Execution re-optimises at run time from real shuffle statistics - " +
      "it coalesces the 200 configured shuffle partitions into a few. Each shuffle runs as its own small job, so stages " +
      "already computed show as SKIPPED.")
  }

  // ---------------------------------------------------------------------------------------------
  // TASK 7
  // ---------------------------------------------------------------------------------------------
  private def task7LazyEvaluationAndOptimisation(spark: SparkSession, path: String, monitor: SparkJobMonitor): Unit = {
    Report.section("TASK 7 - LAZY EVALUATION AND HOW SPARK OPTIMISES DATAFRAME QUERIES")

    Report.subSection("7.1  Reading is lazy - unless Spark has to look at the data to infer the schema")
    def jobsFor[T](body: => T): (T, Int) = { monitor.sync(); val b = monitor.jobsStarted; val r = body; monitor.sync(); (r, monitor.jobsStarted - b) }
    val (_, inferJobs) = jobsFor(spark.read.option("header", "true").option("escape", "\"").option("inferSchema", "true").csv(path))
    val (fileDf, explicitJobs) = jobsFor(spark.read.option("header", "true").option("escape", "\"").schema(TransactionSchema).csv(path))
    Report.table(
      Seq("Code", "Jobs launched"),
      Seq(
        Seq("spark.read.option(\"inferSchema\", \"true\").csv(path)", inferJobs),
        Seq("spark.read.schema(TransactionSchema).csv(path)", explicitJobs)),
      rightAlign = Set(1))
    Report.note("Schema inference must scan the file, so it runs jobs immediately. With an explicit schema, reading is " +
      "a pure transformation: nothing is read until an action.")

    Report.subSection("7.2  Transformations build a plan; only the action executes it")
    monitor.sync()
    val jobsBefore = monitor.jobsStarted
    val t0 = System.nanoTime()
    val techByRegion = fileDf
      .filter(col("category") === "Technology")
      .withColumn("total_sales", col("quantity_sold") * col("unit_price") * (lit(1.0) - col("discount")))
      .groupBy("region")
      .agg(round(sum("total_sales"), 2).as("technology_revenue"))
      .orderBy(desc("technology_revenue"))
      .select(col("region"), format_number(col("technology_revenue"), 2).as("technology_revenue_inr"))
    val defineMs = (System.nanoTime() - t0) / 1e6
    monitor.sync()
    val jobsAfterDefine = monitor.jobsStarted - jobsBefore
    println("""  val techByRegion = fileDf.filter(col("category") === "Technology")
              |    .withColumn("total_sales", col("quantity_sold") * col("unit_price") * (lit(1.0) - col("discount")))
              |    .groupBy("region").agg(round(sum("total_sales"), 2).as("technology_revenue"))
              |    .orderBy(desc("technology_revenue"))
              |    .select(col("region"), format_number(col("technology_revenue"), 2).as("technology_revenue_inr"))""".stripMargin)
    Report.keyValue("Time to define 5 transformations" -> f"$defineMs%.1f ms", "Jobs launched" -> jobsAfterDefine)
    println()
    println("  techByRegion.show()  - the action:")
    val (_, actionJobs) = jobsFor(described(spark, "Task 7.2 - lazy evaluation action")(techByRegion.show()))
    Report.keyValue("Jobs launched by show()" -> actionJobs)

    Report.subSection("7.3  Catalyst optimizer: what Spark does to a deliberately inefficient query")
    println("""  val query = fileDf
              |    .withColumn("gross_amount", col("quantity_sold") * col("unit_price"))
              |    .withColumn("gst_rate", lit(0.09) * lit(2))          // constant expression, never used later
              |    .filter(col("quantity_sold") >= 5)                   // two separate filters ...
              |    .filter(col("region") === "West")                    // ... written after the projections
              |    .select("category", "region", "quantity_sold", "gross_amount", "gst_rate")
              |    .groupBy("category").agg(round(sum("gross_amount"), 2).as("west_bulk_revenue"))""".stripMargin)
    val query = fileDf
      .withColumn("gross_amount", col("quantity_sold") * col("unit_price"))
      .withColumn("gst_rate", lit(0.09) * lit(2))
      .filter(col("quantity_sold") >= 5)
      .filter(col("region") === "West")
      .select("category", "region", "quantity_sold", "gross_amount", "gst_rate")
      .groupBy("category").agg(round(sum("gross_amount"), 2).as("west_bulk_revenue"))

    val qe = query.queryExecution
    println("\n  == Analyzed logical plan (what was written) ==")
    println(indent(qe.analyzed.treeString))
    println("  == Optimized logical plan (after Catalyst) ==")
    println(indent(qe.optimizedPlan.treeString))
    println("  == Physical plan ==")
    println(indent(qe.executedPlan.treeString))

    def filters(p: LogicalPlan): Int = p.collect { case f: LogicalFilter => f }.size
    val scanMeta      = qe.sparkPlan.collectFirst { case s: FileSourceScanExec => s.metadata }.getOrElse(Map.empty[String, String])
    val pushedFilters = scanMeta.getOrElse("PushedFilters", "(none)")
    val readSchema    = scanMeta.getOrElse("ReadSchema", "(not shown)")
    Report.table(
      Seq("Optimisation", "Evidence from the plans above"),
      Seq(
        Seq("Combine filters", s"Filter operators: ${filters(qe.analyzed)} in the analyzed plan -> ${filters(qe.optimizedPlan)} after optimisation"),
        Seq("Predicate pushdown", s"pushed into the CSV scan - PushedFilters: $pushedFilters"),
        Seq("Column pruning", s"only 4 of 14 columns are read - ReadSchema: $readSchema"),
        Seq("Dead-column elimination", s"'gst_rate' appears in the optimized plan: ${qe.optimizedPlan.treeString.contains("gst_rate")}"),
        Seq("Filter before compute", "gross_amount is now calculated only for rows that pass the filter"),
        Seq("Whole-stage codegen", "operators marked *(n) in the physical plan run as one generated function")
      ))

    Report.subSection("7.4  Constant folding")
    val folded = fileDf.select((col("unit_price") * (lit(100) - lit(18)) / lit(100)).as("price_after_18pct_off"))
    println("  Written   : col(\"unit_price\") * (lit(100) - lit(18)) / lit(100)")
    println("  Optimized : " + folded.queryExecution.optimizedPlan.treeString.split("\n").head.trim)
    Report.note("Catalyst evaluated 100 - 18 = 82 once at planning time instead of once per row.")

    Report.subSection("7.5  The DataFrame API and Spark SQL compile to the same optimized plan")
    fileDf.createOrReplaceTempView("sales_file")
    val viaSql = spark.sql("SELECT category, ROUND(SUM(quantity_sold * unit_price), 2) AS west_bulk_revenue " +
      "FROM sales_file WHERE quantity_sold >= 5 AND region = 'West' GROUP BY category")
    val viaApi = fileDf.filter(col("quantity_sold") >= 5 && col("region") === "West")
      .groupBy("category").agg(round(sum(col("quantity_sold") * col("unit_price")), 2).as("west_bulk_revenue"))
    def normalised(p: LogicalPlan): String = p.treeString.replaceAll("#\\d+L?", "#")
    val same = normalised(viaSql.queryExecution.optimizedPlan) == normalised(viaApi.queryExecution.optimizedPlan)
    println("  SQL : SELECT category, ROUND(SUM(quantity_sold * unit_price), 2) ... WHERE quantity_sold >= 5 AND region = 'West' GROUP BY category")
    println("  API : fileDf.filter(...).groupBy(\"category\").agg(round(sum(col(\"quantity_sold\") * col(\"unit_price\")), 2))")
    Report.keyValue("Optimized plans identical (ignoring expression IDs)" -> same)

    Report.subSection("7.6  Adaptive Query Execution re-plans at run time")
    val rows = described(spark, "Task 7.6 - optimised query (AQE)")(query.collect())
    println(s"  Result: ${rows.map(r => f"${r.getString(0)}=Rs ${r.getDouble(1)}%,.0f").mkString(", ")}")
    val finalPlan = query.queryExecution.executedPlan.treeString
    println("  Final plan after execution:")
    println(indent(finalPlan))
    Report.note(s"isFinalPlan=true: AQE replaced the initial plan using real shuffle statistics" +
      (if (finalPlan.contains("coalesced")) " - the shuffle read was coalesced from 200 partitions into far fewer." else "."))
  }

  // ---------------------------------------------------------------------------------------------
  private def printSummary(monitor: SparkJobMonitor): Unit = {
    monitor.sync()
    Report.banner("SUMMARY - ALL ASSIGNMENT TASKS EXECUTED")
    Report.table(
      Seq("Task", "Requirement", "Implemented with"),
      Seq(
        Seq("1", "CSV dataset with the required attributes", "PrepareDataset -> data/sales_transactions.csv"),
        Seq("2", "DataFrame from the CSV", "spark.read.schema(...).csv(...) + cacheTable"),
        Seq("3", "Schema, data quality, totals, category / product / location revenue, > Rs 10,000",
          "printSchema, null & rule checks, withColumn, groupBy/agg, orderBy/limit, filter"),
        Seq("4", "Grouping, aggregation, sorting, filtering", "year trend, window rank, pivot, discount bands, HAVING-style filter"),
        Seq("5", "RDD vs DataFrame", "same query both ways: results, timing, shuffle bytes, cache size"),
        Seq("6", "Execution plan and DAG", "explain(\"formatted\"), captured jobs/stages, Spark UI screenshots"),
        Seq("7", "Lazy evaluation and optimisation", "job counts, analyzed vs optimized plans, pushdown, pruning, AQE")
      ))
    Report.keyValue("Spark jobs run" -> monitor.jobsStarted, "Stages completed" -> monitor.stagesCompleted)
  }

  private def indent(text: String): String = text.split("\n").map("    " + _).mkString("\n")
}
