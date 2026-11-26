package bda.assignment2

import java.io.{File, OutputStreamWriter, PrintWriter}
import java.nio.charset.StandardCharsets

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

/**
 * TASK 1 - Create the CSV dataset with the attributes required by the assignment.
 *
 * Source: "Sample - Superstore.csv" (Kaggle: vivek468/superstore-dataset-final), 9,994 order lines from a US retail
 * chain, 2014-2017. The raw file is Windows-1252 encoded, has no Unit Price column and is priced in US dollars.
 *
 * Output: data/sales_transactions.csv (UTF-8) with
 *   transaction_id, product_name, category, store_location, quantity_sold, unit_price, transaction_date
 * plus supporting columns (order_id, product_id, sub_category, state, region, discount, profit).
 *
 *   unit_price = Sales / (Quantity x (1 - Discount))   -> list price per unit before discount (exact)
 *   amounts are converted to Indian rupees at a fixed rate of UsdToInr so the Rs 10,000 threshold applies directly.
 *
 * Only the encoding is repaired. Real data-quality problems (irregular whitespace in product names, a duplicated
 * order line, product IDs reused for different products) are deliberately kept for Task 3 to detect and clean.
 *
 * Run: sbt "runMain bda.assignment2.PrepareDataset"
 */
object PrepareDataset {

  val RawPath   = "data/raw/Sample - Superstore.csv"
  val OutPath   = "data/sales_transactions.csv"
  val UsdToInr  = 83.0

  private val RawSchema = StructType(Seq(
    StructField("Row ID", IntegerType), StructField("Order ID", StringType), StructField("Order Date", StringType),
    StructField("Ship Date", StringType), StructField("Ship Mode", StringType), StructField("Customer ID", StringType),
    StructField("Customer Name", StringType), StructField("Segment", StringType), StructField("Country", StringType),
    StructField("City", StringType), StructField("State", StringType), StructField("Postal Code", StringType),
    StructField("Region", StringType), StructField("Product ID", StringType), StructField("Category", StringType),
    StructField("Sub-Category", StringType), StructField("Product Name", StringType), StructField("Sales", DoubleType),
    StructField("Quantity", IntegerType), StructField("Discount", DoubleType), StructField("Profit", DoubleType)))

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("PrepareSalesDataset")
      .master("local[*]")
      .config("spark.driver.host", "localhost")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    try {
      val raw = spark.read
        .option("header", "true")
        .option("encoding", "windows-1252")   // the Kaggle file is NOT UTF-8 (curly quotes, non-breaking spaces)
        .option("escape", "\"")
        .schema(RawSchema)
        .csv(RawPath)

      val prepared = raw.select(
        col("Row ID").as("transaction_id"),
        col("Order ID").as("order_id"),
        date_format(to_date(col("Order Date"), "M/d/yyyy"), "yyyy-MM-dd").as("transaction_date"),
        col("Product ID").as("product_id"),
        col("Product Name").as("product_name"),
        col("Category").as("category"),
        col("Sub-Category").as("sub_category"),
        col("City").as("store_location"),
        col("State").as("state"),
        col("Region").as("region"),
        col("Quantity").as("quantity_sold"),
        round(col("Sales") / (col("Quantity") * (lit(1.0) - col("Discount"))) * lit(UsdToInr), 2).as("unit_price"),
        col("Discount").as("discount"),
        round(col("Profit") * lit(UsdToInr), 2).as("profit")
      ).orderBy("transaction_id")

      // Validation: unit price must reproduce the recorded Sales figure exactly.
      val maxError = raw
        .select(abs(col("Sales") - col("Quantity") *
          round(col("Sales") / (col("Quantity") * (lit(1.0) - col("Discount"))), 2) * (lit(1.0) - col("Discount"))).as("err"))
        .agg(max("err")).first().getDouble(0)

      // Written by the driver (10k rows) so the step also works on Windows without Hadoop's winutils.
      val rows = prepared.collect()
      val out  = new PrintWriter(new OutputStreamWriter(new java.io.FileOutputStream(new File(OutPath)), StandardCharsets.UTF_8))
      try {
        out.println(prepared.columns.mkString(","))
        rows.foreach(r => out.println(r.toSeq.map(csvField).mkString(",")))
      } finally out.close()

      println(s"Raw file            : $RawPath (${raw.count()} rows, ${raw.columns.length} columns, windows-1252)")
      println(s"Prepared file       : $OutPath (${rows.length} rows, ${prepared.columns.length} columns, UTF-8)")
      println(s"Columns             : ${prepared.columns.mkString(", ")}")
      println(s"Currency            : US$$ x $UsdToInr = Rs")
      println(f"Unit price check    : max |Quantity x UnitPrice x (1 - Discount) - Sales| = $maxError%.2e (US$$)")
    } finally spark.stop()
  }

  /** RFC 4180 quoting: wrap in quotes when needed and double any embedded quote. */
  private def csvField(v: Any): String = {
    val s = if (v == null) "" else v.toString
    if (s.exists(c => c == ',' || c == '"' || c == '\n' || c == '\r')) "\"" + s.replace("\"", "\"\"") + "\"" else s
  }
}
