import os
from pyspark.sql import SparkSession                 # Entry point for all PySpark functionality
from pyspark.sql import functions as F               # Built-in SQL transformation functions (trim, upper, when, round...)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType  # Explicit data types

def run_spark_pipeline():
    # 1. INITIALIZE SPARK SESSION
    spark = (SparkSession.builder
             .appName("FXSalesTransform")            # Name displayed in Spark monitoring logs
             .master("local[*]")                     # Runs locally using all available CPU cores
             .getOrCreate())                         # Starts Spark or reuses an existing session

    # 2. DEFINE EXPLICIT SCHEMA FOR THE .DAT FILE (Prevents slow auto-guessing & preserves formatting)
    sales_schema = StructType([
        StructField("rec_type", StringType(), True), # 'HDR', 'DTL', or 'TRL'
        StructField("tx_id", StringType(), True),    # Transaction ID (e.g., 'TX-0000001')
        StructField("region", StringType(), True),   # Messy region string (e.g., 'bajio ')
        StructField("currency", StringType(), True), # 'USD', 'EUR', or 'MXN'
        StructField("amount", DoubleType(), True)    # Original sale amount (blank strings become null)
    ])

    # 3. READ BOTH RAW DATA SOURCES
    df_raw_sales = (spark.read
                    .option("delimiter", "|")        # Splits columns by pipe '|'
                    .schema(sales_schema)            # Applies our strict schema
                    .csv("data/raw/daily_sales.dat"))# Reads the mainframe dump lazily

    # Read the multi-line JSON file created by our API script
    df_fx = spark.read.option("multiline", "true").json("data/raw/fx_rates.json")

    # 4. CLEAN & TRANSFORM THE SALES DATA
    df_clean_sales = (
        df_raw_sales
        .filter(F.col("rec_type") == "DTL")          # Drops 'HDR' and 'TRL' control lines
        .drop("rec_type")                            # Removes rec_type column since all remaining rows are 'DTL'
        .withColumn("region", F.upper(F.trim(F.col("region"))))  # Fixes 'bajio ' / ' CDMX' -> 'BAJIO' / 'CDMX'
        .withColumn("is_missing_amt", F.col("amount").isNull())  # Flags the ~1% corrupted/blank amounts for auditing
        .fillna({"amount": 0.0})                     # Replaces null amounts with 0.0 so math doesn't break
    )

    # 5. JOIN SALES WITH LIVE API EXCHANGE RATES & CALCULATE MXN TOTALS
    df_enriched = (
        df_clean_sales
        .join(F.broadcast(df_fx), on="currency", how="left")  # Broadcast join: super fast since df_fx is tiny (3 rows)!
        .withColumn("amount_mxn", F.round(F.col("amount") * F.col("mxn_rate"), 2))  # Converts USD/EUR into MXN
        .withColumn(
            "risk_tier",                             # Categorizes transactions based on MXN value
            F.when(F.col("is_missing_amt"), "DATA_ERROR")
             .when(F.col("amount_mxn") >= 100000, "HIGH_VALUE")
             .otherwise("STANDARD")
        )
    )

    # 6. PREVIEW RESULTS IN TERMINAL
    print("=== Sample Enriched Transactions ===")
    df_enriched.show(10, truncate=False)             # Triggers Spark execution and prints top 10 rows

    print("=== Summary by Region & Risk Tier ===")
    (df_enriched
     .groupBy("region", "risk_tier")
     .agg(
         F.count("*").alias("tx_count"),
         F.round(F.sum("amount_mxn"), 2).alias("total_mxn")
     )
     .orderBy("region", "risk_tier")
     .show())

        # 7. SAVE CLEAN OUTPUT USING PURE PYSPARK + BUILT-IN PYTHON (Zero Windows DLL / Hadoop issues)
    import json
    os.makedirs("data/processed", exist_ok=True)
    output_path = "data/processed/enriched_sales.jsonl"

    with open(output_path, "w", encoding="utf-8") as f:
        for row in df_enriched.toLocalIterator():
            f.write(json.dumps(row.asDict()) + "\n")

    print(f"Successfully wrote {df_enriched.count()} enriched records to {output_path}")

    spark.stop()                                     # Cleanly shuts down the JVM Spark engine


if __name__ == "__main__":
    run_spark_pipeline()
