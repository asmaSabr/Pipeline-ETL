from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, count, round, year, month, dayofmonth, quarter

# Session Spark
spark = SparkSession.builder \
    .appName("GoldLayer") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .config("spark.hadoop.dfs.client.use.datanode.hostname", "true") \
    .getOrCreate()

spark.sparkContext._jsc.hadoopConfiguration().set("fs.defaultFS", "hdfs://namenode:9000")
spark.sparkContext._jsc.hadoopConfiguration().set("dfs.client.use.datanode.hostname", "true")
spark.sparkContext.setLogLevel("ERROR")

print("=== LECTURE SILVER ===")

# Lire les données Silver
df_silver = spark.read.parquet("hdfs://namenode:9000/data/silver/orders_silver")
df_silver.show(5)
print(f"Total lignes: {df_silver.count()}")

# ─── Q16 : Table de faits ─────────────────────────
print("\n=== Q16 : FACT TABLE SALES ===")

df_fact = df_silver \
    .withColumn("revenue", col("order_item_subtotal")) \
    .withColumn("quantity", col("order_item_quantity")) \
    .withColumn("profit", round(col("order_item_subtotal") * 0.4, 2))

df_fact.select("order_id", "order_date", "product_name", 
               "revenue", "quantity", "profit").show(5)

# ─── Q17 : Dimensions ─────────────────────────────
print("\n=== Q17 : DIMENSION TEMPS ===")

df_dim_time = df_silver.select(
    col("order_date"),
    year(col("order_date")).alias("year"),
    month(col("order_date")).alias("month"),
    dayofmonth(col("order_date")).alias("day"),
    quarter(col("order_date")).alias("quarter")
).distinct()

df_dim_time.show(5)

print("\n=== Q17 : DIMENSION CLIENT ===")
df_dim_customer = df_silver.select(
    "customer_fname", "customer_lname",
    "customer_city", "customer_state"
).distinct()
df_dim_customer.show(5)

print("\n=== Q17 : DIMENSION PRODUIT ===")
df_dim_product = df_silver.select(
    "product_name", "product_price"
).distinct()
df_dim_product.show(5)

# ─── Q18 : Agrégations ────────────────────────────
print("\n=== Q18 : REVENUE PAR JOUR ===")
df_revenue_day = df_fact.groupBy("order_date") \
    .agg(
        round(sum("revenue"), 2).alias("total_revenue"),
        sum("quantity").alias("total_quantity"),
        count("order_id").alias("nb_orders")
    ).orderBy("order_date")
df_revenue_day.show(10)

print("\n=== Q18 : REVENUE PAR ETAT ===")
df_revenue_state = df_fact.groupBy("customer_state") \
    .agg(
        round(sum("revenue"), 2).alias("total_revenue"),
        count("order_id").alias("nb_orders")
    ).orderBy(col("total_revenue").desc())
df_revenue_state.show(10)

print("\n=== Q18 : TOP 10 PRODUITS ===")
df_top_products = df_fact.groupBy("product_name") \
    .agg(
        round(sum("revenue"), 2).alias("total_revenue"),
        sum("quantity").alias("total_quantity")
    ).orderBy(col("total_revenue").desc())
df_top_products.show(10)

# ─── Sauvegarde Gold dans HDFS ────────────────────
print("\n=== SAUVEGARDE GOLD ===")

df_revenue_day.write.mode("overwrite") \
    .parquet("hdfs://namenode:9000/data/gold/revenue_by_day")

df_revenue_state.write.mode("overwrite") \
    .parquet("hdfs://namenode:9000/data/gold/revenue_by_state")

df_top_products.write.mode("overwrite") \
    .parquet("hdfs://namenode:9000/data/gold/top_products")

print("✅ Gold Layer sauvegardée dans HDFS !")
spark.stop()