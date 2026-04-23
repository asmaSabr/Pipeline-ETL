from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, to_date, date_format

# Créer la session Spark AVEC la config HDFS
spark = SparkSession.builder \
    .appName("RetailTransformation") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .config("spark.hadoop.dfs.client.use.datanode.hostname", "true") \
    .getOrCreate()

# Force la config HDFS
spark.sparkContext._jsc.hadoopConfiguration().set("fs.defaultFS", "hdfs://namenode:9000")
spark.sparkContext._jsc.hadoopConfiguration().set("dfs.client.use.datanode.hostname", "true")
spark.sparkContext._jsc.hadoopConfiguration().set("dfs.replication", "1")
# Vérifie
print("HDFS configuré:", spark.sparkContext._jsc.hadoopConfiguration().get("fs.defaultFS"))

spark.sparkContext.setLogLevel("ERROR")

print("=== LECTURE DES DONNÉES ===")

df_customers = spark.read.csv("hdfs://namenode:9000/data/bronze/customers/").toDF(
    "customer_id", "customer_fname", "customer_lname",
    "customer_email", "customer_password", "customer_street",
    "customer_city", "customer_state", "customer_zipcode"
)

df_orders = spark.read.csv("hdfs://namenode:9000/data/bronze/orders/").toDF(
    "order_id", "order_date", "order_customer_id", "order_status"
)

df_order_items = spark.read.csv("hdfs://namenode:9000/data/bronze/order_items/").toDF(
    "order_item_id", "order_item_order_id", "order_item_product_id",
    "order_item_quantity", "order_item_subtotal", "order_item_product_price"
)

df_products = spark.read.csv("hdfs://namenode:9000/data/bronze/products/").toDF(
    "product_id", "product_category_id", "product_name",
    "product_description", "product_price", "product_image"
)

print("✅ Données lues avec succès")

# Q9 — Supprimer les doublons
print("\n=== Q9 : SUPPRESSION DES DOUBLONS ===")
before = df_customers.count()
df_customers = df_customers.dropDuplicates()
after = df_customers.count()
print(f"Customers: {before} → {after} (supprimé {before - after} doublons)")

# Q10 — Gérer les valeurs nulles
print("\n=== Q10 : VALEURS NULLES ===")
df_customers = df_customers.dropna(subset=["customer_id", "customer_fname"])
df_orders = df_orders.dropna(subset=["order_id", "order_date"])
df_order_items = df_order_items.dropna()
print("✅ Valeurs nulles gérées")

# Q11 — Standardiser les dates
print("\n=== Q11 : STANDARDISATION DES DATES ===")
df_orders = df_orders.withColumn(
    "order_date",
    date_format(to_date(col("order_date")), "yyyy-MM-dd")
)
df_orders.select("order_id", "order_date").show(5)

# Q12 — Filtrer les transactions invalides
print("\n=== Q12 : FILTRER TRANSACTIONS INVALIDES ===")
before = df_order_items.count()
df_order_items = df_order_items.filter(col("order_item_quantity") > 0)
df_order_items = df_order_items.filter(col("order_item_subtotal") > 0)
after = df_order_items.count()
print(f"Order items: {before} → {after} (supprimé {before - after} invalides)")

# Q13 — Joindre les tables
print("\n=== Q13 : JOINTURE DES TABLES ===")
df_silver = df_orders \
    .join(df_customers, df_orders.order_customer_id == df_customers.customer_id) \
    .join(df_order_items, df_orders.order_id == df_order_items.order_item_order_id) \
    .join(df_products, df_order_items.order_item_product_id == df_products.product_id) \
    .select(
        "order_id", "order_date", "order_status",
        "customer_fname", "customer_lname", "customer_city", "customer_state",
        "product_name", "product_price",
        "order_item_quantity", "order_item_subtotal"
    )

df_silver.show(5)
print(f"Total lignes Silver: {df_silver.count()}")

# Q14 & Q15 — Sauvegarder en Parquet partitionné dans HDFS
print("\n=== Q14 & Q15 : SAUVEGARDE EN PARQUET PARTITIONNÉ ===")
df_silver.write \
    .mode("overwrite") \
    .partitionBy("order_status") \
    .parquet("hdfs://namenode:9000/data/silver/orders_silver")

print("✅ Données Silver sauvegardées dans HDFS !")
spark.stop()