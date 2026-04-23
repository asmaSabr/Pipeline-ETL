from pyspark.sql import SparkSession

# Démarrer une session Spark
spark = SparkSession.builder \
    .appName("Register_Gold_Tables") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

# Liste des dossiers Gold dans HDFS
gold_tables = [
    "avg_order_per_customer", "best_products", "category_contribution",
    "cube_analysis", "product_ranking", "revenue_by_category",
    "revenue_by_day", "revenue_by_month", "revenue_by_region_month",
    "revenue_by_state", "rollup_analysis", "running_total",
    "seasonal_trends", "top_customers", "top_products", "yoy_growth"
]

print("🔄 Début de l'enregistrement des tables...")

for table in gold_tables:
    hdfs_path = f"/data/gold/{table}" # Chemin HDFS relatif
    table_name = table # Nom simple pour la table

    try:
        print(f"📂 Création de la table externe : {table_name}")
        
        # On crée une table EXTERNE qui pointe vers le dossier existant
        # Cela évite de déplacer les fichiers et c'est instantané
        spark.sql(f"""
            CREATE EXTERNAL TABLE IF NOT EXISTS {table_name}
            STORED AS PARQUET
            LOCATION '{hdfs_path}'
        """)
        
        # Vérification rapide
        count = spark.sql(f"SELECT COUNT(*) FROM {table_name}").collect()[0][0]
        print(f"   ✅ Table {table_name} créée ({count} lignes)")

    except Exception as e:
        print(f"   ❌ Erreur pour {table_name}: {e}")

print("✅ Terminé ! Les tables sont maintenant visibles via le Thrift Server.")
spark.stop()