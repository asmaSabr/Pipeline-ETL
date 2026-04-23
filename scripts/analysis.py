from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum, count, round, year, month, avg, desc,
    when, dense_rank, lag, percent_rank
)
from pyspark.sql.window import Window

# ─── Session Spark ────────────────────────────────
spark = SparkSession.builder \
    .appName("MultidimensionalAnalysis") \
    .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:9000") \
    .config("spark.hadoop.dfs.client.use.datanode.hostname", "true") \
    .getOrCreate()

spark.sparkContext._jsc.hadoopConfiguration().set("fs.defaultFS", "hdfs://namenode:9000")
spark.sparkContext._jsc.hadoopConfiguration().set("dfs.client.use.datanode.hostname", "true")
spark.sparkContext.setLogLevel("ERROR")

# ─── Lecture Silver ───────────────────────────────
print("=== LECTURE SILVER ===")
df = spark.read.parquet("hdfs://namenode:9000/data/silver/orders_silver")
df.createOrReplaceTempView("sales")
print(f"Total lignes Silver: {df.count()}")

# ─── Q19 : Revenue par mois ───────────────────────
print("\n=== Q19 : REVENUE PAR MOIS ===")
q19 = spark.sql("""
    SELECT 
        YEAR(order_date) as year,
        MONTH(order_date) as month,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue,
        COUNT(DISTINCT order_id) as nb_orders
    FROM sales
    GROUP BY YEAR(order_date), MONTH(order_date)
    ORDER BY year, month
""")
q19.show(20)
q19.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/revenue_by_month")

# ─── Q20 : Revenue par categorie ──────────────────
print("\n=== Q20 : REVENUE PAR CATEGORIE ===")
q20 = spark.sql("""
    SELECT 
        product_name,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue,
        SUM(order_item_quantity) as total_quantity
    FROM sales
    GROUP BY product_name
    ORDER BY total_revenue DESC
""")
q20.show(10)
q20.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/revenue_by_category")

# ─── Q21 : Top 10 clients ─────────────────────────
print("\n=== Q21 : TOP 10 CLIENTS PAR REVENUE ===")
q21 = spark.sql("""
    SELECT 
        customer_fname,
        customer_lname,
        customer_city,
        customer_state,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue,
        COUNT(DISTINCT order_id) as nb_orders
    FROM sales
    GROUP BY customer_fname, customer_lname, customer_city, customer_state
    ORDER BY total_revenue DESC
    LIMIT 10
""")
q21.show()
q21.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/top_customers")

# ─── Q22 : Meilleurs produits ─────────────────────
print("\n=== Q22 : MEILLEURS PRODUITS ===")
q22 = spark.sql("""
    SELECT 
        product_name,
        SUM(order_item_quantity) as total_quantity,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue
    FROM sales
    GROUP BY product_name
    ORDER BY total_quantity DESC
    LIMIT 10
""")
q22.show()
q22.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/best_products")

# ─── Q23 : Revenue par region et mois ─────────────
print("\n=== Q23 : REVENUE PAR REGION ET MOIS ===")
q23 = spark.sql("""
    SELECT 
        customer_state as region,
        YEAR(order_date) as year,
        MONTH(order_date) as month,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue
    FROM sales
    GROUP BY customer_state, YEAR(order_date), MONTH(order_date)
    ORDER BY total_revenue DESC
""")
q23.show(10)
q23.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/revenue_by_region_month")

# ─── Q24 : Valeur moyenne par client ──────────────
print("\n=== Q24 : VALEUR MOYENNE PAR CLIENT ===")
q24 = spark.sql("""
    SELECT 
        customer_fname,
        customer_lname,
        COUNT(DISTINCT order_id) as nb_orders,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue,
        ROUND(AVG(order_item_subtotal), 2) as avg_order_value
    FROM sales
    GROUP BY customer_fname, customer_lname
    ORDER BY avg_order_value DESC
    LIMIT 10
""")
q24.show()
q24.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/avg_order_per_customer")

# ─── Q25 : Contribution % par categorie ───────────
print("\n=== Q25 : CONTRIBUTION % PAR CATEGORIE ===")
q25 = spark.sql("""
    SELECT 
        product_name,
        ROUND(SUM(order_item_subtotal), 2) as revenue,
        ROUND(SUM(order_item_subtotal) * 100.0 / 
            SUM(SUM(order_item_subtotal)) OVER (), 2) as percentage
    FROM sales
    GROUP BY product_name
    ORDER BY percentage DESC
    LIMIT 10
""")
q25.show()
q25.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/category_contribution")

# ─── Q26 : Tendances saisonnieres ─────────────────
print("\n=== Q26 : TENDANCES SAISONNIERES ===")
q26 = spark.sql("""
    SELECT 
        CASE 
            WHEN MONTH(order_date) IN (12, 1, 2)  THEN 'Hiver'
            WHEN MONTH(order_date) IN (3, 4, 5)   THEN 'Printemps'
            WHEN MONTH(order_date) IN (6, 7, 8)   THEN 'Ete'
            WHEN MONTH(order_date) IN (9, 10, 11)  THEN 'Automne'
        END as saison,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue,
        COUNT(DISTINCT order_id) as nb_orders
    FROM sales
    GROUP BY saison
    ORDER BY total_revenue DESC
""")
q26.show()
q26.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/seasonal_trends")

# ─── Q27 : ROLLUP (year, month, product) ──────────
print("\n=== Q27 : ROLLUP ===")
q27 = spark.sql("""
    SELECT 
        YEAR(order_date) as year,
        MONTH(order_date) as month,
        product_name,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue
    FROM sales
    GROUP BY ROLLUP(YEAR(order_date), MONTH(order_date), product_name)
    ORDER BY year, month, product_name
""")
q27.show(10)
q27.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/rollup_analysis")

# ─── Q28 : CUBE (region, product) ─────────────────
print("\n=== Q28 : CUBE ===")
q28 = spark.sql("""
    SELECT 
        customer_state as region,
        product_name,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue
    FROM sales
    GROUP BY CUBE(customer_state, product_name)
    ORDER BY total_revenue DESC
""")
q28.show(10)
q28.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/cube_analysis")

# ─── Q29 : Croissance annuelle (YoY) ──────────────
print("\n=== Q29 : CROISSANCE ANNUELLE YoY ===")
q29 = spark.sql("""
    WITH revenue_year AS (
        SELECT 
            YEAR(order_date) as year,
            ROUND(SUM(order_item_subtotal), 2) as total_revenue
        FROM sales
        GROUP BY YEAR(order_date)
    )
    SELECT 
        year,
        total_revenue,
        LAG(total_revenue) OVER (ORDER BY year) as prev_year_revenue,
        ROUND((total_revenue - LAG(total_revenue) OVER (ORDER BY year)) * 100.0 / 
            LAG(total_revenue) OVER (ORDER BY year), 2) as yoy_growth_pct
    FROM revenue_year
    ORDER BY year
""")
q29.show()
q29.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/yoy_growth")

# ─── Q30 : Running Total (cumul) ──────────────────
print("\n=== Q30 : RUNNING TOTAL ===")
q30 = spark.sql("""
    SELECT 
        order_date,
        ROUND(SUM(order_item_subtotal), 2) as daily_revenue,
        ROUND(SUM(SUM(order_item_subtotal)) OVER (
            ORDER BY order_date 
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ), 2) as cumulative_revenue
    FROM sales
    GROUP BY order_date
    ORDER BY order_date
""")
q30.show(10)
q30.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/running_total")

# ─── Q31 : Rank produits par categorie ────────────
print("\n=== Q31 : RANK PRODUITS ===")
q31 = spark.sql("""
    SELECT 
        product_name,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue,
        SUM(order_item_quantity) as total_quantity,
        DENSE_RANK() OVER (
            ORDER BY SUM(order_item_subtotal) DESC
        ) as revenue_rank
    FROM sales
    GROUP BY product_name
    ORDER BY revenue_rank
    LIMIT 15
""")
q31.show()
q31.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/product_ranking")

# ─── Q32 : Clients avec tendance baissiere ────────
print("\n=== Q32 : CLIENTS TENDANCE BAISSIERE ===")
q32 = spark.sql("""
    WITH customer_yearly AS (
        SELECT 
            customer_fname,
            customer_lname,
            YEAR(order_date) as year,
            ROUND(SUM(order_item_subtotal), 2) as yearly_revenue
        FROM sales
        GROUP BY customer_fname, customer_lname, YEAR(order_date)
    )
    SELECT 
        customer_fname,
        customer_lname,
        year,
        yearly_revenue,
        LAG(yearly_revenue) OVER (
            PARTITION BY customer_fname, customer_lname 
            ORDER BY year
        ) as prev_year_revenue
    FROM customer_yearly
    HAVING yearly_revenue < prev_year_revenue
    ORDER BY customer_fname
    LIMIT 10
""")
q32.show()
q32.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/decreasing_customers")

# ─── Q33 : Produits haute revenue faible volume ───
print("\n=== Q33 : HAUTE REVENUE FAIBLE VOLUME ===")
q33 = spark.sql("""
    SELECT 
        product_name,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue,
        SUM(order_item_quantity) as total_quantity,
        ROUND(SUM(order_item_subtotal) / SUM(order_item_quantity), 2) as revenue_per_unit
    FROM sales
    GROUP BY product_name
    HAVING SUM(order_item_quantity) < 500
    ORDER BY total_revenue DESC
    LIMIT 10
""")
q33.show()
q33.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/high_revenue_low_volume")

# ─── Q34 : Regions sous-performantes ──────────────
print("\n=== Q34 : REGIONS SOUS-PERFORMANTES ===")
q34 = spark.sql("""
    SELECT 
        customer_state as region,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue,
        COUNT(DISTINCT order_id) as nb_orders,
        ROUND(AVG(order_item_subtotal), 2) as avg_order_value
    FROM sales
    GROUP BY customer_state
    ORDER BY total_revenue ASC
    LIMIT 10
""")
q34.show()
q34.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/underperforming_regions")

# ─── Q35 : Customer Lifetime Value (CLV) ──────────
print("\n=== Q35 : CUSTOMER LIFETIME VALUE ===")
q35 = spark.sql("""
    SELECT 
        customer_fname,
        customer_lname,
        COUNT(DISTINCT order_id) as purchase_frequency,
        ROUND(AVG(order_item_subtotal), 2) as avg_purchase_value,
        ROUND(
            AVG(order_item_subtotal) * 
            COUNT(DISTINCT order_id) * 2, 2
        ) as clv
    FROM sales
    GROUP BY customer_fname, customer_lname
    ORDER BY clv DESC
    LIMIT 10
""")
q35.show()
q35.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/customer_lifetime_value")

# ─── Q36 : Categories les plus profitables ────────
print("\n=== Q36 : CATEGORIES LES PLUS PROFITABLES ===")
q36 = spark.sql("""
    SELECT 
        product_name,
        ROUND(SUM(order_item_subtotal), 2) as total_revenue,
        SUM(order_item_quantity) as total_quantity,
        ROUND(SUM(order_item_subtotal) * 0.4, 2) as estimated_profit
    FROM sales
    GROUP BY product_name
    ORDER BY estimated_profit DESC
    LIMIT 10
""")
q36.show()
q36.write.mode("overwrite").parquet("hdfs://namenode:9000/data/gold/profitable_categories")

print("\n✅ Toutes les analyses terminées et sauvegardées dans Gold !")
spark.stop()