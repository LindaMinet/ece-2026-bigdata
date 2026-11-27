"""Lab 7 - Explore Iceberg tables with Spark (module 08.iceberg-introduction).

Lancement (Spark 4.1.1 du projet, compatible avec Iceberg 4.1) :
    source .venv/bin/activate
    env -u SPARK_HOME -u PYTHONPATH .venv/bin/pyspark --master local[*] \
      --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0,org.apache.hadoop:hadoop-aws:3.4.2
Puis dans PySpark :
    exec(open("lab_silver/steps.py").read())
    exec(open("lab_iceberg/iceberg_steps.py").read())
"""
from pyspark.sql import functions as F

# --- Verifier le catalogue et la table ---
spark.sql("SHOW NAMESPACES IN lab").show()
spark.sql("SELECT count(*) AS orders, sum(quantity) AS quantity FROM lab.silver.orders").show()

# --- Tables de metadonnees ---
spark.sql("SELECT * FROM lab.silver.orders.snapshots").show(truncate=False)
spark.sql("""
    SELECT file_path, file_format, record_count, file_size_in_bytes
    FROM lab.silver.orders.files
""").show(truncate=False)

# --- 2e snapshot : append de 3 commandes ---
current = spark.table("lab.silver.orders")
new_orders = current.limit(3).withColumn("order_id", F.expr("uuid()"))
new_orders.writeTo("lab.silver.orders").append()
spark.sql("""
    SELECT snapshot_id, operation, committed_at
    FROM lab.silver.orders.snapshots
    ORDER BY committed_at
""").show(truncate=False)

# --- Time travel ---
snapshots = spark.sql("""
    SELECT snapshot_id FROM lab.silver.orders.snapshots ORDER BY committed_at
""").collect()
first_snapshot = snapshots[0]["snapshot_id"]
spark.sql(f"SELECT count(*) FROM lab.silver.orders VERSION AS OF {first_snapshot}").show()
spark.sql("SELECT count(*) FROM lab.silver.orders").show()

# --- Evolution de schema ---
spark.sql("ALTER TABLE lab.silver.orders ADD COLUMN source STRING")
spark.sql("DESCRIBE lab.silver.orders").show()
spark.sql("""
    INSERT INTO lab.silver.orders
    SELECT order_id, user_id, ordered_at, quantity, product, 'spark'
    FROM lab.silver.orders
    LIMIT 1
""")
spark.sql("SELECT source, count(*) AS nb FROM lab.silver.orders GROUP BY source").show()

# --- Nettoyage : remettre la table dans son etat du lab 6 (reutilisee par Polaris) ---
stg_orders.writeTo("lab.silver.orders").createOrReplace()
spark.sql("SELECT count(*) FROM lab.silver.orders").show()
