import os
from pyspark.sql import SparkSession, Window, functions as F

# ---------- Etape 2 : session S3A + Iceberg ----------
spark.stop()
bucket = os.environ["KUBERNETES_NAMESPACE"]
spark = (
    SparkSession.builder.appName("lab-silver").master("local[2]")
    .config("spark.hadoop.fs.s3a.endpoint", os.environ["AWS_S3_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lab", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lab.type", "hadoop")
    .config("spark.sql.catalog.lab.warehouse", f"s3a://{bucket}/warehouse")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# ---------- Etape 3 : Bronze ----------
users_bronze = spark.read.option("header", True).option("multiLine", True).option("inferSchema", True).csv(f"s3a://{bucket}/bronze/users.csv")
orders_bronze = spark.read.option("header", True).option("inferSchema", True).csv(f"s3a://{bucket}/bronze/orders.csv")

# ---------- Etape 4 : Silver users ----------
stg_users = (
    users_bronze.select(
        F.col("uuid").alias("user_id"),
        F.trim(F.col("username")).alias("username"),
        F.trim(F.col("name")).alias("name"),
        F.upper(F.trim(F.col("sex"))).alias("sex"),
        F.lower(F.trim(F.col("mail"))).alias("email"),
        F.col("birthdate").cast("date").alias("birthdate"),
        F.regexp_extract("address", r"^([^\n]+)", 1).alias("street"),
        F.regexp_extract("address", r"\n([^,]+),", 1).alias("city"),
        F.regexp_extract("address", r"([A-Z]{2}) \d{5}$", 1).alias("state"),
        F.regexp_extract("address", r"(\d{5})$", 1).alias("zip_code"),
    )
    .withColumn("city", F.when(F.col("city") == "", None).otherwise(F.col("city")))
)
print("nb users :", stg_users.count())

# ---------- Etape 5 : Silver orders + dedoublonnage par fenetre ----------
orders_typed = orders_bronze.select(
    F.col("uuid").alias("order_id"),
    F.col("user_uuid").alias("user_id"),
    F.col("date").cast("timestamp").alias("ordered_at"),
    F.col("quantity").cast("int").alias("quantity"),
    F.lower(F.trim(F.col("product"))).alias("product"),
)
print("commandes originales :", orders_typed.count())

orders_with_dups = orders_typed.unionByName(orders_typed.limit(100))
print("avec doublons :", orders_with_dups.count())

w = Window.partitionBy("order_id").orderBy(F.col("ordered_at").desc())
stg_orders = (
    orders_with_dups
    .withColumn("rn", F.row_number().over(w))
    .filter(F.col("rn") == 1)
    .drop("rn")
)
print("apres dedoublonnage :", stg_orders.count())
stg_orders.show(3, truncate=False)
