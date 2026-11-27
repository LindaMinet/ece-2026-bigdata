"""Lab 5 - Introduction to Spark's RDD API (module 06.spark-introduction)."""
import re
from operator import add
from pathlib import Path

from pyspark.sql import SparkSession

# Dossier du projet (ece-2026-bigdata) : les fichiers bronze y sont en local
ROOT = Path(__file__).resolve().parent.parent

# --- SparkContext ---
spark = SparkSession.builder.appName("lab-rdd").master("local[*]").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("ERROR")

# --- Creation des RDD et partitions ---
users_lines = sc.textFile(f"file://{ROOT}/users.csv")
orders_lines = sc.textFile(f"file://{ROOT}/orders.csv")
print("partitions users :", users_lines.getNumPartitions())
print("partitions orders :", orders_lines.getNumPartitions())
print("orders apres repartition :", orders_lines.repartition(8).getNumPartitions())

# --- Lazy evaluation et lineage ---
header = orders_lines.first()
orders_data = orders_lines.filter(lambda line: line != header and line.strip() != "")
print(orders_data.toDebugString().decode())
print("nb commandes :", orders_data.count())

# --- Adresses sur plusieurs lignes ---
uuid_re = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE
)
users_records = users_lines.filter(lambda line: uuid_re.match(line) is not None)
print("lignes brutes users :", users_lines.count())
print("vrais users :", spark.read.csv(f"file://{ROOT}/users.csv", header=True, multiLine=True).count())
print("users apres filtre UUID :", users_records.count())

# --- Parsing manuel des commandes ---
cols = header.split(",")


def parse_order(line):
    values = line.split(",")
    o = dict(zip(cols, values))
    o["quantity"] = int(o["quantity"])
    o["product"] = o["product"].strip().lower()
    return o


orders_rdd = orders_data.map(parse_order).cache()
print(orders_rdd.take(3))

# --- Quantite totale par utilisateur : reduceByKey vs groupByKey ---
pairs = orders_rdd.map(lambda o: (o["user_uuid"], o["quantity"]))
user_quantity = pairs.reduceByKey(add)
user_quantity_gbk = pairs.groupByKey().mapValues(sum)
print("reduceByKey :", user_quantity.take(3))
print("groupByKey :", user_quantity_gbk.take(3))
print("nb users ayant commande :", user_quantity.count())


# --- Dedoublonnage manuel ---
def most_recent(a, b):
    return a if a["date"] >= b["date"] else b


orders_dedup = orders_rdd.map(lambda o: (o["uuid"], o)).reduceByKey(most_recent).values()
print("avant dedoublonnage :", orders_rdd.count())
print("apres dedoublonnage :", orders_dedup.count())

# --- Jointure orders x users ---
users_cols = users_lines.first().split(",")
users_kv = users_records.map(lambda line: line.split(",")).map(
    lambda f: (f[0], f[users_cols.index("username")])
)
orders_kv = orders_rdd.map(lambda o: (o["user_uuid"], o))
enriched = orders_kv.join(users_kv)
for e in enriched.take(3):
    print(e)
print("nb lignes jointes :", enriched.count())

# --- Cleanup ---
spark.stop()
