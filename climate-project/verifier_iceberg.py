"""Etape I1 : verifie que Spark demarre avec Iceberg et voit le catalogue (rien n'est ecrit)."""
from pyspark.sql import SparkSession
from lakehouse import CATALOGUE, ENTREPOT, avec_iceberg

spark = avec_iceberg(SparkSession.builder.appName("verifier_iceberg").master("local[2]")).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("Spark", spark.version)
print("Catalogue", CATALOGUE, "->", ENTREPOT)
print("Espaces de noms :", [r[0] for r in spark.sql(f"SHOW NAMESPACES IN {CATALOGUE}").collect()])
print("I1 OK")
spark.stop()
