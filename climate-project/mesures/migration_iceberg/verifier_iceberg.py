"""Etape I1 (migration vers Iceberg, 23/12/2026) : verifie que Spark demarre avec Iceberg et
voit le catalogue (rien n'est ecrit). Garde comme trace de la migration (D38).
Usage : python3 climate-project/mesures/migration_iceberg/verifier_iceberg.py"""
import sys
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))       # dossier climate-project/
from lakehouse import CATALOGUE, ENTREPOT, avec_iceberg  # noqa: E402

spark = avec_iceberg(SparkSession.builder.appName("verifier_iceberg").master("local[2]")).getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
print("Spark", spark.version)
print("Catalogue", CATALOGUE, "->", ENTREPOT)
print("Espaces de noms :", [r[0] for r in spark.sql(f"SHOW NAMESPACES IN {CATALOGUE}").collect()])
print("I1 OK")
spark.stop()
