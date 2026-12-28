"""
MIGRATION SEULEMENT (D38, 23/12/2026) : n'a de sens que tant que l'ancien Silver Parquet
(data/silver/observations_jour) existe encore. Garde comme preuve de la migration.

Etape I2 : compare la table Iceberg du Silver avec l'ancien Silver Parquet.
Les deux doivent contenir exactement les memes lignes (hors _traite_le, annee, mois).
Lecture seule : rien n'est modifie.
"""
import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))       # dossier climate-project/
from lakehouse import TABLE_SILVER, avec_iceberg  # noqa: E402
from extract_api import CONFIG, PROJET  # noqa: E402

ANCIEN = PROJET / CONFIG["chemins"]["silver"] / "observations_jour"

spark = (avec_iceberg(SparkSession.builder.appName("verifier_silver_iceberg").master("local[4]"))
         .config("spark.driver.memory", "4g").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
t0 = time.time()
ice = spark.table(TABLE_SILVER)
old = spark.read.parquet(str(ANCIEN))
cols = [c for c in ice.columns if c != "_traite_le"]
print("Colonnes Iceberg :", len(ice.columns), "| absentes de l'ancien :",
      [c for c in cols if c not in old.columns])
n_ice, n_old = ice.count(), old.count()
manquent = old.select(cols).exceptAll(ice.select(cols)).count()
en_trop = ice.select(cols).exceptAll(old.select(cols)).count()
print(f"Lignes : Iceberg {n_ice} | Parquet {n_old}")
print(f"Differences : {manquent} absente(s) d'Iceberg, {en_trop} en trop dans Iceberg")
fichiers = spark.sql(f"SELECT count(*) n, round(sum(file_size_in_bytes)/1e6,1) mo "
                     f"FROM {TABLE_SILVER}.files").first()
print(f"Fichiers de donnees Iceberg : {fichiers['n']} ({fichiers['mo']} Mo)")
print("Versions (snapshots) :",
      [r["operation"] for r in spark.sql(f"SELECT operation FROM {TABLE_SILVER}.snapshots ORDER BY committed_at").collect()])
print("I2", "IDENTIQUE" if (n_ice == n_old and manquent == 0 and en_trop == 0) else "DIFFERENT",
      f"({time.time()-t0:.0f} s)")
spark.stop()
