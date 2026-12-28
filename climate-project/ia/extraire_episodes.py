import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingestion_batch"))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from extract_api import PROJET  # noqa: E402
from lakehouse import avec_iceberg, table_gold  # noqa: E402

SORTIE = PROJET / "data" / "ia" / "episodes_a.parquet"
COLONNES = ["episode_id", "station_id", "nom_station", "departement", "latitude", "longitude",
            "type", "date_debut", "date_fin", "duree_jours", "intensite", "contient_suspect",
            "methode", "annee"]


def main():
    spark = (avec_iceberg(SparkSession.builder).appName("extraire_episodes_ia")
             .master(os.environ.get("SPARK_MASTER", "local[*]"))
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    ep = spark.table(table_gold("episodes")).select(*COLONNES)
    ep.coalesce(1).write.mode("overwrite").parquet(str(SORTIE))
    print(f"{spark.read.parquet(str(SORTIE)).count()} episodes ecrits dans {SORTIE}")
    ep.groupBy("type").count().orderBy("type").show()
    spark.stop()


if __name__ == "__main__":
    main()
