"""
exporter_gold.py - Copie les episodes du Gold (Iceberg) dans un petit fichier pour le front.

Pourquoi : le front (Streamlit) et l'agent IA lisent un simple fichier Parquet avec pandas,
sans lancer Spark a chaque affichage. Le Gold reste la reference : on le relit, on ne le modifie pas.

Entree  : lake.gold.episodes (catalogue hybride D47 : seuil B, sinon seuil A)
Sortie  : data/front/episodes.parquet (environ 100 000 lignes, quelques Mo)

Usage (depuis la racine du depot, apres lancer_chaine.sh) :
  python3 climate-project/front/exporter_gold.py
"""
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingestion_batch"))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from extract_api import PROJET  # noqa: E402
from lakehouse import avec_iceberg, table_gold  # noqa: E402

SORTIE = PROJET / "data" / "front" / "episodes.parquet"
COLONNES = ["episode_id", "station_id", "nom_station", "departement", "latitude", "longitude",
            "type", "date_debut", "date_fin", "duree_jours", "intensite", "moyenne",
            "contient_suspect", "methode", "seuil", "annee"]


def main():
    spark = (avec_iceberg(SparkSession.builder).appName("exporter_gold_front")
             .master(os.environ.get("SPARK_MASTER", "local[*]"))
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    # Depuis D47, lake.gold.episodes est le catalogue hybride : il contient deja les
    # deux methodes (colonne methode), une seule par station et par type.
    episodes = spark.table(table_gold("episodes")).select(*COLONNES)
    # Ecrit par Spark (pas besoin de pandas, donc marche aussi dans l'image Docker) : un dossier
    # Parquet avec un seul fichier, que pandas relit directement (pd.read_parquet(dossier)).
    episodes.coalesce(1).write.mode("overwrite").parquet(str(SORTIE))
    n = spark.read.parquet(str(SORTIE)).count()
    print(f"{n} episodes ecrits dans {SORTIE}")
    episodes.groupBy("methode", "type").count().orderBy("methode", "type").show()
    spark.stop()


if __name__ == "__main__":
    main()
