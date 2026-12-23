"""
lakehouse.py - Reglages Iceberg communs au Silver, au Gold et aux tests.

Iceberg est un format de TABLE au-dessus des fichiers Parquet : il garde la liste
des fichiers et l'historique des versions. Il permet MERGE (corriger ligne par ligne),
la relecture d'une version passee et le compactage des petits fichiers.

Le catalogue "lake" est un simple dossier local (type "hadoop") : pas de serveur.
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "ingestion_batch"))
from extract_api import CONFIG, PROJET  # noqa: E402

ICE = CONFIG["iceberg"]
CATALOGUE = ICE["catalogue"]
ENTREPOT = PROJET / ICE["entrepot"]
TABLE_SILVER = f"{CATALOGUE}.silver.observations_jour"


def silver_par_chemin(spark, data):
    """Lit la table Silver Iceberg directement par son dossier (utile aux tests)."""
    return spark.read.format("iceberg").load(str(Path(data) / "iceberg" / "silver" / "observations_jour"))


def avec_iceberg(builder, entrepot=None):
    """Ajoute Iceberg a un SparkSession.builder (entrepot modifiable pour les tests)."""
    # Le catalogue "hadoop" exige que le dossier de l'entrepot existe deja
    Path(entrepot or ENTREPOT).mkdir(parents=True, exist_ok=True)
    return (builder
        .config("spark.jars.packages", ICE["paquet"])
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOGUE}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOGUE}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOGUE}.warehouse", str(entrepot or ENTREPOT)))
