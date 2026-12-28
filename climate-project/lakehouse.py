"""
lakehouse.py - Reglages Spark communs : Iceberg (Silver, Gold, tests) et OpenLineage (tous).

Iceberg est un format de TABLE au-dessus des fichiers Parquet : il garde la liste
des fichiers et l'historique des versions. Il permet MERGE (corriger ligne par ligne),
la relecture d'une version passee et le compactage des petits fichiers.

Le catalogue "lake" est un simple dossier local (type "hadoop") : pas de serveur.
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "ingestion_batch"))
from extract_api import CONFIG, PROJET  # noqa: E402

ICE = CONFIG["iceberg"]
CATALOGUE = ICE["catalogue"]
ENTREPOT = PROJET / ICE["entrepot"]
TABLE_SILVER = f"{CATALOGUE}.silver.observations_jour"


def table_gold(nom):
    """D45 : nom complet d'une table Gold Iceberg (ex. lake.gold.episodes)."""
    return f"{CATALOGUE}.gold.{nom}"


def ecrire_gold(df, nom, par_annee=False):
    """D45 : publie une table Gold en UNE seule operation (tout ou rien). Pendant l'ecriture,
    les lecteurs (ex. l'IA) voient l'ancienne version complete ; ensuite la nouvelle, jamais
    une moitie. createOrReplace garde l'ancienne version dans l'historique."""
    df.sparkSession.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOGUE}.gold")
    w = df.writeTo(table_gold(nom)).using("iceberg").tableProperty("format-version", "2")
    if par_annee:
        from pyspark.sql import functions as F
        w = w.partitionedBy(F.col("annee"))
    w.createOrReplace()


def nettoyer_gold(spark, noms, garder=2):
    """D45 : chaque publication ajoute une version ; on ne garde que les `garder` dernieres."""
    from datetime import datetime, timezone
    maintenant = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    for nom in noms:
        spark.sql(f"CALL {CATALOGUE}.system.expire_snapshots(table => 'gold.{nom}', "
                  f"older_than => TIMESTAMP '{maintenant}', retain_last => {garder})")

OL = CONFIG.get("openlineage", {})
LINEAGE_ACTIF = bool(OL.get("actif")) and os.environ.get("OPENLINEAGE", "1") != "0"
FICHIER_LINEAGE = PROJET / OL.get("fichier", "data/_meta/lineage/evenements.jsonl")


def avec_lineage(builder, autres_paquets=()):
    """Ajoute OpenLineage (D41) : le module s'accroche a Spark et ecrit, pour chaque etape,
    un evenement JSON (travail, entrees, sorties) dans FICHIER_LINEAGE. Met aussi en place
    la liste des bibliotheques (spark.jars.packages) : Iceberg + OpenLineage si actif."""
    paquets = list(autres_paquets)
    if LINEAGE_ACTIF:
        paquets.append(OL["paquet"])
        FICHIER_LINEAGE.parent.mkdir(parents=True, exist_ok=True)
        builder = (builder
            .config("spark.extraListeners", "io.openlineage.spark.agent.OpenLineageSparkListener")
            .config("spark.openlineage.transport.type", "file")
            .config("spark.openlineage.transport.location", str(FICHIER_LINEAGE))
            .config("spark.openlineage.transport.append", "true")
            .config("spark.openlineage.namespace", OL.get("espace", "extremes_climatiques"))
            # Java 17 ferme java.security aux bibliotheques : sans cette ouverture, OpenLineage
            # n'arrive pas a charger ses extensions (avertissement InaccessibleObjectException
            # dans les logs, sans effet sur les donnees). Spark ajoute ses propres ouvertures.
            .config("spark.driver.extraJavaOptions", "--add-opens=java.base/java.security=ALL-UNNAMED"))
    if paquets:
        builder = builder.config("spark.jars.packages", ",".join(paquets))
    return builder


def silver_par_chemin(spark, data):
    """Lit la table Silver Iceberg directement par son dossier (utile aux tests)."""
    return spark.read.format("iceberg").load(str(Path(data) / "iceberg" / "silver" / "observations_jour"))


def avec_iceberg(builder, entrepot=None):
    """Ajoute Iceberg a un SparkSession.builder (entrepot modifiable pour les tests)."""
    # Le catalogue "hadoop" exige que le dossier de l'entrepot existe deja
    Path(entrepot or ENTREPOT).mkdir(parents=True, exist_ok=True)
    return (avec_lineage(builder, [ICE["paquet"]])
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOGUE}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOGUE}.type", "hadoop")
        .config(f"spark.sql.catalog.{CATALOGUE}.warehouse", str(entrepot or ENTREPOT)))
