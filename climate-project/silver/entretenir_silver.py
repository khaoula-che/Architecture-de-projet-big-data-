"""
entretenir_silver.py - Entretien de la table Iceberg du Silver (bonus, D40).

Avec le temps, une table Iceberg accumule :
  - de petits fichiers (chaque MERGE ajoute des fichiers, en merge-on-read des fichiers
    de suppression) -> lecture plus lente ;
  - les anciennes versions (snapshots) et leurs fichiers -> place perdue sur le disque ;
  - des fichiers orphelins laisses par un traitement coupe brutalement.

Ce programme fait, dans l'ordre :
  1. compactage      : rewrite_data_files (fusionne fichiers + suppressions, tri station/date ;
                       retire aussi les fichiers de suppression devenus inutiles)
  2. suppressions    : rewrite_position_delete_files (range les fichiers de suppression restants)
  3. anciennes versions : expire_snapshots (garde les N dernieres versions, --garder, defaut 2)
  4. orphelins       : remove_orphan_files (fichiers non references de plus d'un jour)
Puis il verifie que le nombre de lignes n'a pas change (sinon code de sortie 1) et note
le bilan dans data/_meta/entretien_silver.csv.

A lancer quand aucun autre traitement n'ecrit dans le Silver.

Usage (depuis la racine du depot) :
  python3 climate-project/silver/entretenir_silver.py              # garde les 2 dernieres versions
  python3 climate-project/silver/entretenir_silver.py --garder 5
"""
import argparse
import csv
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from lakehouse import CATALOGUE, ENTREPOT, TABLE_SILVER, avec_iceberg  # noqa: E402
from extract_api import PROJET  # noqa: E402

NOM_COURT = TABLE_SILVER.split(".", 1)[1]          # silver.observations_jour
DOSSIER = ENTREPOT / "silver" / "observations_jour"
JOURNAL = PROJET / "data" / "_meta" / "entretien_silver.csv"


def taille_disque_mo():
    return round(sum(p.stat().st_size for p in DOSSIER.rglob("*") if p.is_file()) / 1e6, 1)


def etat(spark):
    f = {r["content"]: (r["n"], r["o"]) for r in spark.sql(
        f"SELECT content, count(*) n, sum(file_size_in_bytes) o FROM {TABLE_SILVER}.files "
        f"GROUP BY content").collect()}
    donnees = f.get(0, (0, 0))
    return {"lignes": spark.table(TABLE_SILVER).count(),
            "fichiers": donnees[0],
            "taille_mo": round((donnees[1] or 0) / 1e6, 1),
            "suppressions": sum(n for c, (n, _) in f.items() if c != 0),
            "versions": spark.sql(f"SELECT count(*) n FROM {TABLE_SILVER}.snapshots").first()["n"],
            "disque_mo": taille_disque_mo()}


def montrer(titre, e):
    print(f"{titre:<6} lignes={e['lignes']}  fichiers={e['fichiers']} ({e['taille_mo']} Mo)  "
          f"suppressions={e['suppressions']}  versions={e['versions']}  "
          f"disque={e['disque_mo']} Mo", flush=True)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--garder", type=int, default=2, help="nombre de versions gardees (defaut 2)")
    args = p.parse_args()

    spark = (avec_iceberg(SparkSession.builder, os.environ.get("ICEBERG_ENTREPOT"))
             .appName("entretenir_silver").master("local[*]")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    if not spark.catalog.tableExists(TABLE_SILVER):
        print(f"Table {TABLE_SILVER} absente : lancer d'abord build_silver.py")
        sys.exit(1)

    avant = etat(spark)
    montrer("Avant", avant)
    t0 = time.time()
    proc = f"{CATALOGUE}.system"
    maintenant = datetime.now(timezone.utc)

    r = spark.sql(f"CALL {proc}.rewrite_data_files(table => '{NOM_COURT}', strategy => 'sort', "
                  f"options => map('rewrite-all', 'true', 'remove-dangling-deletes', 'true'))").first()
    print(f"1. compactage           : {r[0]} fichier(s) lus -> {r[1]} ecrit(s)", flush=True)

    r = spark.sql(f"CALL {proc}.rewrite_position_delete_files(table => '{NOM_COURT}')").first()
    print(f"2. fichiers suppression : {r[0]} reecrit(s)", flush=True)

    limite = (maintenant + timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")
    r = spark.sql(f"CALL {proc}.expire_snapshots(table => '{NOM_COURT}', "
                  f"older_than => TIMESTAMP '{limite}', retain_last => {args.garder})").first()
    print(f"3. anciennes versions   : {r['deleted_data_files_count']} fichier(s) de donnees et "
          f"{r['deleted_manifest_files_count']} manifeste(s) supprimes "
          f"(gardees : {args.garder} versions)", flush=True)

    hier = (maintenant - timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
    n = len(spark.sql(f"CALL {proc}.remove_orphan_files(table => '{NOM_COURT}', "
                      f"older_than => TIMESTAMP '{hier}')").collect())
    print(f"4. fichiers orphelins   : {n} supprime(s)", flush=True)

    duree = round(time.time() - t0, 1)
    spark.sql(f"REFRESH TABLE {TABLE_SILVER}")
    apres = etat(spark)
    montrer("Apres", apres)
    spark.stop()

    ok = apres["lignes"] == avant["lignes"]
    JOURNAL.parent.mkdir(parents=True, exist_ok=True)
    nouveau = not JOURNAL.exists()
    with open(JOURNAL, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if nouveau:
            w.writerow(["date", "duree_s", "lignes", "fichiers_avant", "fichiers_apres",
                        "versions_avant", "versions_apres", "disque_avant_mo", "disque_apres_mo",
                        "statut"])
        w.writerow([maintenant.strftime("%Y-%m-%d %H:%M:%S"), duree, apres["lignes"],
                    avant["fichiers"], apres["fichiers"], avant["versions"], apres["versions"],
                    avant["disque_mo"], apres["disque_mo"], "OK" if ok else "ECHEC"])
    print(f"\nBilan : {'OK' if ok else 'ECHEC (nombre de lignes change)'} en {duree} s ; "
          f"disque {avant['disque_mo']} -> {apres['disque_mo']} Mo")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
