"""
mesurer_iceberg.py - Etape I4 : mesures du Silver Iceberg sur les vraies donnees.

Mesures faites AVANT D39 (table alors creee par mois) ; depuis D39, --tout cree la table
par annee : l'etape 4 n'a alors plus d'effet. Resultats : docs, journal (D38, D39).

A lancer dans le dossier qui contient les donnees completes (ex. ~/donnees_2888/climate-project).
Mesure, avec le protocole habituel (Gold sur 4 coeurs, 1 chauffe + 3 repetitions, mediane) :
  1. Silver Iceberg range par MOIS (etat apres --tout)
  2. MERGE incremental (on fait croire qu'un batch est nouveau) -> fichiers de suppression
  3. Gold lu AVEC ces fichiers de suppression (merge-on-read)
  4. Compactage (rewrite_data_files, tri par station/date)
  5. Evolution de partition : rangement par ANNEE, puis AUCUN rangement (sans tout recalculer)
A chaque etape : nombre de fichiers, taille, nombre de lignes, et resultat du Gold
(canicules / vagues de froid / KO) qui doit rester identique.
Ecrit le tableau dans data/_meta/mesures_iceberg.csv.

Usage : python3 mesures/mesurer_iceberg.py
"""
import csv
import os
import re
import statistics
import subprocess
import sys
import time
from pathlib import Path

ICI = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ICI))
from lakehouse import CATALOGUE, TABLE_SILVER, avec_iceberg  # noqa: E402
from extract_api import PROJET  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

T = TABLE_SILVER
NOM_COURT = T.split(".", 1)[1]                 # silver.observations_jour
COEURS = os.environ.get("COEURS", "4")
REPET = int(os.environ.get("REPET", "3"))
SORTIE = PROJET / "data" / "_meta" / "mesures_iceberg.csv"
resultats = []


def session():
    s = (avec_iceberg(SparkSession.builder.appName("mesurer_iceberg").master(f"local[{COEURS}]"))
         .config("spark.driver.memory", "4g").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    return s


def etat(spark):
    f = spark.sql(f"SELECT content, count(*) n, sum(file_size_in_bytes) o FROM {T}.files "
                  f"GROUP BY content").collect()
    donnees = next((r for r in f if r["content"] == 0), None)
    suppr = sum(r["n"] for r in f if r["content"] != 0)
    return {"fichiers": donnees["n"] if donnees else 0,
            "taille_mo": round((donnees["o"] if donnees else 0) / 1e6, 1),
            "fichiers_suppression": suppr,
            "lignes": spark.table(T).count()}


def sql(*requetes):
    """Ouvre Spark, execute, mesure, renvoie l'etat de la table, ferme Spark."""
    spark = session()
    t0 = time.time()
    for r in requetes:
        spark.sql(r).collect()
    duree = round(time.time() - t0, 1)
    e = etat(spark)
    spark.stop()
    return duree, e


def gold():
    """1 chauffe + REPET repetitions ; renvoie mediane et resultat du dernier passage."""
    env = dict(os.environ, SPARK_MASTER=f"local[{COEURS}]")
    durees, sortie = [], ""
    for i in range(REPET + 1):
        t0 = time.time()
        r = subprocess.run([sys.executable, "-u", str(ICI / "gold" / "build_gold.py")],
                           capture_output=True, text=True, env=env)
        if i > 0:
            durees.append(time.time() - t0)
        sortie = r.stdout
    can = re.search(r"canicule\s+(\d+)", sortie)
    vf = re.search(r"vague_froid\s+(\d+)", sortie)
    ko = re.search(r"\((\d+) KO\)", sortie)
    res = f"{can.group(1) if can else '?'}/{vf.group(1) if vf else '?'}/{ko.group(1) if ko else '0'}"
    return round(statistics.median(durees), 1), res


def noter(etape, duree_op, e, gold_s="", gold_res=""):
    l = {"etape": etape, "duree_operation_s": duree_op, **e, "gold_mediane_s": gold_s,
         "gold_canicules/froid/KO": gold_res}
    resultats.append(l)
    print(f"{etape:<34} op={str(duree_op):>6}s  fichiers={e['fichiers']:>4}  "
          f"{e['taille_mo']:>6} Mo  suppr={e['fichiers_suppression']:>3}  lignes={e['lignes']}  "
          f"Gold={gold_s}s  {gold_res}", flush=True)


def faire_croire_nouveau(motif="VENTOUX"):
    f = PROJET / "data" / "_meta" / "rapport_qualite_silver.csv"
    lignes = list(csv.DictReader(open(f, encoding="utf-8")))
    garde = [l for l in lignes if motif not in l["batch_id"]]
    with open(f, "w", newline="", encoding="utf-8") as out:
        w = csv.DictWriter(out, fieldnames=lignes[0].keys())
        w.writeheader()
        w.writerows(garde)


def main():
    t_debut = time.time()
    print(f"Mesures Iceberg : Gold sur {COEURS} coeurs, 1 chauffe + {REPET} repetitions\n", flush=True)

    # 1. Etat de depart : table rangee par mois (issue de --tout)
    _, e = sql()
    noter("1 mois (apres --tout)", "", e, *gold())

    # 2. MERGE incremental
    faire_croire_nouveau()
    t0 = time.time()
    subprocess.run([sys.executable, "-u", str(ICI / "silver" / "build_silver.py")],
                   capture_output=True, text=True)
    duree_merge = round(time.time() - t0, 1)
    _, e = sql()
    noter("2 apres MERGE (merge-on-read)", duree_merge, e, *gold())

    # 3. Compactage : fusionne fichiers + suppressions, trie par station/date
    d, e = sql(f"CALL {CATALOGUE}.system.rewrite_data_files(table => '{NOM_COURT}', "
               f"strategy => 'sort', options => map('rewrite-all', 'true'))")
    noter("3 compactage (mois)", d, e, *gold())

    # 4. Evolution de partition : par annee (sans recalculer le Silver)
    d, e = sql(f"ALTER TABLE {T} REPLACE PARTITION FIELD date_month WITH years(date)",
               f"CALL {CATALOGUE}.system.rewrite_data_files(table => '{NOM_COURT}', "
               f"strategy => 'sort', options => map('rewrite-all', 'true'))")
    noter("4 evolution -> annee", d, e, *gold())

    # 5. Aucun rangement
    d, e = sql(f"ALTER TABLE {T} DROP PARTITION FIELD date_year",
               f"CALL {CATALOGUE}.system.rewrite_data_files(table => '{NOM_COURT}', "
               f"strategy => 'sort', options => map('rewrite-all', 'true'))")
    noter("5 evolution -> aucun", d, e, *gold())

    SORTIE.parent.mkdir(parents=True, exist_ok=True)
    with open(SORTIE, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=resultats[0].keys())
        w.writeheader()
        w.writerows(resultats)
    print(f"\nTableau ecrit : {SORTIE}")
    print(f"Duree totale : {round((time.time() - t_debut) / 60)} min")


if __name__ == "__main__":
    main()
