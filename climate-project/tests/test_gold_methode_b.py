"""
test_gold_methode_b.py - Verifie la methode B (D42) sur des donnees fabriquees, en memoire.

Deux stations sur 1991-2022 :
  - A : historique complet. Chaque ete, tx suit un cycle de 20 jours de 20 a 39 degC ; chaque
        hiver, tn suit un cycle de 10 jours de 0 a -9 degC. Du 10 au 14/07/2022, tx = 45 degC.
  - B : seulement 2016-2022 (5 etes de reference sur 30) -> couverture insuffisante.
Verifie : seuils (95e / 5e percentile), couverture, statut, episodes detectes avec le seuil de
la station, et difference avec un seuil fixe de 35 degC (methode A) sur les memes donnees.

Usage (depuis la racine du depot) :
  python3 climate-project/tests/test_gold_methode_b.py
"""
import sys
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "gold"))
from build_gold import detecter  # noqa: E402
from methode_b import MB, calculer_seuils, episodes_methode_b  # noqa: E402

SCHEMA = ("station_id string, nom_station string, departement string, latitude double, "
          "longitude double, altitude double, date date, tx double, qc_tx string, "
          "tn double, qc_tn string")


def donnees():
    lignes, d = [], date(1991, 1, 1)
    while d < date(2023, 1, 1):
        j = d.timetuple().tm_yday
        tx, tn = 20.0 + j % 20, -float(j % 10)
        if d.year == 2022 and d.month == 7 and 10 <= d.day <= 14:
            tx = 45.0
        lignes.append(("A", "Station A", "01", 45.0, 5.0, 200.0, d, tx, "OK", tn, "OK"))
        if d.year >= 2016:
            lignes.append(("B", "Station B", "02", 48.0, 2.0, 50.0, d, tx, "OK", tn, "OK"))
        d += timedelta(days=1)
    return lignes


def verifier(nom, condition):
    try:
        ok = bool(condition())
    except Exception:
        ok = False
    print(f"{'REUSSI' if ok else 'ECHEC '}  {nom}")
    return ok


def main():
    spark = SparkSession.builder.master("local[2]").appName("test_methode_b").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    silver = spark.createDataFrame(donnees(), SCHEMA).cache()
    seuils = calculer_seuils(silver).cache()
    s = {r["station_id"]: r for r in seuils.collect()}
    eb = episodes_methode_b(silver, seuils, 1).collect()
    ea = detecter(silver.where(F.col("station_id") == "A"), "canicule",
                  {"mesure": "tx", "sens": "haut", "seuil": 35, "jours_min": 3}, 1).count()
    spark.stop()

    tests = [
        ("1 Station A : seuil de canicule = 95e percentile des tx d'ete = 39,0 degC",
         lambda: s["A"]["seuil_canicule"] == 39.0),
        ("2 Station A : seuil de froid = 5e percentile des tn d'hiver = -9,0 degC",
         lambda: s["A"]["seuil_vague_froid"] == -9.0),
        ("3 Station A : couverture 100 %, statut OK",
         lambda: (s["A"]["couverture_canicule"], s["A"]["statut_canicule"]) == (1.0, "OK")),
        (f"4 Station B : couverture 0,167 < {MB['couverture_min']}, statut INSUFFISANT, aucun seuil",
         lambda: (s["B"]["couverture_canicule"], s["B"]["statut_canicule"], s["B"]["seuil_canicule"])
                 == (0.167, "INSUFFISANT", None)),
        ("5 Methode B : 1 seule canicule a la station A, du 10 au 14/07/2022, seuil 39,0",
         lambda: [(e["station_id"], str(e["date_debut"]), e["duree_jours"], e["seuil"]) for e in eb
                  if e["type"] == "canicule"] == [("A", "2022-07-10", 5, 39.0)]),
        ("6 Methode B : aucun episode pour la station B (sans seuil)",
         lambda: all(e["station_id"] != "B" for e in eb)),
        ("7 Methode B : episodes marques B_percentiles_station",
         lambda: eb and all(e["methode"] == "B_percentiles_station" for e in eb)),
        ("8 Meme donnees, seuil fixe 35 degC (methode A) : beaucoup plus de canicules",
         lambda: ea > 20),
    ]
    resultats = [verifier(n, c) for n, c in tests]
    print(f"\n{sum(resultats)}/{len(resultats)} tests reussis")
    sys.exit(0 if all(resultats) else 1)


if __name__ == "__main__":
    main()
