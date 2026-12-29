"""
comparer_methodes.py - Etape B3 (D42) : comparaison des methodes A et B. Lecture seule.

Sur les memes stations (celles qui ont un seuil B pour le type considere) :
  1. episodes par station, selon l'altitude (A : seuils fixes ; B : seuils par station) ;
  2. canicules en Bretagne (22, 29, 35, 56), ou 35 degC n'est presque jamais atteint ;
  3. episodes connus : part des stations actives qui ont un episode pendant l'evenement.
     Station active = au moins 50 % de valeurs utilisables de la mesure pendant l'evenement.

A lancer dans le dossier des donnees completes, apres build_gold.py.
Usage : python3 mesures/comparer_methodes.py
"""
import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "gold"))
from build_gold import (EP, TABLE_SILVER, VALIDES, creer_spark, detecter,  # noqa: E402
                        episodes_methode_b, table_gold)

EVENEMENTS = [
    ("canicule", "Canicule d'aout 2003", "2003-08-01", "2003-08-15"),
    ("canicule", "Canicule de fin juin 2019", "2019-06-24", "2019-07-07"),
    ("canicule", "Canicule de mi-juillet 2022", "2022-07-12", "2022-07-25"),
    ("vague_froid", "Froid de fin 1996 - debut 1997", "1996-12-25", "1997-01-10"),
    ("vague_froid", "Froid de debut janvier 2009", "2009-01-03", "2009-01-12"),
    ("vague_froid", "Froid de fevrier 2012", "2012-01-31", "2012-02-13"),
]
MESURE = {"canicule": "tx", "vague_froid": "tn"}


def main():
    spark = creer_spark()
    # D47 : le Gold publie la methode hybride ; A et B purs sont recalculees en memoire
    s = spark.table(table_gold("seuils_stations"))
    complet = spark.table(TABLE_SILVER)
    tol = EP["jours_manquants_toleres"]
    a = detecter(complet, "canicule", EP["canicule"], tol).unionByName(
        detecter(complet, "vague_froid", EP["vague_froid"], tol)).cache()
    b = episodes_methode_b(complet, s, tol).cache()
    silver = spark.table(TABLE_SILVER).select("station_id", "date", "tx", "qc_tx", "tn", "qc_tn")
    alt = F.col("altitude").cast("double")
    classe = F.when(alt < 500, "1. moins de 500 m").when(alt < 1000, "2. 500 a 1000 m").otherwise("3. 1000 m et plus")

    print("=== 1. Episodes par station, memes stations (celles qui ont un seuil B) ===")
    for t in ("canicule", "vague_froid"):
        u = s.where(F.col(f"statut_{t}") == "OK").select("station_id", "departement", classe.alias("classe"))
        na = a.where(F.col("type") == t).join(u, "station_id").groupBy("classe").count().withColumnRenamed("count", "a")
        nb = b.where(F.col("type") == t).join(u, "station_id").groupBy("classe").count().withColumnRenamed("count", "b")
        ns = u.groupBy("classe").count().withColumnRenamed("count", "stations")
        print(f"  {t} :")
        tot = [0, 0, 0]
        for r in ns.join(na, "classe", "left").join(nb, "classe", "left").fillna(0).orderBy("classe").collect():
            tot = [tot[0] + r["stations"], tot[1] + r["a"], tot[2] + r["b"]]
            print(f"    {r['classe']:<18} {r['stations']:>5} stations | A {r['a']:>6} ({r['a'] / r['stations']:5.1f}/station)"
                  f" | B {r['b']:>6} ({r['b'] / r['stations']:5.1f}/station)")
        print(f"    {'total':<18} {tot[0]:>5} stations | A {tot[1]:>6} ({tot[1] / tot[0]:5.1f}/station)"
              f" | B {tot[2]:>6} ({tot[2] / tot[0]:5.1f}/station)")

    print("\n=== 2. Canicules en Bretagne (memes stations) ===")
    bzh = s.where((F.col("statut_canicule") == "OK") & F.col("departement").isin("22", "29", "35", "56"))
    nbzh = bzh.count()
    ca = a.where(F.col("type") == "canicule").join(bzh.select("station_id"), "station_id").count()
    cb = b.where(F.col("type") == "canicule").join(bzh.select("station_id"), "station_id").count()
    q = bzh.agg(F.min("seuil_canicule"), F.max("seuil_canicule")).first()
    print(f"  {nbzh} stations, seuil B de {q[0]} a {q[1]} degC | A : {ca} canicule(s) | B : {cb} canicule(s)")

    print("\n=== 3. Episodes connus : part des stations actives qui ont un episode ===")
    for t, nom, d1, d2 in EVENEMENTS:
        m = MESURE[t]
        u = s.where(F.col(f"statut_{t}") == "OK").select("station_id")
        jours = F.datediff(F.lit(d2), F.lit(d1)) + 1
        actives = (silver.where((F.col("date") >= d1) & (F.col("date") <= d2) & F.col(f"qc_{m}").isin(VALIDES))
                         .groupBy("station_id").agg(F.count("*").alias("n"))
                         .where(F.col("n") >= jours * 0.5).join(u, "station_id").select("station_id").cache())
        n = actives.count()
        res = []
        for ep in (a, b):
            touche = (ep.where((F.col("type") == t) & (F.col("date_debut") <= d2) & (F.col("date_fin") >= d1))
                        .select("station_id").distinct().join(actives, "station_id").count())
            res.append(touche)
        print(f"  {nom:<32} {d1} -> {d2} | {n:>4} stations actives | A {res[0]:>4} ({res[0] / max(n, 1):4.0%})"
              f" | B {res[1]:>4} ({res[1] / max(n, 1):4.0%})")
    spark.stop()


if __name__ == "__main__":
    main()
