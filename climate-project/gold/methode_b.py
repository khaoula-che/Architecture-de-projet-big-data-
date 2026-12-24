"""
methode_b.py - Methode B (D42) : seuils d'episodes propres a chaque station.

Pour chaque station, sur sa periode de reference (1991-2020, config.yaml section methode_b) :
  - seuil de canicule = 95e percentile des tx d'ete (juin, juillet, aout) ;
  - seuil de froid    = 5e percentile des tn d'hiver (decembre, janvier, fevrier).
Seules les valeurs utilisables comptent (qc OK ou SUSPECT, comme dans le Gold).
Une station n'a un seuil que si elle a au moins 80 % de journees valides dans la saison
de reference (couverture) ; sinon son statut est INSUFFISANT et elle n'a pas de seuil B.

Etape B1 : ce fichier calcule et ecrit gold/seuils_stations, puis affiche des controles.
Usage (depuis la racine du depot) :
  python3 climate-project/gold/methode_b.py
"""
import sys
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
from build_gold import CONFIG, GOLD, TABLE_SILVER, VALIDES, creer_spark  # noqa: E402

MB = CONFIG["methode_b"]
TYPES_B = ["canicule", "vague_froid"]


def jours_saison(mois):
    """Nombre de jours de la saison (mois donnes) dans la periode de reference."""
    d, fin, n = date.fromisoformat(MB["reference_debut"]), date.fromisoformat(MB["reference_fin"]), 0
    while d < fin:
        n += d.month in mois
        d += timedelta(days=1)
    return n


def calculer_seuils(silver):
    """Une ligne par station : seuil, journees valides, couverture et statut pour chaque type."""
    ref = silver.where((F.col("date") >= MB["reference_debut"]) & (F.col("date") < MB["reference_fin"]))
    stations = silver.groupBy("station_id").agg(
        F.first("nom_station").alias("nom_station"), F.first("departement").alias("departement"),
        F.first("altitude").alias("altitude"))
    res = stations
    for t in TYPES_B:
        r = MB[t]
        m, total = r["mesure"], jours_saison(r["mois"])
        valides = ref.where(F.month("date").isin(r["mois"]) & F.col(f"qc_{m}").isin(VALIDES)
                            & F.col(m).isNotNull())
        s = (valides.groupBy("station_id")
                    .agg(F.round(F.percentile(m, r["percentile"]), 1).alias(f"seuil_{t}"),
                         F.count("*").alias(f"jours_valides_{t}"))
                    .withColumn(f"couverture_{t}", F.round(F.col(f"jours_valides_{t}") / total, 3)))
        res = res.join(s, "station_id", "left")
        ok = F.coalesce(F.col(f"couverture_{t}"), F.lit(0.0)) >= MB["couverture_min"]
        res = (res.withColumn(f"statut_{t}", F.when(ok, "OK").otherwise("INSUFFISANT"))
                  .withColumn(f"seuil_{t}", F.when(ok, F.col(f"seuil_{t}"))))
    return res


def episodes_methode_b(silver, seuils, tolerance):
    """Episodes de la methode B : meme detection que la methode A (detecter), mais avec le seuil
    de chaque station. Les stations sans seuil (statut INSUFFISANT) n'ont pas d'episode B."""
    from build_gold import EP, detecter
    episodes = None
    for t in TYPES_B:
        r = MB[t]
        s = silver.join(seuils.where(F.col(f"statut_{t}") == "OK")
                              .select("station_id", F.col(f"seuil_{t}").alias("_seuil_b")),
                        "station_id")
        regle = {"mesure": r["mesure"], "sens": r["sens"], "jours_min": EP[t]["jours_min"],
                 "seuil": F.col("_seuil_b"), "methode": "B_percentiles_station"}
        e = detecter(s, t, regle, tolerance)
        episodes = e if episodes is None else episodes.unionByName(e)
    return episodes


def main():
    spark = creer_spark()
    silver = spark.table(TABLE_SILVER).select(
        "station_id", "nom_station", "departement", "altitude", "date",
        "tx", "qc_tx", "tn", "qc_tn")
    seuils = calculer_seuils(silver).cache()
    seuils.write.mode("overwrite").parquet(str(GOLD / "seuils_stations"))
    seuils = spark.read.parquet(str(GOLD / "seuils_stations"))

    n = seuils.count()
    print(f"=== Seuils de la methode B : {n} stations (reference {MB['reference_debut'][:4]}-"
          f"{int(MB['reference_fin'][:4]) - 1}, couverture minimale {MB['couverture_min']:.0%}) ===")
    for t in TYPES_B:
        r = MB[t]
        st = {x[f"statut_{t}"]: x["count"] for x in seuils.groupBy(f"statut_{t}").count().collect()}
        q = seuils.where(F.col(f"statut_{t}") == "OK").agg(
            F.min(f"seuil_{t}"), F.percentile(f"seuil_{t}", 0.5), F.max(f"seuil_{t}"),
            F.corr(F.col(f"seuil_{t}"), F.col("altitude").cast("double"))).first()
        print(f"  {t:<12} ({r['mesure']} {int(r['percentile'] * 100)}e percentile, mois {r['mois']}) : "
              f"{st.get('OK', 0)} OK, {st.get('INSUFFISANT', 0)} INSUFFISANT | "
              f"seuil min {q[0]} / mediane {q[1]:.1f} / max {q[2]} degC | correlation avec l'altitude {q[3]:.2f}")

    print("\n=== Exemples ===")
    exemples = ["LYON-BRON", "BREST-GUIPAVAS", "PARIS-MONTSOURIS", "MARSEILLE", "STRASBOURG"]
    cols = ["nom_station", "altitude", "seuil_canicule", "seuil_vague_froid", "couverture_canicule",
            "couverture_vague_froid"]
    for nom in exemples:
        for r in seuils.where(F.upper("nom_station").contains(nom)).select(*cols).limit(1).collect():
            print(f"  {r[0]:<28} alt {r[1]:>6} m | canicule {r[2]} degC | froid {r[3]} degC | "
                  f"couverture ete {r[4]} / hiver {r[5]}")
    print("  -- les 3 stations les plus hautes avec un seuil :")
    for r in (seuils.where(F.col("statut_vague_froid") == "OK").orderBy(F.col("altitude").cast("double").desc())
                    .select(*cols).limit(3).collect()):
        print(f"  {r[0]:<28} alt {r[1]:>6} m | canicule {r[2]} degC | froid {r[3]} degC")
    spark.stop()


if __name__ == "__main__":
    main()
