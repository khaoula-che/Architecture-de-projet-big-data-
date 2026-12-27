"""
evenements.py - Partie IA (IA-2) : regrouper les episodes de station en evenements.

Contenu actuel :
  1. charger()             : episodes du Gold + nombre de stations qui mesurent chaque jour
  2. evenements_baseline() : chaine SANS IA (regle par date, voir PROTOCOLE.md)
  3. charger_reference(), dans_periode(), compter_trouves() : comparaison au corrige
La chaine IA (DBSCAN) sera ajoutee a l'etape suivante.
"""
from pathlib import Path
import pandas as pd

ICI = Path(__file__).resolve().parent
REFERENCE = ICI / "reference_evenements.csv"
# type du corrige -> (type dans le Gold, mesure, colonne qc)
TYPES = {"canicule": ("canicule", "tx", "qc_tx"), "froid": ("vague_froid", "tn", "qc_tn")}
REGLAGE = ("1991-01-01", "2010-12-31")
TEST = ("2011-01-01", "2022-12-31")


def charger(spark, table_gold, table_silver):
    """Episodes du Gold (methode A) et, par jour, le nombre de stations qui mesurent."""
    from pyspark.sql import functions as F
    ep = (spark.table(table_gold("episodes"))
          .select("station_id", "latitude", "longitude", "type",
                  "date_debut", "date_fin", "duree_jours", "intensite")
          .toPandas())
    silver = spark.table(table_silver)
    morceaux = []
    for nom, mesure, qc in TYPES.values():
        morceaux.append(silver.where(F.col(qc).isin("OK", "SUSPECT"))
                        .groupBy("date").agg(F.countDistinct("station_id").alias("nb_actives"))
                        .withColumn("type", F.lit(nom)).toPandas())
    actives = pd.concat(morceaux, ignore_index=True)
    ep["date_debut"] = pd.to_datetime(ep["date_debut"])
    ep["date_fin"] = pd.to_datetime(ep["date_fin"])
    actives["date"] = pd.to_datetime(actives["date"])
    return ep, actives


def evenements_baseline(ep, actives, type_gold, seuil_pct, tolerance=1):
    """Regle par date : un jour compte si au moins seuil_pct % des stations qui
    mesurent sont en vague ; les jours qui comptent et se suivent (un trou de
    `tolerance` jour au plus) forment un evenement. Score = nb_stations x duree."""
    e = ep[ep["type"] == type_gold]
    jours = (e.assign(date=[pd.date_range(d, f) for d, f in zip(e["date_debut"], e["date_fin"])])
              .explode("date")[["station_id", "date"]])
    jours["date"] = pd.to_datetime(jours["date"])
    par_jour = jours.groupby("date")["station_id"].nunique().rename("nb_en_vague").reset_index()
    a = actives[actives["type"] == type_gold][["date", "nb_actives"]]
    par_jour = par_jour.merge(a, on="date", how="left")
    par_jour["pct"] = 100 * par_jour["nb_en_vague"] / par_jour["nb_actives"]
    retenus = par_jour[par_jour["pct"] >= seuil_pct].sort_values("date").copy()
    colonnes = ["methode", "type", "debut", "fin", "duree_jours", "nb_stations", "pct_max", "score"]
    if retenus.empty:
        return pd.DataFrame(columns=colonnes)
    ecart = retenus["date"].diff().dt.days
    retenus["num"] = (ecart.isna() | (ecart > tolerance + 1)).cumsum()
    lignes = []
    for _, g in retenus.groupby("num"):
        debut, fin = g["date"].min(), g["date"].max()
        nb = jours[(jours["date"] >= debut) & (jours["date"] <= fin)]["station_id"].nunique()
        duree = (fin - debut).days + 1
        lignes.append({"methode": "baseline", "type": type_gold, "debut": debut, "fin": fin,
                       "duree_jours": duree, "nb_stations": nb,
                       "pct_max": round(g["pct"].max(), 1), "score": nb * duree})
    return pd.DataFrame(lignes, columns=colonnes)


def charger_reference():
    """Le corrige (PROTOCOLE.md), avec le nom du type tel qu'il est dans le Gold."""
    r = pd.read_csv(REFERENCE, parse_dates=["debut", "fin"])
    r["type_gold"] = r["type"].map({k: v[0] for k, v in TYPES.items()})
    return r


def dans_periode(df, periode, col="debut"):
    a, b = pd.Timestamp(periode[0]), pd.Timestamp(periode[1])
    return df[(df[col] >= a) & (df[col] <= b)]


def compter_trouves(top, ref):
    """Regle 1 du protocole : trouve = meme type et au moins 1 jour en commun ;
    une vague officielle ne compte qu'une fois. Renvoie la liste des id trouves."""
    trouves = set()
    for _, ev in top.iterrows():
        for _, r in ref[ref["type_gold"] == ev["type"]].iterrows():
            if ev["debut"] <= r["fin"] and r["debut"] <= ev["fin"]:
                trouves.add(r["id"])
    return sorted(trouves)
