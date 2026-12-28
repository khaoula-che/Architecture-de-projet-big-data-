"""
build_gold.py - Couche Gold : Silver -> 5 tables Gold (tables Iceberg lake.gold.*, D45).

Tout le Gold est dans ce fichier, en 4 parties :
  1. Episodes, methode hybride (D47)         -> episodes (catalogue officiel : canicule, vague de froid)
     seuil B de la station si elle en a un,     une ligne par episode, colonne methode = seuil utilise
     sinon seuil fixe A (35 / -5 degC)       -> episodes_experimental (fortes pluies, D31, methode A)
  1 bis. Seuils par station (methode B, D42) -> seuils_stations
  2. Records par station et par mois         -> records_stations
  3. Validation avec /v2/records (D24, D35)  -> validation_records

Regles (decisions D19 a D22, parametres dans config.yaml section "episodes") :
  - un jour "depasse" si sa mesure est OK ou SUSPECT et franchit le seuil ;
  - un jour "manquant" si sa mesure est ABSENT ou INVALIDE (ou s'il n'existe pas) ;
  - un jour "normal" coupe l'episode ; N jours manquants consecutifs (N <= tolerance)
    ne le coupent pas ; un episode commence et finit sur un jour qui depasse ;
  - un episode est garde s'il a au moins jours_min jours qui depassent.

Usage (depuis la racine du depot) :
  python3 climate-project/gold/build_gold.py
"""
import os
import shutil
from datetime import date, timedelta
import sys
from pathlib import Path

from pyspark.sql import Column, SparkSession, Window, functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ingestion_batch"))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from extract_api import CONFIG, PROJET  # noqa: E402
from lakehouse import TABLE_SILVER, avec_iceberg, ecrire_gold, nettoyer_gold, table_gold  # noqa: E402

BRONZE = PROJET / CONFIG["chemins"]["bronze"]
SILVER = PROJET / CONFIG["chemins"]["silver"]
GOLD = PROJET / CONFIG["chemins"]["gold"]
EP = CONFIG["episodes"]
TYPES = ["canicule", "vague_froid", "fortes_pluies"]
# D31 : seuls les types "publie" vont dans le catalogue officiel
PUBLIES = [t for t in TYPES if EP[t].get("statut", "publie") == "publie"]
EXPERIMENTAUX = [t for t in TYPES if t not in PUBLIES]
VALIDES = ["OK", "SUSPECT"]       # D22 : SUSPECT utilise mais signale
MANQUANTS = ["ABSENT", "INVALIDE"]
EPS = 0.05                        # tolerance pour comparer des nombres a virgule
TOL_TN = CONFIG["validation"]["tolerance_tn"]   # D35 : petit ecart tn -> ECART, pas KO
TOL_CONC = CONFIG["validation"]["tolerance_concordance"]   # D35 corrigee (palier 500)


def creer_spark():
    # Ou tourne Spark : local[*] par defaut (tous les coeurs du Mac). Reglable sans
    # toucher au code : SPARK_MASTER=local[2] pour les mesures, spark://... sur le cluster.
    # I3 : Iceberg ajoute (le Gold lit la table Silver Iceberg)
    b = (avec_iceberg(SparkSession.builder, os.environ.get("ICEBERG_ENTREPOT")).appName("build_gold")
         .master(os.environ.get("SPARK_MASTER", "local[*]"))
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "4g"))   # D36
         # Le Gold est recalcule en entier : on remplace toute la table
         .config("spark.sql.sources.partitionOverwriteMode", "static"))
    # Mesures (S3) : journal d'execution Spark (duree, shuffle, spill) si demande
    if os.environ.get("SPARK_EVENTLOG_DIR"):
        b = (b.config("spark.eventLog.enabled", "true")
              .config("spark.eventLog.dir", os.environ["SPARK_EVENTLOG_DIR"])
              .config("spark.eventLog.compress", "false"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


# ---------- Produit 1 : catalogue des episodes ----------
def detecter(silver, type_ep, regle, tolerance):
    """Detecte les episodes d'un type, station par station ("gaps and islands").
    regle["seuil"] = un nombre (methode A, meme seuil partout) ou une colonne Spark
    (methode B, D42 : un seuil par station, deja joint au Silver)."""
    m, qc = regle["mesure"], f"qc_{regle['mesure']}"
    val = F.col(m)
    seuil = regle["seuil"] if isinstance(regle["seuil"], Column) else F.lit(float(regle["seuil"]))
    silver = silver.withColumn("_seuil", seuil)
    depasse = (val >= F.col("_seuil")) if regle["sens"] == "haut" else (val <= F.col("_seuil"))

    # 1. Une marque par jour : H (depasse), M (manquant), N (normal)
    jours = silver.withColumn("marque",
        F.when(F.col(qc).isin(MANQUANTS), "M")
         .when(F.col(qc).isin(VALIDES) & depasse, "H")
         .otherwise("N"))

    # 2. Compteur cumule des jours normaux (pour savoir s'il y en a entre deux H)
    w = Window.partitionBy("station_id").orderBy("date")
    jours = jours.withColumn("cum_normaux",
                             F.sum((F.col("marque") == "N").cast("int")).over(w))

    # 3. On ne garde que les H et on regarde le H precedent
    h = (jours.where(F.col("marque") == "H")
         .withColumn("prev_date", F.lag("date").over(w))
         .withColumn("normaux_entre", F.col("cum_normaux") - F.lag("cum_normaux").over(w))
         # jours entre deux H qui ne sont pas normaux = manquants (ou absents du Silver)
         .withColumn("manquants_entre",
                     F.datediff("date", "prev_date") - 1 - F.col("normaux_entre"))
         # nouvel episode si : premier H, ou un jour normal entre, ou trop de manquants
         .withColumn("nouveau", (F.col("prev_date").isNull()
                                 | (F.col("normaux_entre") > 0)
                                 | (F.col("manquants_entre") > tolerance)).cast("int"))
         .withColumn("num_episode", F.sum("nouveau").over(w))
         .withColumn("manquants_inclus",
                     F.when(F.col("nouveau") == 0, F.col("manquants_entre")).otherwise(0)))

    # 4. Un episode = un groupe de H avec le meme numero
    intensite = F.max(m) if regle["sens"] == "haut" else F.min(m)
    ep = (h.groupBy("station_id", "nom_station", "departement", "latitude", "longitude",
                    "num_episode")
           .agg(F.min("date").alias("date_debut"), F.max("date").alias("date_fin"),
                F.count("*").alias("nb_jours_seuil"),
                F.sum("manquants_inclus").cast("int").alias("nb_jours_manquants"),
                intensite.alias("intensite"),
                F.round(F.avg(m), 1).alias("moyenne"),
                F.round(F.sum(m), 1).alias("cumul"),
                F.max((F.col(qc) == "SUSPECT").cast("int")).alias("_suspect"),
                F.first("_seuil").alias("_seuil_ep"))
           .where(F.col("nb_jours_seuil") >= regle["jours_min"]))

    return ep.select(
        F.concat_ws("_", "station_id", F.lit(type_ep),
                    F.col("date_debut").cast("string")).alias("episode_id"),
        "station_id", "nom_station", "departement", "latitude", "longitude",
        F.lit(type_ep).alias("type"), "date_debut", "date_fin",
        (F.datediff("date_fin", "date_debut") + 1).alias("duree_jours"),
        "nb_jours_seuil", "nb_jours_manquants", "intensite", "moyenne",
        (F.col("cumul") if m == "rr" else F.lit(None).cast("double")).alias("cumul_rr"),
        (F.col("_suspect") == 1).alias("contient_suspect"),
        F.lit(regle.get("methode", EP["methode"])).alias("methode"),
        F.col("_seuil_ep").cast("double").alias("seuil"),
        F.year("date_debut").alias("annee"))


# ---------- Produit 1 bis : methode B (D42), seuils propres a chaque station ----------
# Pour chaque station, sur sa normale 1991-2020 (config.yaml, section methode_b) :
#   seuil de canicule = 95e percentile des tx d'ete (juin, juillet, aout) ;
#   seuil de froid    = 5e percentile des tn d'hiver (decembre, janvier, fevrier).
# Valeurs utilisables seulement (OK, SUSPECT). Une station n'a un seuil que si elle a au moins
# 50 % de journees valides dans la saison de reference ; sinon statut INSUFFISANT, pas de seuil.
# Meme detection que la methode A (detecter), seul le seuil change.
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


def episodes_catalogue(silver, seuils, tolerance):
    """D47 : catalogue des episodes, methode hybride. Pour chaque type, une station qui a
    un seuil B (statut OK) est detectee avec son seuil ; les autres (statut INSUFFISANT)
    avec le seuil fixe A. Chaque station n'a donc qu'UNE methode par type : un episode
    n'apparait qu'une fois. La colonne methode dit quel seuil a ete utilise."""
    episodes = episodes_methode_b(silver, seuils, tolerance)
    for t in PUBLIES:
        s = silver
        if t in TYPES_B:          # secours A : seulement les stations sans seuil B
            avec_seuil = seuils.where(F.col(f"statut_{t}") == "OK").select("station_id")
            s = silver.join(avec_seuil, "station_id", "left_anti")
        episodes = episodes.unionByName(detecter(s, t, EP[t], tolerance))
    return episodes


# ---------- Produit 2 : nos records par station et mois du calendrier ----------
def records(silver):
    s = silver.withColumn("mois_calendaire", F.month("date"))
    cles = ["station_id", "mois_calendaire"]

    # Piste 1 : les 3 records en UNE seule passe (un seul regroupement, donc un seul shuffle),
    # au lieu de 3 fenetres + 3 jointures. Pour chaque mesure, on garde la plus petite
    # "cle" (valeur ordonnee, date) : c'est le record, et en cas d'egalite le jour le plus ancien
    # (meme regle qu'avant). Seules les valeurs utilisables (OK, SUSPECT) comptent.
    def record(m, plus_grand):
        ordre = -F.col(m) if plus_grand else F.col(m)
        return F.min(F.when(F.col(f"qc_{m}").isin(VALIDES) & F.col(m).isNotNull(),
                            F.struct(ordre.alias("o"), F.col("date").alias("d"), F.col(m).alias("v"))))

    r = s.groupBy(*cles, "nom_station").agg(
        F.count("*").alias("n_jours"),
        F.concat_ws(",", F.array_sort(F.collect_set(F.year("date").cast("string"))))
         .alias("annees_couvertes"),
        record("tx", True).alias("_tx"), record("tn", False).alias("_tn"), record("rr", True).alias("_rr"))
    return r.select(*cles, "nom_station", "n_jours", "annees_couvertes",
                    F.col("_tx.v").alias("tx_max"), F.col("_tx.d").alias("tx_max_date"),
                    F.col("_tn.v").alias("tn_min"), F.col("_tn.d").alias("tn_min_date"),
                    F.col("_rr.v").alias("rr_max"), F.col("_rr.d").alias("rr_max_date"))


# ---------- Produit 3 : validation avec /v2/records ----------
def validation(spark, recs, silver):
    api = spark.read.parquet(str(BRONZE / "v2_records"))
    # derniere version des records pour chaque station
    api = (api.withColumn("_dernier", F.max("_batch_id").over(Window.partitionBy("ic_id")))
              .where(F.col("_batch_id") == F.col("_dernier"))
              .select(F.col("ic_id").alias("station_id"),
                      F.col("mois_calendaire").cast("int").alias("mois_calendaire"),
                      F.col("txx_max").cast("double").alias("api_tx_max"),
                      F.to_date("txx_max_date").alias("api_tx_max_date"),
                      F.col("tnn_min").cast("double").alias("api_tn_min"),
                      F.to_date("tnn_min_date").alias("api_tn_min_date")))
    # notre valeur le jour du record de l'API (si ce jour est dans nos donnees)
    # seulement si notre valeur est utilisable (OK ou SUSPECT) : une valeur INVALIDE (ex. Q4, D34)
    # n'est pas comparee, la concordance devient NA
    tx_jour = silver.where(F.col("qc_tx").isin(VALIDES)).select(
        "station_id", F.col("date").alias("api_tx_max_date"), F.col("tx").alias("notre_tx_ce_jour"))
    tn_jour = silver.where(F.col("qc_tn").isin(VALIDES)).select(
        "station_id", F.col("date").alias("api_tn_min_date"), F.col("tn").alias("notre_tn_ce_jour"))
    v = (recs.select("station_id", "nom_station", "mois_calendaire", "annees_couvertes",
                     "tx_max", "tn_min")
             .join(api, ["station_id", "mois_calendaire"], "left")
             .join(tx_jour, ["station_id", "api_tx_max_date"], "left")
             .join(tn_jour, ["station_id", "api_tn_min_date"], "left"))

    def verdict(a, b, ok, ecart=None):
        v = F.when(F.col(a).isNull() | F.col(b).isNull(), "NA").when(ok, "OK")
        if ecart is not None:             # D35 : ecart connu et borne -> statut a part, visible
            v = v.when(ecart, "ECART")
        return v.otherwise("KO")

    return (v
        # coherence : nos extremes ne depassent jamais les records historiques
        .withColumn("coherence_tx", verdict("tx_max", "api_tx_max",
                    F.col("tx_max") <= F.col("api_tx_max") + EPS))
        .withColumn("coherence_tn", verdict("tn_min", "api_tn_min",
                    F.col("tn_min") >= F.col("api_tn_min") - EPS,
                    F.col("tn_min") >= F.col("api_tn_min") - TOL_TN))
        # concordance : si le jour du record est dans nos donnees, meme valeur
        # ECART (D35) : petit ecart dans les deux sens (<= TOL_TN, bruit entre deux calculs)
        # OU ecart dans le sens attendu (24 releves horaires ratent le vrai extreme) <= TOL_CONC.
        # concordance tx : sens attendu = notre tx plus froide que le record
        .withColumn("concordance_tx", verdict("notre_tx_ce_jour", "api_tx_max",
                    F.abs(F.col("notre_tx_ce_jour") - F.col("api_tx_max")) <= EPS,
                    (F.abs(F.col("notre_tx_ce_jour") - F.col("api_tx_max")) <= TOL_TN)
                    | ((F.col("notre_tx_ce_jour") < F.col("api_tx_max"))
                       & (F.col("api_tx_max") - F.col("notre_tx_ce_jour") <= TOL_CONC))))
        .withColumn("concordance_tn", verdict("notre_tn_ce_jour", "api_tn_min",
                    F.abs(F.col("notre_tn_ce_jour") - F.col("api_tn_min")) <= EPS,
                    # sens attendu = notre tn plus chaude que le record
                    (F.abs(F.col("notre_tn_ce_jour") - F.col("api_tn_min")) <= TOL_TN)
                    | ((F.col("notre_tn_ce_jour") > F.col("api_tn_min"))
                       & (F.col("notre_tn_ce_jour") - F.col("api_tn_min") <= TOL_CONC)))))


def main():
    spark = creer_spark()
    silver = (spark.table(TABLE_SILVER)       # I3 : table Iceberg
                   .select("station_id", "nom_station", "departement", "latitude", "longitude",
                           "altitude", "date", "tx", "qc_tx", "tn", "qc_tn", "rr", "qc_rr")
                   .cache())

    # Produit 1 : catalogue officiel (types "publie") + types mis de cote (D31)
    tol = EP["jours_manquants_toleres"]

    def ecrire_episodes(types, nom):
        if not types:                      # aucun type : on retire l'ancienne table
            spark.sql(f"DROP TABLE IF EXISTS {table_gold(nom)}")
            shutil.rmtree(GOLD / nom, ignore_errors=True)
            return
        episodes = None
        for t in types:
            e = detecter(silver, t, EP[t], tol)
            episodes = e if episodes is None else episodes.unionByName(e)
        # D45 : table Iceberg rangee par annee, publiee en une seule operation
        ecrire_gold(episodes.repartition("annee").sortWithinPartitions("station_id", "date_debut"),
                    nom, par_annee=True)

    # Produit 1 bis (D42) : seuils propres a chaque station (normale 1991-2020)
    ecrire_gold(calculer_seuils(silver).coalesce(1), "seuils_stations")
    seuils = spark.table(table_gold("seuils_stations"))

    # D47 : catalogue hybride (seuil B de la station, sinon seuil fixe A)
    ecrire_gold(episodes_catalogue(silver, seuils, tol)
                .repartition("annee").sortWithinPartitions("station_id", "date_debut"),
                "episodes", par_annee=True)
    spark.sql(f"DROP TABLE IF EXISTS {table_gold('episodes_methode_b')} PURGE")  # table d'avant D47
    ecrire_episodes(EXPERIMENTAUX, "episodes_experimental")

    # Produit 2
    recs = records(silver)
    ecrire_gold(recs.coalesce(1), "records_stations")

    # Produit 3
    recs = spark.table(table_gold("records_stations"))
    ecrire_gold(validation(spark, recs, silver).coalesce(1), "validation_records")

    # ---------- Bilan ----------
    ep = spark.table(table_gold("episodes"))
    print("=== Catalogue des episodes (D47 : methode hybride, seuil B sinon seuil A) ===")
    for r in (ep.groupBy("methode", "type")
                .agg(F.count("*").alias("n"), F.countDistinct("station_id").alias("st"))
                .orderBy("methode", "type").collect()):
        print(f"  {r['methode']:<22} {r['type']:<12} {r['n']} episode(s) sur {r['st']} station(s)")
    if EXPERIMENTAUX:
        ex = spark.table(table_gold("episodes_experimental"))
        print("\n=== Mis de cote (experimental, hors catalogue - D31) ===")
        for r in ex.groupBy("type").count().orderBy("type").collect():
            print(f"  {r['type']:<14} {r['count']} episode(s)")

    print("\n=== Methode B : stations qui ont un seuil (D42) ===")
    for t in ("canicule", "vague_froid"):
        print(f"  stations avec un seuil {t:<12}: {seuils.where(F.col(f'statut_{t}') == 'OK').count()}")

    v = spark.table(table_gold("validation_records"))
    print(f"\n=== Validation avec /v2/records ({v.count()} couples station x mois) ===")
    ko = 0
    for c in ["coherence_tx", "coherence_tn", "concordance_tx", "concordance_tn"]:
        n = {r[c]: r["count"] for r in v.groupBy(c).count().collect()}
        ko += n.get("KO", 0)
        print(f"  {c:<15} OK={n.get('OK', 0):<5} ECART={n.get('ECART', 0):<4} KO={n.get('KO', 0):<4} NA={n.get('NA', 0)}")

    # D45 : on ne garde que les 2 dernieres versions de chaque table Gold
    nettoyer_gold(spark, ["episodes", "seuils_stations",
                          "records_stations", "validation_records"]
                         + (["episodes_experimental"] if EXPERIMENTAUX else []))
    spark.stop()
    print(f"\nBilan : {'VALIDE' if ko == 0 else 'A VERIFIER'} ({ko} KO)")
    sys.exit(1 if ko else 0)


if __name__ == "__main__":
    main()