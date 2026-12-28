"""
test_gold.py - Verifie tout le Gold des episodes, sur des donnees fabriquees EN MEMOIRE.
Aucun fichier n'est ecrit : les vraies donnees ne sont pas touchees.

3 parties (D47 : un seul fichier de tests pour le Gold) :
  1. Detection (methode A, seuils fixes) : petites series piegees, une fausse station par serie.
     Duree minimale, tolerance d'un jour manquant (D21), coupure, bords, froid, pluie, SUSPECT (D22).
  2. Methode B (D42, seuil propre a chaque station) : deux fausses stations sur 1991-2022.
     - A : historique complet. Chaque ete, tx suit un cycle de 20 jours de 20 a 39 degC ; chaque
           hiver, tn suit un cycle de 10 jours de 0 a -9 degC. Du 10 au 14/07/2022, tx = 45 degC.
     - B : seulement 2016-2022 (5 etes de reference sur 30) -> couverture insuffisante.
  3. Catalogue hybride (D47) : seuil B pour la station A (assez d'historique),
     seuil fixe A pour la station B (historique insuffisant) ; chaque episode une seule fois.

Usage (depuis la racine du depot) :
  python3 climate-project/tests/test_gold.py
"""
import sys
from datetime import date, timedelta
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

PROJET = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJET / "gold"))
from build_gold import (EP, MB, PUBLIES, TYPES, calculer_seuils, detecter,  # noqa: E402
                        episodes_catalogue, episodes_methode_b)


# ---------------- Donnees de la partie 1 (detection, methode A) ----------------
DEBUT = date(2003, 7, 1)
NORMAL = {"tx": 25.0, "tn": 15.0, "rr": 0.0}
SCHEMA_1 = ("station_id string, nom_station string, departement string, latitude double, "
            "longitude double, date date, tx double, qc_tx string, tn double, qc_tn string, "
            "rr double, qc_rr string")


def jour(i):
    return DEBUT + timedelta(days=i)


def serie(station, mesure, valeurs, qc_speciaux=None):
    """Une fausse station : 'mesure' prend les valeurs donnees (None = jour manquant)."""
    lignes = []
    for i, v in enumerate(valeurs):
        val, qc = dict(NORMAL), {m: "OK" for m in NORMAL}
        val[mesure] = None if v is None else float(v)
        if v is None:
            qc[mesure] = "ABSENT"
        elif qc_speciaux and v in qc_speciaux:
            qc[mesure] = qc_speciaux[v]
        lignes.append((station, f"Test {station}", "00", 45.0, 5.0, jour(i),
                       val["tx"], qc["tx"], val["tn"], qc["tn"], val["rr"], qc["rr"]))
    return lignes


SERIES = (
    serie("S1", "tx", [25, 36, 36, 36, 36, 36, 25])           # 5 jours chauds
    + serie("S2", "tx", [25, 36, 36, 25])                     # 2 jours seulement
    + serie("S3", "tx", [25, 36, 36, None, 37, 36, 25])       # 1 manquant au milieu
    + serie("S4", "tx", [25, 36, None, None, 36, 37, 36, 25]) # 2 manquants -> coupure
    + serie("S9", "tx", [25, None, 36, 36, 36, None, 25])     # manquants au bord
    + serie("S5", "tn", [10, -6, -7, -6, 10])                 # 3 nuits froides
    + serie("S6", "rr", [0, 60, 0])                           # pluie 1 jour
    + serie("S7", "rr", [0, 60, 70, 0])                       # pluie 2 jours
    + serie("S8", "rr", [0, 600, 0], {600: "SUSPECT"})        # pluie suspecte
)


# ---------------- Donnees des parties 2 et 3 (methode B, table commune) ----------------
SCHEMA_2 = ("station_id string, nom_station string, departement string, latitude double, "
            "longitude double, altitude double, date date, tx double, qc_tx string, "
            "tn double, qc_tn string")


def donnees_b():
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
    spark = SparkSession.builder.master("local[2]").appName("test_gold").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    # Partie 1
    silver1 = spark.createDataFrame(SERIES, SCHEMA_1)
    tol = EP["jours_manquants_toleres"]
    res = []
    for t in TYPES:
        res += detecter(silver1, t, EP[t], tol).collect()

    # Parties 2 et 3
    silver2 = spark.createDataFrame(donnees_b(), SCHEMA_2).cache()
    seuils = calculer_seuils(silver2).cache()
    s = {r["station_id"]: r for r in seuils.collect()}
    eb = episodes_methode_b(silver2, seuils, 1).collect()
    ea = detecter(silver2.where(F.col("station_id") == "A"), "canicule",
                  {"mesure": "tx", "sens": "haut", "seuil": 35, "jours_min": 3}, 1).count()
    st_b = silver2.where(F.col("station_id") == "B")
    nb_a_station_b = sum(detecter(st_b, t, EP[t], 1).count() for t in PUBLIES)
    cat = episodes_catalogue(silver2, seuils, 1).collect()
    spark.stop()

    def ep(station, type_ep):
        return [r for r in res if r["station_id"] == station and r["type"] == type_ep]

    def un(station, type_ep):
        e = ep(station, type_ep)
        assert len(e) == 1
        return e[0]

    partie1 = [
        ("S1 5 jours a 36 °C -> 1 canicule de 5 jours",
         lambda: un("S1", "canicule")["duree_jours"] == 5),
        ("S2 2 jours a 36 °C -> aucune canicule",
         lambda: len(ep("S2", "canicule")) == 0),
        ("S3 🔥🔥❓🔥🔥 -> 1 canicule de 5 jours, 4 au-dessus du seuil, 1 manquant",
         lambda: (un("S3", "canicule")["duree_jours"], un("S3", "canicule")["nb_jours_seuil"],
                  un("S3", "canicule")["nb_jours_manquants"],
                  un("S3", "canicule")["intensite"]) == (5, 4, 1, 37.0)),
        ("S4 🔥❓❓🔥🔥🔥 -> coupure : 1 canicule de 3 jours (du 05/07 au 07/07)",
         lambda: (un("S4", "canicule")["date_debut"], un("S4", "canicule")["date_fin"])
                 == (jour(4), jour(6))),
        ("S9 ❓🔥🔥🔥❓ -> les jours manquants au bord ne sont pas inclus",
         lambda: (un("S9", "canicule")["date_debut"], un("S9", "canicule")["date_fin"],
                  un("S9", "canicule")["nb_jours_manquants"]) == (jour(2), jour(4), 0)),
        ("S5 3 nuits a -6/-7/-6 °C -> 1 vague de froid, intensite -7",
         lambda: (un("S5", "vague_froid")["duree_jours"],
                  un("S5", "vague_froid")["intensite"]) == (3, -7.0)),
        ("S6 1 jour a 60 mm -> 1 episode de fortes pluies",
         lambda: (un("S6", "fortes_pluies")["duree_jours"],
                  un("S6", "fortes_pluies")["cumul_rr"]) == (1, 60.0)),
        ("S7 60 puis 70 mm -> 1 episode de 2 jours, cumul 130 mm",
         lambda: (un("S7", "fortes_pluies")["duree_jours"], un("S7", "fortes_pluies")["cumul_rr"],
                  un("S7", "fortes_pluies")["intensite"]) == (2, 130.0, 70.0)),
        ("S8 600 mm (SUSPECT) -> 1 episode signale contient_suspect",
         lambda: un("S8", "fortes_pluies")["contient_suspect"] is True),
        ("Total : 4 canicules, 1 vague de froid, 3 episodes de pluie (rien de parasite)",
         lambda: (len([r for r in res if r["type"] == "canicule"]),
                  len([r for r in res if r["type"] == "vague_froid"]),
                  len([r for r in res if r["type"] == "fortes_pluies"])) == (4, 1, 3)),
    ]
    partie2 = [
        ("Station A : seuil de canicule = 95e percentile des tx d'ete = 39,0 degC",
         lambda: s["A"]["seuil_canicule"] == 39.0),
        ("Station A : seuil de froid = 5e percentile des tn d'hiver = -9,0 degC",
         lambda: s["A"]["seuil_vague_froid"] == -9.0),
        ("Station A : couverture 100 %, statut OK",
         lambda: (s["A"]["couverture_canicule"], s["A"]["statut_canicule"]) == (1.0, "OK")),
        (f"Station B : couverture 0,167 < {MB['couverture_min']}, statut INSUFFISANT, aucun seuil",
         lambda: (s["B"]["couverture_canicule"], s["B"]["statut_canicule"], s["B"]["seuil_canicule"])
                 == (0.167, "INSUFFISANT", None)),
        ("Methode B : 1 seule canicule a la station A, du 10 au 14/07/2022, seuil 39,0",
         lambda: [(e["station_id"], str(e["date_debut"]), e["duree_jours"], e["seuil"]) for e in eb
                  if e["type"] == "canicule"] == [("A", "2022-07-10", 5, 39.0)]),
        ("Methode B : aucun episode pour la station B (sans seuil)",
         lambda: all(e["station_id"] != "B" for e in eb)),
        ("Methode B : episodes marques B_percentiles_station",
         lambda: eb and all(e["methode"] == "B_percentiles_station" for e in eb)),
        ("Memes donnees, seuil fixe 35 degC (methode A) : beaucoup plus de canicules",
         lambda: ea > 20),
    ]
    partie3 = [
        ("Hybride : la station A (seuil B) n'a que des episodes B_percentiles_station",
         lambda: {e["methode"] for e in cat if e["station_id"] == "A"} == {"B_percentiles_station"}),
        ("Hybride : la station B (sans seuil B) passe au seuil fixe A, avec les memes episodes",
         lambda: {e["methode"] for e in cat if e["station_id"] == "B"} == {"A_seuils_fixes"}
                 and sum(e["station_id"] == "B" for e in cat) == nb_a_station_b > 0),
        ("Hybride : rien en double (episode_id unique, total = episodes B + secours A)",
         lambda: len({e["episode_id"] for e in cat}) == len(cat) == len(eb) + nb_a_station_b),
    ]
    resultats = []
    for titre, tests in [("1. Detection des episodes (methode A)", partie1),
                         ("2. Methode B, seuil par station (D42)", partie2),
                         ("3. Catalogue hybride (D47)", partie3)]:
        print(f"\n--- {titre} ---")
        resultats += [verifier(n, c) for n, c in tests]
    print(f"\n{sum(resultats)}/{len(resultats)} tests reussis")
    sys.exit(0 if all(resultats) else 1)


if __name__ == "__main__":
    main()
