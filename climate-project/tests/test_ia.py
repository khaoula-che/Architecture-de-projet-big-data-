"""
test_ia.py - Verifie la partie IA (D48) sur des donnees fabriquees EN MEMOIRE (pandas, sans Spark).
Aucun fichier n'est ecrit ; les vraies donnees ne sont pas touchees.

  1. Corrige : reference_evenements.csv coherent (36 vagues, periodes, dates).
  2. Baseline : regle par date (seuil en %, jours qui se suivent, un trou tolere).
  3. DBSCAN : une vague nationale = un evenement, un episode isole = du bruit.
  4. Regle "trouve" : 1 jour en commun, un evenement = une seule vague, une vague = une fois.
  5. Isolation Forest : la grande vague a la note la plus haute ; resultat reproductible.

Usage (depuis la racine du depot) :
  python3 climate-project/tests/test_ia.py
"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "ia"))
import evenements as E  # noqa: E402

J = pd.Timestamp


def episode(sid, lat, lon, debut, jours, intensite=36.0, type_ep="canicule"):
    d = J(debut)
    return (sid, lat, lon, type_ep, d, d + pd.Timedelta(days=jours - 1), jours, intensite)


def table(lignes):
    return pd.DataFrame(lignes, columns=["station_id", "latitude", "longitude", "type",
                                         "date_debut", "date_fin", "duree_jours", "intensite"])


def actives(debut, fin, n, type_ep="canicule"):
    return pd.DataFrame({"date": pd.date_range(debut, fin), "nb_actives": n, "type": type_ep})


def ev(debut, fin, type_ep="canicule"):
    return pd.DataFrame([{"type": type_ep, "debut": J(debut), "fin": J(fin)}])


def verifier(nom, condition):
    try:
        ok = bool(condition())
    except Exception:
        ok = False
    print(f"{'REUSSI' if ok else 'ECHEC '}  {nom}")
    return ok


def main():
    ref = E.charger_reference()

    # Baseline : 10 stations actives ; 5 en vague du 01 au 05/08 (50 %), 1 seule le 07/08 (10 %)
    b1 = table([episode(f"S{i}", 45, 5, "2003-08-01", 5) for i in range(5)]
               + [episode("S9", 45, 5, "2003-08-07", 1)])
    act = actives("2003-07-25", "2003-08-15", 10)
    base_40 = E.evenements_baseline(b1, act, "canicule", 40)
    base_5 = E.evenements_baseline(b1, act, "canicule", 5)
    # meme chose avec 20 stations actives : 5 en vague = 25 % seulement
    base_20act = E.evenements_baseline(b1, actives("2003-07-25", "2003-08-15", 20), "canicule", 40)
    # trou de 2 jours entre deux groupes -> deux evenements
    b2 = table([episode(f"S{i}", 45, 5, "2003-08-01", 3) for i in range(5)]
               + [episode(f"T{i}", 45, 5, "2003-08-06", 3) for i in range(5)])
    base_trou = E.evenements_baseline(b2, act, "canicule", 40)

    # DBSCAN : 60 stations en vague debut aout 2003 sur toute la France + 1 station isolee en 1999
    rng = np.random.default_rng(0)
    d1 = table([episode(f"N{i}", 43 + rng.random() * 6, -1 + rng.random() * 8,
                        f"2003-08-0{1 + i % 3}", 8) for i in range(60)]
               + [episode("X", 48.0, 2.0, "1999-06-01", 3)])
    db = E.evenements_dbscan(d1, "canicule", 25, 200, 5)
    # deux vagues separees de 2 mois -> deux evenements
    d2 = pd.concat([d1[d1["station_id"] != "X"],
                    table([episode(f"M{i}", 43 + rng.random() * 6, -1 + rng.random() * 8,
                                   "2003-10-05", 5) for i in range(30)])])
    db2 = E.evenements_dbscan(d2, "canicule", 25, 200, 5)

    # Isolation Forest : 20 x 8 petits evenements ordinaires + 1 grande vague de 200 stations
    petits = [episode(f"p{a}_{i}", 44 + rng.random() * 2, 3 + rng.random() * 2,
                      f"{a}-07-10", 4, 35 + rng.random()) for a in range(1991, 2011) for i in range(8)]
    grands = [episode(f"g{i}", 43 + rng.random() * 7, -1 + rng.random() * 8,
                      "2003-08-02", 10, 39 + rng.random()) for i in range(200)]
    evs = E.evenements_dbscan(table(petits + grands), "canicule", 25, 200, 5)
    n1 = E.noter_isolation_forest(evs, evs)
    n2 = E.noter_isolation_forest(evs, evs)

    tests = [
        ("1 Corrige : 36 vagues (23 canicules, 13 froids), 19 en reglage et 17 en test",
         lambda: (len(ref), (ref["type"] == "canicule").sum(), (ref["type"] == "froid").sum(),
                  (ref["periode"] == "reglage").sum(), (ref["periode"] == "test").sum())
                 == (36, 23, 13, 19, 17)),
        ("1 Corrige : reglage avant 2011, test apres 2010, debut <= fin, id uniques",
         lambda: (ref[ref["periode"] == "reglage"]["fin"].max() < J("2011-01-01")
                  and ref[ref["periode"] == "test"]["debut"].min() >= J("2011-01-01")
                  and (ref["debut"] <= ref["fin"]).all() and ref["id"].is_unique)),
        ("2 Baseline seuil 40 % : 1 evenement du 01 au 05/08, 5 stations (le 07/08 a 10 % ne compte pas)",
         lambda: [(str(r.debut.date()), str(r.fin.date()), r.nb_stations) for r in base_40.itertuples()]
                 == [("2003-08-01", "2003-08-05", 5)]),
        ("2 Baseline seuil 5 % : un trou d'un jour (06/08) est tolere -> 1 evenement du 01 au 07/08",
         lambda: [(str(r.debut.date()), str(r.fin.date()), r.nb_stations, r.score) for r in base_5.itertuples()]
                 == [("2003-08-01", "2003-08-07", 6, 42)]),
        ("2 Baseline : pourcentage des stations actives (20 actives -> 25 % < 40 % : aucun evenement)",
         lambda: len(base_20act) == 0),
        ("2 Baseline : trou de 2 jours -> 2 evenements",
         lambda: len(base_trou) == 2),
        ("3 DBSCAN : la vague nationale forme 1 seul evenement de 60 stations",
         lambda: len(db) == 1 and db.iloc[0]["nb_stations"] == 60),
        ("3 DBSCAN : la station isolee de 1999 est du bruit (aucun evenement en 1999)",
         lambda: (db["debut"].dt.year == 1999).sum() == 0),
        ("3 DBSCAN : deux vagues a 2 mois d'ecart -> 2 evenements, avec intensite et etendue",
         lambda: len(db2) == 2 and db2["etendue_km"].min() > 0 and db2["intensite"].notna().all()),
        ("4 Trouve : 1 jour en commun suffit (17/08/2003 et R06)",
         lambda: E.compter_trouves(ev("2003-08-17", "2003-08-20"), ref) == ["R06"]),
        ("4 Trouve : aucun jour en commun -> rien ; type different -> rien",
         lambda: E.compter_trouves(ev("2003-08-18", "2003-08-25"), ref) == []
                 and E.compter_trouves(ev("2003-08-02", "2003-08-17", "vague_froid"), ref) == []),
        ("4 Trouve : un evenement geant (juillet-aout 2003) ne retrouve qu'une vague (R06, la plus longue en commun)",
         lambda: E.compter_trouves(ev("2003-07-01", "2003-08-31"), ref) == ["R06"]),
        ("4 Trouve : deux evenements sur la meme vague ne la comptent qu'une fois",
         lambda: E.compter_trouves(pd.concat([ev("2003-08-02", "2003-08-05"),
                                              ev("2003-08-10", "2003-08-17")]), ref) == ["R06"]),
        ("5 Isolation Forest : la grande vague d'aout 2003 a la note la plus haute",
         lambda: n1.loc[n1["note_if"].idxmax(), "nb_stations"] == 200),
        ("5 Isolation Forest : meme note a chaque execution (graine fixe)",
         lambda: n1["note_if"].tolist() == n2["note_if"].tolist()),
    ]
    resultats = [verifier(n, c) for n, c in tests]
    print(f"\n{sum(resultats)}/{len(resultats)} tests reussis")
    sys.exit(0 if all(resultats) else 1)


if __name__ == "__main__":
    main()
