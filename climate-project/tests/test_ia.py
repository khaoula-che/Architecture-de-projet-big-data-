import sys
from datetime import date, timedelta
from pathlib import Path

import pandas as pd

PROJET = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJET / "ia"))
from chaines import baseline, chaine_ia, evenements_ia, preparer, regrouper_dbscan  # noqa: E402
from evaluer import noter, retrouvees  # noqa: E402

LYON = (45.7, 4.9)


def episode(station, debut, jours, lat=LYON[0], lon=LYON[1], intensite=37.0, type_ep="canicule"):
    d = date.fromisoformat(debut)
    return {"station_id": station, "type": type_ep, "date_debut": d,
            "date_fin": d + timedelta(days=jours - 1), "duree_jours": jours,
            "latitude": lat, "longitude": lon, "intensite": intensite}


def vague(debut, jours, n_stations, decalage=0.0, intensite=37.0, prefixe="s"):
    """n stations proches (quelques km) en vague en meme temps."""
    return [episode(f"{prefixe}{i}", debut, jours, LYON[0] + decalage + 0.05 * i,
                    LYON[1] + 0.05 * i, intensite) for i in range(n_stations)]


def ep_df(lignes):
    return preparer(pd.DataFrame(lignes), "canicule")


resultats = []


def verifier(nom, condition, detail=""):
    resultats.append(condition)
    print(f"[{'OK' if condition else 'KO'}] {nom}" + (f"  ({detail})" if detail and not condition else ""))


# 1. Baseline : 5 stations en vague les memes jours + 1 station seule -> un seul evenement
ev = baseline(ep_df(vague("2003-08-01", 6, 5) + [episode("seule", "2003-06-10", 3)]), seuil=3)
verifier("baseline : une vague de 5 stations = 1 evenement", len(ev) == 1, ev.to_string())
verifier("baseline : dates, stations et score = stations x duree",
         len(ev) == 1 and ev.loc[0, "debut"] == pd.Timestamp("2003-08-01")
         and ev.loc[0, "fin"] == pd.Timestamp("2003-08-06")
         and ev.loc[0, "nb_stations"] == 5 and ev.loc[0, "score"] == 30)

# 2. Baseline : un jour sous le seuil coupe l'evenement en deux
coupe = (vague("2003-08-01", 3, 4) + vague("2003-08-05", 3, 4, prefixe="t"))
ev = baseline(ep_df(coupe), seuil=3)
verifier("baseline : un trou d'un jour coupe l'evenement", len(ev) == 2, ev.to_string())

# 3. DBSCAN : meme moment et meme region -> un groupe ; 1 an plus tard -> autre groupe ; seul -> isole
lignes = vague("2003-08-01", 5, 5) + vague("2004-08-01", 5, 5, prefixe="u") + [episode("loin", "2010-01-01", 3)]
groupes = regrouper_dbscan(ep_df(lignes), jours=3, km=100, min_stations=3)
verifier("DBSCAN : deux vagues eloignees dans le temps = deux groupes",
         len(set(groupes[:5])) == 1 and len(set(groupes[5:10])) == 1 and groupes[0] != groupes[5])
verifier("DBSCAN : un episode isole n'est dans aucun groupe (-1)", groupes[-1] == -1)

# 4. DBSCAN : meme jour mais a 900 km -> deux groupes avec un rayon de 100 km
loin = vague("2003-08-01", 5, 4) + vague("2003-08-01", 5, 4, decalage=-8.0, prefixe="v")
ev = evenements_ia(ep_df(loin), jours=3, km=100, min_stations=3)
verifier("DBSCAN : meme jour mais a 900 km = deux evenements", len(ev) == 2, ev.to_string())

# 5. Isolation Forest : n'apprend que sur <= 2010 (pas de fuite vers le test)
def scores_reglage(intensite_test):
    lignes = []
    for k, an in enumerate(range(1995, 2011)):           # 16 vagues de reglage, tailles variees
        lignes += vague(f"{an}-07-10", 3 + k % 4, 3 + k % 5, prefixe=f"r{an}_")
    lignes += vague("2019-07-20", 6, 8, intensite=intensite_test, prefixe="test")   # periode de test
    cl = chaine_ia(ep_df(lignes), jours=3, km=100, min_stations=3, fin_apprentissage=2010)
    return cl[cl["debut"].dt.year <= 2010].set_index("debut")["score"].sort_index()


a, b = scores_reglage(37.0), scores_reglage(46.0)
verifier("Isolation Forest : changer un evenement de 2019 ne change pas les scores 1995-2010",
         len(a) == 16 and a.round(10).equals(b.round(10)))
verifier("Isolation Forest : memes scores a chaque execution (graine fixe)",
         scores_reglage(37.0).round(10).equals(a.round(10)))

# 6. Regle 1 : au moins 1 jour en commun ; une vague officielle ne compte qu'une fois
ref = pd.DataFrame({"date_debut": pd.to_datetime(["2003-08-06", "2003-09-01", "2006-07-10"]),
                    "date_fin": pd.to_datetime(["2003-08-10", "2003-09-05", "2006-07-20"])})
evs = pd.DataFrame({"debut": pd.to_datetime(["2003-08-01", "2003-08-08", "2006-07-21"]),
                    "fin": pd.to_datetime(["2003-08-06", "2003-08-09", "2006-07-25"])})
verifier("regle 1 : 1 jour en commun suffit, une vague comptee une fois, 0 jour = pas trouvee",
         retrouvees(evs, ref) == 1, f"trouve {retrouvees(evs, ref)}")

# 7. Top 10 pris DANS la periode : un evenement de 2005 ne compte pas pour 2011-2022
cl = pd.DataFrame({"debut": pd.to_datetime(["2005-07-01", "2015-07-01"]),
                   "fin": pd.to_datetime(["2005-07-05", "2015-07-05"]), "score": [9.0, 1.0]})
ref = pd.DataFrame({"date_debut": pd.to_datetime(["2005-07-02", "2015-07-02"]),
                    "date_fin": pd.to_datetime(["2005-07-03", "2015-07-03"])})
verifier("noter : seuls les evenements et vagues de la periode comptent", noter(cl, ref, (2011, 2022)) == (1, 1))

print(f"\n{sum(resultats)}/{len(resultats)} tests reussis")
sys.exit(0 if all(resultats) else 1)
