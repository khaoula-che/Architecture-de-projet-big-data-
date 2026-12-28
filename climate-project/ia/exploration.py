"""
exploration.py - Option B : analyse EXPLORATOIRE, faite APRES l'examen (28/12/2026).
Elle NE REMPLACE PAS le verdict officiel (egalite, PROTOCOLE.md). Aucun resultat officiel
n'est modifie. Deux essais, sur les deux periodes (reglage 1991-2010 et test 2011-2022) :
  Essai 1 : memes chaines, top 10, 15 et 20 ; trouvees + precision (part des evenements du
            top qui sont de vraies vagues). But : une mesure qui ne plafonne pas a 10.
  Essai 2 : chaine IA avec K = 100 (au lieu de 25), le reste identique. But : voir si un
            DBSCAN plus strict sur les dates separe les vagues collees (2015, 2020, 2022).
Resultats : ia/resultats/exploration.csv. A lancer depuis le dossier climate-project des donnees.
"""
import sys
from pathlib import Path
sys.path.insert(0, "gold")
sys.path.insert(0, ".")
sys.path.insert(0, str(Path(__file__).resolve().parent))
import pandas as pd
import evenements as E

TOPS = [10, 15, 20]
K_ESSAI2 = 100


def nb_justes(top, ref):
    """Nombre d'evenements du top qui ont au moins 1 jour en commun avec une vague du meme type."""
    n = 0
    for _, ev in top.iterrows():
        r = ref[ref["type_gold"] == ev["type"]]
        if ((r["debut"] <= ev["fin"]) & (r["fin"] >= ev["debut"])).any():
            n += 1
    return n


def chaines(ep, actives, t_gold, k):
    """Evenements des 3 chaines sur les deux periodes, avec la valeur de K donnee pour DBSCAN."""
    _, rayon, mv = E.REGLAGE_DBSCAN[t_gold]
    base = E.evenements_baseline(ep, actives, t_gold, E.REGLAGE_BASELINE[t_gold])
    ev_reg = E.evenements_dbscan(E.dans_periode(ep, E.REGLAGE, col="date_debut"), t_gold, k, rayon, mv)
    ev_test = E.evenements_dbscan(E.dans_periode(ep, E.TEST, col="date_debut"), t_gold, k, rayon, mv)
    out = {}
    for nom_p, periode, ev in [("reglage", E.REGLAGE, ev_reg), ("test", E.TEST, ev_test)]:
        ev = E.noter_isolation_forest(ev_reg, ev)          # appris sur 1991-2010 seulement
        out[nom_p] = {"baseline": (E.dans_periode(base, periode), "score"),
                      "ia_dbscan_iforest": (ev, "note_if"),
                      "dbscan_simple": (ev, "score")}
    return out


def analyser(ep, actives, ref_tout):
    lignes = []
    for essai, k_essai in [("1_mesure_sans_plafond", None), ("2_dbscan_K100", K_ESSAI2)]:
        for t_ref, (t_gold, _, _) in E.TYPES.items():
            k = k_essai or E.REGLAGE_DBSCAN[t_gold][0]     # None = K officiel du type
            res = chaines(ep, actives, t_gold, k)
            for nom_p, periode in [("reglage", E.REGLAGE), ("test", E.TEST)]:
                ref = E.dans_periode(ref_tout, periode)
                ref = ref[ref["type"] == t_ref]
                for chaine, (ev, col) in res[nom_p].items():
                    if essai == "2_dbscan_K100" and chaine == "baseline":
                        continue                            # la baseline ne depend pas de K
                    for n in TOPS:
                        top = ev.nlargest(n, col)
                        tr = E.compter_trouves(top, ref)
                        lignes.append({"essai": essai, "k_km_par_jour": k if chaine != "baseline" else None,
                                       "type": t_gold, "periode": nom_p, "chaine": chaine, "top": n,
                                       "nb_evenements": len(ev), "trouvees": len(tr), "sur": len(ref),
                                       "precision": round(nb_justes(top, ref) / max(len(top), 1), 2),
                                       "id_trouvees": " ".join(tr)})
    return pd.DataFrame(lignes)


if __name__ == "__main__":
    from build_gold import creer_spark, table_gold
    from lakehouse import TABLE_SILVER
    spark = creer_spark()
    ep, actives = E.charger(spark, table_gold, TABLE_SILVER)
    spark.stop()
    df = analyser(ep, actives, E.charger_reference())
    print("ANALYSE EXPLORATOIRE (apres l'examen) : ne remplace pas le verdict officiel.\n")
    for (essai, t), g in df.groupby(["essai", "type"], sort=False):
        print(f"=== essai {essai} - {t} : vagues trouvees / precision du top ===")
        g = g.assign(case=g["trouvees"].astype(str) + "/" + g["sur"].astype(str)
                     + " (" + (g["precision"] * 100).round().astype(int).astype(str) + " %)")
        print(g.pivot_table(index=["periode", "chaine"], columns="top", values="case",
                            aggfunc="first", sort=False).to_string())
        print()
    E.sauver(df, "exploration")
