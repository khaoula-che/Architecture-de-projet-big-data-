"""
regler_dbscan.py - IA-2 : choix des reglages de DBSCAN (chaine IA).
Regle 4 du protocole : DBSCAN ne voit QUE les episodes de 1991-2010. Rien n'est ecrit dans le Gold.
3 reglages : K (1 jour = K km), rayon (km), minimum de voisins. 48 combinaisons par type (grille elargie : le meilleur etait en bordure).
Classement provisoire = nb_stations x duree (on juge ici le regroupement seul ; la note
Isolation Forest viendra a l'etape IA-3). En cas d'egalite : la premiere combinaison dans
l'ordre K, puis rayon, puis minimum de voisins croissants (PROTOCOLE.md).
Resultats enregistres dans ia/resultats/ (reglage_dbscan.csv et reglage_dbscan_top10.csv).
A lancer depuis le dossier climate-project qui contient les donnees.
"""
import sys
from pathlib import Path
sys.path.insert(0, "gold")
sys.path.insert(0, ".")
sys.path.insert(0, str(Path(__file__).resolve().parent))
import pandas as pd
from build_gold import creer_spark, table_gold
from lakehouse import TABLE_SILVER
import evenements as E

K = [25, 50, 100, 200]
RAYONS = [100, 200, 300, 400]
MIN_VOISINS = [5, 10, 20]

spark = creer_spark()
ep, _ = E.charger(spark, table_gold, TABLE_SILVER)
spark.stop()
ep = E.dans_periode(ep, E.REGLAGE, col="date_debut")      # DBSCAN ne voit pas 2011-2022
ref = E.dans_periode(E.charger_reference(), E.REGLAGE)
print(f"episodes 1991-2010 : {len(ep)} ; corrige 1991-2010 : {len(ref)} vagues")

essais, tops = [], []
for t_ref, (t_gold, _, _) in E.TYPES.items():
    r = ref[ref["type"] == t_ref]
    print(f"\n=== {t_gold} : {len(r)} vagues officielles en 1991-2010 ===")
    meilleur = None
    for k in K:
        for rayon in RAYONS:
            for mv in MIN_VOISINS:
                ev = E.evenements_dbscan(ep, t_gold, k, rayon, mv)
                tr = E.compter_trouves(ev.nlargest(10, "score"), r)
                print(f"K {k:>3} rayon {rayon:>3} voisins {mv:>2} : {len(ev):>4} evenements ; "
                      f"top 10 -> {len(tr)}/{len(r)} {tr}")
                essais.append({"type": t_gold, "k_km_par_jour": k, "rayon_km": rayon,
                               "min_voisins": mv, "nb_evenements": len(ev), "trouvees": len(tr),
                               "sur": len(r), "id_trouvees": " ".join(tr)})
                if meilleur is None or len(tr) > meilleur[1]:
                    meilleur = ((k, rayon, mv), len(tr), ev)
    (k, rayon, mv), n, ev = meilleur
    top = ev.nlargest(10, "score").assign(k_km_par_jour=k, rayon_km=rayon, min_voisins=mv)
    print(f"--> retenu : K {k}, rayon {rayon} km, {mv} voisins ({n}/{len(r)}) ; top 10 :")
    print(ev.nlargest(10, "score").to_string(index=False))
    tops.append(top)
E.sauver(pd.DataFrame(essais), "reglage_dbscan")
E.sauver(pd.concat(tops, ignore_index=True), "reglage_dbscan_top10")
