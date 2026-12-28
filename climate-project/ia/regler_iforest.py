"""
regler_iforest.py - IA-3 : note d'exceptionnalite (Isolation Forest) sur 1991-2010.
Evenements = DBSCAN avec les reglages retenus (REGLAGE_DBSCAN). Isolation Forest apprend
sur ces evenements de 1991-2010 et les note ; on compare son top 10 au classement simple
(stations x duree). Reglages d'Isolation Forest fixes a l'avance (pas de recherche).
Rien n'est ecrit dans le Gold. Resultats : ia/resultats/reglage_iforest*.csv.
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

spark = creer_spark()
ep, _ = E.charger(spark, table_gold, TABLE_SILVER)
spark.stop()
ep = E.dans_periode(ep, E.REGLAGE, col="date_debut")      # on ne voit pas 2011-2022
ref = E.dans_periode(E.charger_reference(), E.REGLAGE)
print(f"episodes 1991-2010 : {len(ep)} ; corrige 1991-2010 : {len(ref)} vagues")

bilan, tops = [], []
for t_ref, (t_gold, _, _) in E.TYPES.items():
    r = ref[ref["type"] == t_ref]
    k, rayon, mv = E.REGLAGE_DBSCAN[t_gold]
    ev = E.evenements_dbscan(ep, t_gold, k, rayon, mv)
    ev = E.noter_isolation_forest(ev, ev)
    simple = E.compter_trouves(ev.nlargest(10, "score"), r)
    note = E.compter_trouves(ev.nlargest(10, "note_if"), r)
    print(f"\n=== {t_gold} : {len(ev)} evenements DBSCAN, {len(r)} vagues officielles ===")
    print(f"classement simple (stations x duree) : top 10 -> {len(simple)}/{len(r)} {simple}")
    print(f"note Isolation Forest               : top 10 -> {len(note)}/{len(r)} {note}")
    top = ev.nlargest(10, "note_if")
    print(top[["debut", "fin", "duree_jours", "nb_stations", "intensite", "etendue_km",
               "score", "note_if"]].to_string(index=False))
    bilan.append({"type": t_gold, "nb_evenements": len(ev), "sur": len(r),
                  "trouvees_simple": len(simple), "trouvees_iforest": len(note),
                  "id_simple": " ".join(simple), "id_iforest": " ".join(note)})
    tops.append(top)
E.sauver(pd.DataFrame(bilan), "reglage_iforest")
E.sauver(pd.concat(tops, ignore_index=True), "reglage_iforest_top10")
