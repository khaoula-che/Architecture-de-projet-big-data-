"""
regler_baseline.py - IA-2 : choix du seuil de la baseline.
Regle 4 du protocole : on regarde UNIQUEMENT 1991-2010. Rien n'est ecrit dans le Gold.
Resultats enregistres dans ia/resultats/ (reglage_baseline.csv et reglage_baseline_top10.csv).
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

SEUILS = [2, 5, 10, 15, 20, 30, 40]   # en cas d'egalite : le plus petit (PROTOCOLE.md)

spark = creer_spark()
ep, actives = E.charger(spark, table_gold, TABLE_SILVER)
spark.stop()
ref = E.dans_periode(E.charger_reference(), E.REGLAGE)
print(f"episodes charges : {len(ep)} ; corrige 1991-2010 : {len(ref)} vagues")

essais, tops = [], []
for t_ref, (t_gold, _, _) in E.TYPES.items():
    r = ref[ref["type"] == t_ref]
    print(f"\n=== {t_gold} : {len(r)} vagues officielles en 1991-2010 ===")
    meilleur = None
    for s in SEUILS:
        ev = E.dans_periode(E.evenements_baseline(ep, actives, t_gold, s), E.REGLAGE)
        tr = E.compter_trouves(ev.nlargest(10, "score"), r)
        print(f"seuil {s:>2} % : {len(ev):>4} evenements ; top 10 -> {len(tr)}/{len(r)} trouvees {tr}")
        essais.append({"type": t_gold, "seuil_pct": s, "nb_evenements": len(ev),
                       "trouvees": len(tr), "sur": len(r), "id_trouvees": " ".join(tr)})
        if meilleur is None or len(tr) > meilleur[1]:
            meilleur = (s, len(tr), ev)
    top = meilleur[2].nlargest(10, "score").assign(seuil_pct=meilleur[0])
    print(f"--> retenu : seuil {meilleur[0]} % ; top 10 :")
    print(top.drop(columns="seuil_pct").to_string(index=False))
    tops.append(top)
E.sauver(pd.DataFrame(essais), "reglage_baseline")
E.sauver(pd.concat(tops, ignore_index=True), "reglage_baseline_top10")
