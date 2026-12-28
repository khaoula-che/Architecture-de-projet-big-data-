"""
examen.py - IA-4 : l'examen sur 2011-2022, lance UNE SEULE FOIS (PROTOCOLE.md, regles 4 et 5).
Tous les reglages viennent de evenements.py (REGLAGE_BASELINE, REGLAGE_DBSCAN, Isolation Forest
fixe) : rien n'est choisi ici. Isolation Forest apprend sur les evenements DBSCAN de 1991-2010,
puis note ceux de 2011-2022. Trois lignes : baseline ; chaine IA officielle (DBSCAN + Isolation
Forest, verdict) ; DBSCAN + classement simple (information). Rien n'est ecrit dans le Gold.
Resultats : ia/resultats/examen.csv et examen_top10.csv.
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

CHAINES = [("baseline", "Baseline (regle par date, stations x duree)"),
           ("ia_dbscan_iforest", "IA officielle (DBSCAN + Isolation Forest)"),
           ("info_dbscan_simple", "Information (DBSCAN + stations x duree)")]

spark = creer_spark()
ep, actives = E.charger(spark, table_gold, TABLE_SILVER)
spark.stop()
ref = E.dans_periode(E.charger_reference(), E.TEST)
ep_reglage = E.dans_periode(ep, E.REGLAGE, col="date_debut")
ep_test = E.dans_periode(ep, E.TEST, col="date_debut")
print(f"episodes 1991-2010 : {len(ep_reglage)} ; 2011-2022 : {len(ep_test)} ; "
      f"corrige 2011-2022 : {len(ref)} vagues")

lignes, tops, score = [], [], {}
for t_ref, (t_gold, _, _) in E.TYPES.items():
    r = ref[ref["type"] == t_ref]
    base = E.dans_periode(E.evenements_baseline(ep, actives, t_gold, E.REGLAGE_BASELINE[t_gold]), E.TEST)
    k, rayon, mv = E.REGLAGE_DBSCAN[t_gold]
    ev_reglage = E.evenements_dbscan(ep_reglage, t_gold, k, rayon, mv)
    ev_test = E.noter_isolation_forest(ev_reglage, E.evenements_dbscan(ep_test, t_gold, k, rayon, mv))
    classements = {"baseline": base.nlargest(10, "score"),
                   "ia_dbscan_iforest": ev_test.nlargest(10, "note_if"),
                   "info_dbscan_simple": ev_test.nlargest(10, "score")}
    print(f"\n=== {t_gold} : {len(r)} vagues officielles en 2011-2022 ===")
    for nom, titre in CHAINES:
        top = classements[nom]
        tr = E.compter_trouves(top, r)
        score[(t_gold, nom)] = len(tr)
        print(f"{titre:<45} : top 10 -> {len(tr)}/{len(r)} {tr}")
        lignes.append({"type": t_gold, "chaine": nom, "nb_evenements": len(base if nom == "baseline" else ev_test),
                       "trouvees": len(tr), "sur": len(r), "id_trouvees": " ".join(tr)})
        tops.append(top.assign(chaine=nom))
    for nom, titre in CHAINES:
        cols = ["debut", "fin", "duree_jours", "nb_stations", "score"] + (["note_if"] if nom != "baseline" else [])
        print(f"\n--- top 10 : {titre} ---")
        print(classements[nom][cols].to_string(index=False))

ia, base = score[("canicule", "ia_dbscan_iforest")], score[("canicule", "baseline")]
verdict = "L'IA GAGNE" if ia > base else ("EGALITE" if ia == base else "L'IA PERD")
print(f"\n=== VERDICT (regle 5, canicules 2011-2022) : IA {ia}/15, baseline {base}/15 -> {verdict} ===")
print(f"Froid (indication) : IA {score[('vague_froid', 'ia_dbscan_iforest')]}/2, "
      f"baseline {score[('vague_froid', 'baseline')]}/2 ; "
      f"information DBSCAN + stations x duree : canicule {score[('canicule', 'info_dbscan_simple')]}/15, "
      f"froid {score[('vague_froid', 'info_dbscan_simple')]}/2")
E.sauver(pd.DataFrame(lignes).assign(verdict_canicule=verdict), "examen")
E.sauver(pd.concat(tops, ignore_index=True), "examen_top10")
