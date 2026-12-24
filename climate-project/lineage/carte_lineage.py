"""
carte_lineage.py - Carte de la tracabilite (D41) a partir des evenements OpenLineage.

Chaque programme Spark (load_bronze, build_silver, build_gold, ...) ecrit ses evenements dans
data/_meta/lineage/evenements.jsonl. Ce script les relit et affiche, pour chaque programme,
les tables lues et les tables ecrites, puis la chaine complete deduite de ces liens.

Usage (depuis la racine du depot) :
  python3 climate-project/lineage/carte_lineage.py
"""
import json
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from lakehouse import FICHIER_LINEAGE  # noqa: E402

ORDRE = ["load_bronze", "build_silver", "entretenir_silver", "build_gold"]


def nom_court(ds):
    """Chemin complet -> nom lisible : la partie apres /data/ (ex. bronze/v2_journaliere)."""
    n = ds["name"].rstrip("/")
    if "/data/" in n:
        n = n.split("/data/", 1)[1]
    if n.startswith("raw/"):                       # raw/<endpoint>/<batch>/<page>.json -> raw/<endpoint>
        n = "/".join(n.split("/")[:2])
    return n.replace("iceberg/silver/", "silver/").replace("iceberg/", "")


def main():
    if not FICHIER_LINEAGE.exists():
        print(f"Aucun evenement : {FICHIER_LINEAGE} absent (OpenLineage desactive ou chaine pas lancee)")
        sys.exit(1)
    lit, ecrit, n_evt = defaultdict(set), defaultdict(set), defaultdict(int)
    liens = set()                                  # (entree, programme, sortie), etape par etape
    total = 0
    for ligne in FICHIER_LINEAGE.read_text(encoding="utf-8").splitlines():
        if not ligne.strip():
            continue
        e = json.loads(ligne)
        total += 1
        if e.get("eventType") != "COMPLETE":
            continue
        prog = e["job"]["name"].split(".", 1)[0]
        n_evt[prog] += 1
        ent = {nom_court(d) for d in e.get("inputs", [])}
        sor = {nom_court(d) for d in e.get("outputs", [])}
        lit[prog] |= ent
        ecrit[prog] |= sor
        liens |= {(i, prog, o) for i in ent - sor for o in sor}
    progs = sorted(n_evt, key=lambda p: (ORDRE.index(p) if p in ORDRE else 99, p))
    print(f"{total} evenement(s) lus dans {FICHIER_LINEAGE}\n")
    for p in progs:
        print(f"== {p}  ({n_evt[p]} etape(s) terminees)")
        print(f"   lit   : {', '.join(sorted(lit[p] - ecrit[p])) or '-'}")
        print(f"   ecrit : {', '.join(sorted(ecrit[p])) or '-'}")
    print("\nChaine deduite, etape par etape (table -> programme -> table) :")
    rang = {p: k for k, p in enumerate(progs)}
    for i, p, o in sorted(liens, key=lambda l: (rang[l[1]], l[2], l[0])):
        print(f"   {i:<28} --{p}--> {o}")


if __name__ == "__main__":
    main()
