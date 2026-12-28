import argparse
import itertools
import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from chaines import baseline, chaine_ia, preparer  # noqa: E402

IA = Path(__file__).resolve().parent
PROJET = IA.parent
EPISODES = PROJET / "data" / "ia" / "episodes_a.parquet"
REFERENCE = IA / "reference_evenements.csv"
SORTIES = PROJET / "data" / "ia"

REGLAGE = (1991, 2010)
TEST = (2011, 2022)
TOP = 10    # regle 2 : top 10 de chaque chaine
TYPES = ["canicule", "vague_froid"]

# Grilles de reglage. Le seuil de la baseline est une PART des stations, pour que la meme
# grille marche sur le perimetre test (10 stations) et sur le complet (2 888 stations).
GRILLE_BASELINE = {"part_stations": [0.02, 0.05, 0.10, 0.15, 0.20, 0.30, 0.40]}
GRILLE_IA = {"jours": [2, 3, 5, 7], "km": [100, 200, 300, 500], "min_stations": [2, 3, 5, 10]}


def retrouvees(evenements, reference):
    """Nombre de vagues officielles qui ont au moins 1 jour en commun avec un des evenements.
    Une vague officielle ne compte qu'une fois, meme si plusieurs evenements la touchent."""
    n = 0
    for v in reference.itertuples():
        if ((evenements["debut"] <= v.date_fin) & (evenements["fin"] >= v.date_debut)).any():
            n += 1
    return n


def dans(df, periode, colonne):
    # to_datetime : un tableau vide (aucun evenement pour ce reglage) n'a pas le type date
    return df[pd.to_datetime(df[colonne]).dt.year.between(*periode)]


def noter(classement, reference, periode):
    """Vagues officielles de la periode retrouvees dans le top 10 de la periode."""
    top = dans(classement, periode, "debut").head(TOP)
    ref = dans(reference, periode, "date_debut")
    return retrouvees(top, ref), len(ref)


def lancer(chaine, ep, reglage, nb_stations):
    if chaine == "baseline":
        return baseline(ep, seuil=max(2, round(reglage["part_stations"] * nb_stations)))
    return chaine_ia(ep, reglage["jours"], reglage["km"], reglage["min_stations"],
                     fin_apprentissage=REGLAGE[1])


def grille(chaine):
    g = GRILLE_BASELINE if chaine == "baseline" else GRILLE_IA
    return [dict(zip(g, valeurs)) for valeurs in itertools.product(*g.values())]


def evaluer(chaine, episodes, reference, reglage, periode):
    """Score d'un reglage sur une periode : vagues retrouvees, par type."""
    nb_stations = episodes["station_id"].nunique()
    res = {}
    for t in TYPES:
        classement = lancer(chaine, preparer(episodes, t), reglage, nb_stations)
        res[t] = noter(classement, reference[reference["type"] == t], periode)
    return res


def regler(chaine, episodes, reference):
    """Meme regle pour les deux chaines (regle 4) : sur 1991-2010 seulement, on garde le reglage
    qui retrouve le plus de canicules, puis (egalite) le plus de froids, puis le premier de la grille."""
    essais = []
    for reglage in grille(chaine):
        r = evaluer(chaine, episodes, reference, reglage, REGLAGE)
        essais.append({"reglage": reglage, "canicule": r["canicule"][0],
                       "vague_froid": r["vague_froid"][0]})
    meilleur = max(essais, key=lambda e: (e["canicule"], e["vague_froid"]))   # max garde le premier
    return meilleur, essais

def lire_entrees(fichier_episodes=EPISODES, fichier_reference=REFERENCE):
    for f, aide in [(fichier_episodes, "python3 climate-project/ia/extraire_episodes.py (apres la chaine)"),
                    (fichier_reference, "le corrige du protocole (git add -f, *.csv est ignore par Git)")]:
        if not Path(f).exists():
            sys.exit(f"Fichier manquant : {f}\n  -> {aide}")
    episodes = pd.read_parquet(fichier_episodes)
    if "methode" in episodes.columns:
        episodes = episodes[episodes["methode"] == "A_seuils_fixes"]
    # Le corrige fige nomme ses dates debut / fin ; le reste du code utilise date_debut / date_fin
    reference = pd.read_csv(fichier_reference).rename(columns={"debut": "date_debut", "fin": "date_fin"})
    manque = {"type", "date_debut", "date_fin"} - set(reference.columns)
    if manque:
        sys.exit(f"Colonnes absentes du corrige : {sorted(manque)}")
    reference["type"] = reference["type"].replace({"froid": "vague_froid"})   # meme nom que dans le Gold
    inconnus = set(reference["type"]) - set(TYPES)
    if inconnus:
        sys.exit(f"Types inconnus dans le corrige : {sorted(inconnus)}")
    reference["date_debut"] = pd.to_datetime(reference["date_debut"])
    reference["date_fin"] = pd.to_datetime(reference["date_fin"])
    return episodes, reference


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    etape = p.add_mutually_exclusive_group(required=True)
    etape.add_argument("--reglage", action="store_true", help="regler les deux chaines sur 1991-2010")
    etape.add_argument("--test", action="store_true", help="test unique sur 2011-2022")
    p.add_argument("--forcer", action="store_true", help="refaire le test (a justifier dans le dossier)")
    p.add_argument("--episodes", default=EPISODES, type=Path)
    p.add_argument("--reference", default=REFERENCE, type=Path)
    p.add_argument("--sorties", default=SORTIES, type=Path)
    a = p.parse_args()

    episodes, reference = lire_entrees(a.episodes, a.reference)
    a.sorties.mkdir(parents=True, exist_ok=True)
    fichier_reglages = a.sorties / "reglages.json"
    print(f"{len(episodes)} episodes (methode A), {episodes['station_id'].nunique()} stations ; "
          f"corrige : {len(reference)} vagues officielles")

    if a.reglage:
        sortie = {}
        for chaine in ["baseline", "ia"]:
            meilleur, essais = regler(chaine, episodes, reference)
            ref = {t: len(dans(reference[reference["type"] == t], REGLAGE, "date_debut")) for t in TYPES}
            print(f"\n[{chaine}] {len(essais)} reglages essayes sur {REGLAGE[0]}-{REGLAGE[1]}")
            print(f"  retenu : {meilleur['reglage']}")
            print(f"  canicules retrouvees dans le top {TOP} : {meilleur['canicule']}/{ref['canicule']}"
                  f" ; froids : {meilleur['vague_froid']}/{ref['vague_froid']}")
            sortie[chaine] = {"reglage": meilleur["reglage"], "score_reglage": meilleur, "essais": essais}
        fichier_reglages.write_text(json.dumps(sortie, indent=2, ensure_ascii=False), encoding="utf-8")
        print(f"\nReglages figes dans {fichier_reglages}. Etape suivante (une seule fois) : --test")
        return

    # --test
    fichier_test = a.sorties / "resultat_test.json"
    if fichier_test.exists() and not a.forcer:
        sys.exit(f"Le test a deja ete fait ({fichier_test}). Regle 4 du protocole : on ne le refait pas.\n"
                 "  (--forcer existe, mais toute nouvelle execution doit etre justifiee dans le dossier)")
    if not fichier_reglages.exists():
        sys.exit("Pas de reglages : lancer d'abord --reglage")
    reglages = json.loads(fichier_reglages.read_text(encoding="utf-8"))

    resultat = {}
    for chaine in ["baseline", "ia"]:
        r = evaluer(chaine, episodes, reference, reglages[chaine]["reglage"], TEST)
        resultat[chaine] = {t: {"retrouvees": r[t][0], "sur": r[t][1]} for t in TYPES}
    b, i = resultat["baseline"]["canicule"], resultat["ia"]["canicule"]
    verdict = ("L'IA GAGNE" if i["retrouvees"] > b["retrouvees"]
               else "EGALITE" if i["retrouvees"] == b["retrouvees"] else "L'IA PERD")
    resultat["verdict"] = verdict
    resultat["reglages"] = {c: reglages[c]["reglage"] for c in ["baseline", "ia"]}

    print(f"\nTest {TEST[0]}-{TEST[1]}, top {TOP} de chaque chaine :")
    for c in ["baseline", "ia"]:
        rc, rf = resultat[c]["canicule"], resultat[c]["vague_froid"]
        print(f"  {c:<9} canicules {rc['retrouvees']}/{rc['sur']}   (froid, indicatif : {rf['retrouvees']}/{rf['sur']})")
    print(f"\nVerdict (regle 5) : {verdict}")
    fichier_test.write_text(json.dumps(resultat, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"Resultat ecrit dans {fichier_test}")


if __name__ == "__main__":
    main()
