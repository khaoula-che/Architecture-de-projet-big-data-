"""
outils.py - Les questions que l'agent IA a le droit de poser au Gold.

L'agent (Mistral) ne voit JAMAIS les donnees en entier et n'ecrit pas de code : il choisit
un de ces outils et ses parametres, notre code fait le calcul avec pandas et lui renvoie
un petit resultat. Les chiffres de la reponse viennent donc du Gold, pas de l'imagination du modele.
"""
import json

import pandas as pd

METHODES = {"A": "A_seuils_fixes", "B": "B_percentiles_station"}
TYPES = ["canicule", "vague_froid"]


def _filtrer(ep, type=None, methode=None, annee_min=None, annee_max=None, departement=None):
    if methode in METHODES:
        ep = ep[ep["methode"] == METHODES[methode]]
    if type:
        ep = ep[ep["type"] == type]
    if annee_min is not None:
        ep = ep[ep["annee"] >= int(annee_min)]
    if annee_max is not None:
        ep = ep[ep["annee"] <= int(annee_max)]
    if departement:
        ep = ep[ep["departement"].astype(str) == str(departement)]
    return ep


def chercher_episodes(ep, type=None, methode=None, annee_min=None, annee_max=None,
                      departement=None, tri="intensite", limite=10):
    """Liste d'episodes filtres et tries (les plus intenses, les plus longs ou les plus recents)."""
    ep = _filtrer(ep, type, methode, annee_min, annee_max, departement)
    limite = max(1, min(int(limite), 50))
    if tri == "duree":
        ep = ep.sort_values(["duree_jours", "intensite"], ascending=[False, False])
    elif tri == "date":
        ep = ep.sort_values("date_debut", ascending=False)
    else:
        # Intensite : tx la plus haute pour une canicule, tn la plus basse pour le froid
        ep = ep.sort_values("intensite", ascending=(type == "vague_froid"))
    cols = ["nom_station", "departement", "type", "date_debut", "date_fin",
            "duree_jours", "intensite", "contient_suspect"]
    return {"nb_episodes_trouves": int(len(ep)), "episodes": ep[cols].head(limite)}


def statistiques(ep, regrouper_par="annee", type=None, methode=None, annee_min=None,
                 annee_max=None, departement=None, limite=15):
    """Nombre d'episodes et de jours, regroupes par annee, departement ou station."""
    ep = _filtrer(ep, type, methode, annee_min, annee_max, departement)
    cle = {"annee": "annee", "departement": "departement", "station": "nom_station"}.get(regrouper_par, "annee")
    g = (ep.groupby(cle).agg(nb_episodes=("episode_id", "count"), nb_jours=("duree_jours", "sum"))
           .reset_index())
    g = g.sort_values(cle) if cle == "annee" else g.sort_values("nb_episodes", ascending=False)
    return {"nb_episodes_total": int(len(ep)), "groupes": g.head(max(1, min(int(limite), 40)))}


FONCTIONS = {"chercher_episodes": chercher_episodes, "statistiques": statistiques}

_FILTRES = {
    "type": {"type": "string", "enum": TYPES, "description": "canicule ou vague_froid ; omettre pour les deux"},
    "methode": {"type": "string", "enum": ["A", "B"],
                "description": "A = seuils fixes partout (tx >= 35 C, tn <= -5 C, 3 jours), danger absolu ; "
                               "B = seuils propres a chaque station, anomalie pour l'endroit. Omettre pour tout le catalogue hybride (D47), le choix par defaut."},
    "annee_min": {"type": "integer", "description": "premiere annee incluse (donnees de 1991 a 2022)"},
    "annee_max": {"type": "integer", "description": "derniere annee incluse"},
    "departement": {"type": "string", "description": "numero de departement, ex. '13' ou '2A'"},
}

# Description des outils au format attendu par l'API Mistral (function calling)
OUTILS = [
    {"type": "function", "function": {
        "name": "chercher_episodes",
        "description": "Liste des episodes extremes (canicules, vagues de froid) d'apres le Gold, "
                       "avec station, dates, duree et intensite (tx max ou tn min en degres C).",
        "parameters": {"type": "object", "properties": {
            **_FILTRES,
            "tri": {"type": "string", "enum": ["intensite", "duree", "date"]},
            "limite": {"type": "integer", "description": "nombre d'episodes a renvoyer (max 50)"},
        }}}},
    {"type": "function", "function": {
        "name": "statistiques",
        "description": "Compte les episodes et leurs jours, regroupes par annee, departement ou station.",
        "parameters": {"type": "object", "properties": {
            **_FILTRES,
            "regrouper_par": {"type": "string", "enum": ["annee", "departement", "station"]},
            "limite": {"type": "integer", "description": "nombre de groupes a renvoyer (max 40)"},
        }}}},
]


def executer(ep, nom, arguments):
    """Lance l'outil demande par l'agent et renvoie le resultat en texte JSON."""
    if nom not in FONCTIONS:
        return json.dumps({"erreur": f"outil inconnu : {nom}"})
    try:
        res = FONCTIONS[nom](ep, **arguments)
    except (TypeError, ValueError, KeyError) as e:
        return json.dumps({"erreur": f"parametres invalides : {e}"})
    sortie = {k: (v.astype(str).to_dict("records") if isinstance(v, pd.DataFrame) else v)
              for k, v in res.items()}
    return json.dumps(sortie, ensure_ascii=False)
