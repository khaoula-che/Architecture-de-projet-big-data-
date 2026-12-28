"""
agent.py - Agent IA (Mistral) qui repond en francais aux questions sur le Gold.

Fonctionnement (boucle d'agent avec outils, « function calling ») :
  1. on envoie la question et la liste des outils (outils.py) a Mistral ;
  2. si Mistral demande un outil, notre code le lance sur le Gold et lui renvoie le resultat ;
  3. on recommence jusqu'a ce que Mistral reponde par un texte (au plus MAX_TOURS fois).

Cle : MISTRAL_API_KEY, dans le fichier .env a la racine du depot (ignore par Git) ou en
variable d'environnement ; jamais dans le code (regle de l'equipe).
Modele : MISTRAL_MODELE (defaut mistral-large-latest).

Ce n'est PAS l'IA evaluee du projet (DBSCAN + Isolation Forest, branche ia) :
c'est une interface pour interroger le Gold en langage naturel.
"""
import json
import os
from pathlib import Path

from mistralai.client import Mistral

from outils import OUTILS, executer

MODELE = os.environ.get("MISTRAL_MODELE", "mistral-large-latest")
MAX_TOURS = 6

SYSTEME = """Tu es l'assistant du projet « Observation des extrêmes climatiques en France ».
Tu réponds en français, brièvement, aux questions sur les canicules et les vagues de froid
détectées dans 2 888 stations Météo-France de métropole et de Corse, de 1991 à 2022.

Règles :
- Tout chiffre de ta réponse doit venir d'un outil. Si les outils ne permettent pas de répondre, dis-le.
- Méthode A par défaut (seuils fixes : canicule = tx >= 35 °C, froid = tn <= -5 °C, au moins 3 jours).
  Utilise la méthode B (seuils propres à chaque station) seulement si on parle d'anomalie locale
  ou si on la demande, et précise toujours quelle méthode tu as utilisée.
- Un épisode est compté par station : une même vague de chaleur nationale donne un épisode
  dans chaque station touchée.
- Signale si un épisode contient des valeurs SUSPECT (contient_suspect = True)."""


FICHIER_ENV = Path(__file__).resolve().parents[2] / ".env"   # racine du depot, ignore par Git


def lire_env(fichier=FICHIER_ENV):
    """Charge les lignes CLE=valeur du fichier .env (une variable deja definie n'est pas remplacee)."""
    if not fichier.exists():
        return
    for ligne in fichier.read_text(encoding="utf-8").splitlines():
        ligne = ligne.strip()
        if ligne and not ligne.startswith("#") and "=" in ligne:
            cle, valeur = ligne.split("=", 1)
            os.environ.setdefault(cle.strip(), valeur.strip().strip('"').strip("'"))


def creer_client():
    lire_env()
    cle = os.environ.get("MISTRAL_API_KEY")
    return Mistral(api_key=cle) if cle else None


def _texte(contenu):
    """Le contenu d'un message Mistral peut etre un texte ou une liste de morceaux."""
    if isinstance(contenu, str) or contenu is None:
        return contenu or ""
    return "".join(getattr(m, "text", "") or "" for m in contenu)


def repondre(client, episodes, historique, question, modele=MODELE):
    """Renvoie (reponse, outils_utilises). historique = [{"role": ..., "content": ...}, ...]."""
    messages = [{"role": "system", "content": SYSTEME}, *historique,
                {"role": "user", "content": question}]
    utilises = []
    for _ in range(MAX_TOURS):
        res = client.chat.complete(model=modele, messages=messages, tools=OUTILS, tool_choice="auto")
        msg = res.choices[0].message
        if not msg.tool_calls:
            return _texte(msg.content), utilises

        messages.append({"role": "assistant", "content": _texte(msg.content),
                         "tool_calls": [{"id": tc.id, "type": "function",
                                         "function": {"name": tc.function.name,
                                                      "arguments": tc.function.arguments}}
                                        for tc in msg.tool_calls]})
        for tc in msg.tool_calls:
            args = tc.function.arguments
            try:
                args = json.loads(args) if isinstance(args, str) else dict(args or {})
            except json.JSONDecodeError:
                args = None
            resultat = (executer(episodes, tc.function.name, args) if args is not None
                        else json.dumps({"erreur": "arguments illisibles (JSON invalide)"}))
            utilises.append({"outil": tc.function.name, "arguments": args})
            messages.append({"role": "tool", "name": tc.function.name,
                             "content": resultat, "tool_call_id": tc.id})
    return "Je n'ai pas réussi à répondre en assez peu d'étapes : reformulez la question.", utilises
