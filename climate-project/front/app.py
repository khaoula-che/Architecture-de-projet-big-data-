"""
app.py - Front du projet : rayures des annees, carte, palmares et agent IA « Vigie » (Mistral).

Usage (depuis la racine du depot, pour que le theme .streamlit/config.toml soit lu) :
  python3 climate-project/front/exporter_gold.py     # une fois, apres la chaine
  streamlit run climate-project/front/app.py
"""
import os
import sys
from pathlib import Path

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent))
from agent import creer_client, repondre  # noqa: E402
from outils import METHODES  # noqa: E402

# FRONT_EPISODES : autre fichier (utile pour essayer le front avec des donnees fabriquees)
FICHIER = Path(os.environ.get("FRONT_EPISODES",
                              Path(__file__).resolve().parent.parent / "data" / "front" / "episodes.parquet"))
DEMO = Path(__file__).resolve().parent / "episodes_demo.parquet"   # 400 episodes FABRIQUES

# Deux ambiances : chaleur (canicule) et glace (vague de froid)
AMBIANCE = {
    "canicule": {"nom": "Canicules", "mot": "chaleur", "accent": "#ff6b35", "mesure": "Tx max",
                 "rampe": ["#2a1d16", "#7a2e1a", "#c1121f", "#ff6b35", "#ffd166"],
                 "rgb": [255, 107, 53]},
    "vague_froid": {"nom": "Vagues de froid", "mot": "froid", "accent": "#5cc8ff", "mesure": "Tn min",
                    "rampe": ["#151c24", "#1b3a5c", "#2f6fa3", "#5cc8ff", "#e0f4ff"],
                    "rgb": [92, 200, 255]},
}

st.set_page_config(page_title="Extrêmes · France 1991–2022", page_icon=":material/device_thermostat:",
                   layout="wide")


@st.cache_data
def charger(chemin):
    return pd.read_parquet(chemin)


if not FICHIER.exists():
    if "FRONT_EPISODES" in os.environ or not DEMO.exists():
        st.error(f"Fichier introuvable : `{FICHIER}`. Lancez d'abord la chaîne puis "
                 "`python3 climate-project/front/exporter_gold.py`.", icon=":material/error:")
        st.stop()
    st.warning("**Données de démonstration** (400 épisodes fabriqués, chiffres faux) : le vrai fichier "
               "`climate-project/data/front/episodes.parquet` est absent. Pour les vrais chiffres, lancez "
               "la chaîne puis `python3 climate-project/front/exporter_gold.py`.", icon=":material/warning:")
    FICHIER = DEMO

episodes = charger(FICHIER)
a_min, a_max = int(episodes["annee"].min()), int(episodes["annee"].max())

# ---------- Barre de gauche : les reglages ----------
with st.sidebar:
    st.markdown("#### :material/tune: Réglages")
    type_ep = st.segmented_control("Phénomène", list(AMBIANCE), default="canicule", required=True,
                                   format_func=lambda t: AMBIANCE[t]["nom"])
    methode = st.segmented_control(
        "Méthode de détection", ["A", "B"], default="A", required=True,
        format_func=lambda m: "Seuils fixes" if m == "A" else "Seuils locaux",
        help="Seuils fixes (A) : tx ≥ 35 °C ou tn ≤ −5 °C partout, 3 jours : un danger absolu.  \n"
             "Seuils locaux (B) : 95e / 5e percentile propre à chaque station : une anomalie pour l'endroit.")
    annees = st.slider("Période", a_min, a_max, (a_min, a_max))
    st.caption("Source : produit Gold du projet (lakehouse Bronze · Silver · Gold), "
               "API climato, 2 888 stations Météo-France.")

amb = AMBIANCE[type_ep]
tout = episodes[(episodes["methode"] == METHODES[methode]) & (episodes["type"] == type_ep)]
vue = tout[tout["annee"].between(*annees)]

# ---------- En-tete : titre + rayures des annees ----------
st.title(f"Trente-deux ans de {amb['mot']} extrême")
st.markdown(f":gray[Chaque rayure est une année. Plus elle est vive, plus les stations françaises ont "
            f"connu d'épisodes de **{amb['nom'].lower()}** cette année-là.]")

par_annee = (tout.groupby("annee").size().reindex(range(a_min, a_max + 1), fill_value=0)
                 .rename("episodes").reset_index())
rayures = (alt.Chart(par_annee)
           .mark_rect(stroke=None)
           .encode(x=alt.X("annee:O", axis=alt.Axis(title=None, labelAngle=0, ticks=False, domain=False,
                                                    labelExpr="datum.value % 5 == 0 ? datum.value : ''")),
                   color=alt.Color("episodes:Q", legend=None, scale=alt.Scale(range=amb["rampe"])),
                   tooltip=[alt.Tooltip("annee:O", title="Année"),
                            alt.Tooltip("episodes:Q", title="Épisodes")])
           .properties(height=110))
st.altair_chart(rayures, width="stretch")

# ---------- Chiffres cles ----------
pire = vue.sort_values("intensite", ascending=(type_ep == "vague_froid")).head(1)
k1, k2, k3, k4 = st.columns(4)
k1.metric("Épisodes", f"{len(vue):,}".replace(",", " "), border=True,
          height="stretch",
          chart_data=par_annee[par_annee["annee"].between(*annees)]["episodes"], chart_type="bar")
k2.metric("Stations touchées", vue["station_id"].nunique(), border=True, height="stretch")
k3.metric("Jours sous tension", f"{int(vue['duree_jours'].sum()):,}".replace(",", " "), border=True,
          height="stretch")
if len(pire):
    p = pire.iloc[0]
    k4.metric(f"Record · {amb['mesure']}", f"{p['intensite']:.1f} °C", border=True, height="stretch",
              delta=f"{p['nom_station'].title()} · {pd.Timestamp(p['date_debut']):%d/%m/%Y}",
              delta_color="off", delta_arrow="off")
else:
    k4.metric(f"Record · {amb['mesure']}", "—", border=True, height="stretch")

carte, palmares, vigie = st.tabs([":material/public: Carte", ":material/military_tech: Palmarès",
                                  ":material/radar: Vigie, l'agent IA"])

# ---------- Onglet 1 : carte sombre ----------
with carte:
    stations = (vue.groupby(["station_id", "nom_station", "departement", "latitude", "longitude"])
                   .agg(nb=("episode_id", "count"), jours=("duree_jours", "sum")).reset_index())
    if stations.empty:
        st.info("Aucun épisode sur cette période.", icon=":material/info:")
    else:
        stations["rayon"] = 5000 + 20000 * (stations["nb"] / stations["nb"].max()) ** 0.5   # en metres
        stations["nom"] = stations["nom_station"].str.title()
        couche = pdk.Layer("ScatterplotLayer", stations, get_position=["longitude", "latitude"],
                           get_radius="rayon", radius_min_pixels=3, radius_max_pixels=22, get_fill_color=amb["rgb"] + [170],
                           get_line_color=[255, 255, 255, 90], line_width_min_pixels=1,
                           stroked=True, pickable=True)
        st.pydeck_chart(pdk.Deck(
            layers=[couche], map_provider="carto", map_style=pdk.map_styles.CARTO_DARK,
            initial_view_state=pdk.ViewState(latitude=46.4, longitude=2.6, zoom=4.7, pitch=0),
            tooltip={"html": "<b>{nom}</b> ({departement})<br/>{nb} épisodes · {jours} jours",
                     "style": {"backgroundColor": "#1e1b17", "color": "#ece6dc"}}),
            height=560)
        st.caption("Un cercle par station : plus il est large, plus la station a connu d'épisodes.")

# ---------- Onglet 2 : palmares ----------
with palmares:
    gauche, droite = st.columns([3, 2], gap="large")
    with gauche:
        st.subheader("Les dix épisodes les plus intenses")
        top = vue.sort_values("intensite", ascending=(type_ep == "vague_froid")).head(10).copy()
        top.insert(0, "rang", range(1, len(top) + 1))
        top["station"] = top["nom_station"].str.title() + " (" + top["departement"].astype(str) + ")"
        borne = (float(vue["intensite"].min()), float(vue["intensite"].max())) if len(vue) else (0.0, 1.0)
        st.dataframe(
            top[["rang", "station", "date_debut", "duree_jours", "intensite", "contient_suspect"]],
            hide_index=True, width="stretch",
            column_config={
                "rang": st.column_config.NumberColumn("#", format="%d", width="small"),
                "station": "Station",
                "date_debut": st.column_config.DateColumn("Début", format="DD/MM/YYYY"),
                "duree_jours": st.column_config.NumberColumn("Durée", format="%d j"),
                "intensite": st.column_config.ProgressColumn(
                    amb["mesure"], format="%.1f °C", min_value=borne[0], max_value=borne[1]),
                "contient_suspect": st.column_config.CheckboxColumn("Suspect", help="Valeur SUSPECT utilisée"),
            })
    with droite:
        st.subheader("Où ça frappe le plus")
        par_dep = (vue.groupby("departement").size().rename("episodes").reset_index()
                      .sort_values("episodes", ascending=False).head(12))
        barres = (alt.Chart(par_dep).mark_bar(color=amb["accent"], cornerRadiusEnd=2)
                  .encode(x=alt.X("episodes:Q", title=None),
                          y=alt.Y("departement:N", sort="-x", title=None),
                          tooltip=[alt.Tooltip("departement:N", title="Département"),
                                   alt.Tooltip("episodes:Q", title="Épisodes")])
                  .properties(height=380))
        st.altair_chart(barres, width="stretch")

    with st.expander(f"Tous les épisodes de la sélection ({len(vue)})", icon=":material/table_rows:"):
        st.dataframe(vue.drop(columns=["latitude", "longitude", "episode_id"]), hide_index=True, width="stretch")

# ---------- Onglet 3 : Vigie, l'agent IA ----------
with vigie:
    client = creer_client()
    entete, _ = st.columns([3, 1])
    with entete:
        st.subheader("Vigie veille sur 32 ans d'archives")
        st.markdown(":gray[Posez une question en français. Vigie choisit ses outils, interroge le Gold, "
                    "puis répond avec les vrais chiffres, sans les inventer. Elle voit toutes les années "
                    "et les deux méthodes, pas seulement les réglages de gauche.]")
    if client is None:
        st.info("Vigie a besoin d'une clé Mistral : ajoutez `MISTRAL_API_KEY=...` dans le fichier `.env` "
                "à la racine du dépôt (clé sur console.mistral.ai).", icon=":material/key:")
    else:
        if "messages" not in st.session_state:
            st.session_state.messages = []
        AVATARS = {"user": ":material/person:", "assistant": ":material/radar:"}

        question = None
        if not st.session_state.messages:
            question = st.pills("Pour commencer", [
                "Quelles sont les 5 canicules les plus intenses depuis 2015 ?",
                "Combien de canicules par année entre 2000 et 2022 ?",
                "Quels départements ont le plus de vagues de froid ?",
            ], label_visibility="collapsed")

        for m in st.session_state.messages:
            with st.chat_message(m["role"], avatar=AVATARS[m["role"]]):
                st.markdown(m["content"])

        saisie = st.chat_input("Demandez à Vigie…", submit_mode="disable")
        question = saisie or question
        if question:
            with st.chat_message("user", avatar=AVATARS["user"]):
                st.markdown(question)
            with st.chat_message("assistant", avatar=AVATARS["assistant"]):
                with st.spinner("Vigie fouille le Gold…"):
                    try:
                        reponse, utilises = repondre(client, episodes, st.session_state.messages, question)
                    except Exception as e:  # erreur reseau, cle invalide, abonnement, quota...
                        texte = str(e)
                        if "402" in texte or "billing" in texte:
                            reponse = ("**Le compte Mistral n'a pas d'abonnement API actif.** Sur console.mistral.ai, "
                                       "section *Billing*, activez l'offre gratuite *Experiment* (ou ajoutez un "
                                       "moyen de paiement), puis reposez la question.")
                        elif "403" in texte or "tier_not_allowed" in texte:
                            reponse = ("**Ce modèle n'est pas inclus dans votre abonnement Mistral.** Ajoutez "
                                       "`MISTRAL_MODELE=mistral-small-latest` dans le fichier `.env`, puis relancez la page.")
                        elif "401" in texte:
                            reponse = "**Clé Mistral refusée.** Vérifiez `MISTRAL_API_KEY` dans le fichier `.env`."
                        else:
                            reponse = f"Mistral a refusé la demande : {texte}"
                        utilises = []
                st.markdown(reponse)
                if utilises:
                    with st.expander("Comment Vigie a trouvé", icon=":material/manage_search:"):
                        st.json(utilises)
            st.session_state.messages += [{"role": "user", "content": question},
                                          {"role": "assistant", "content": reponse}]
