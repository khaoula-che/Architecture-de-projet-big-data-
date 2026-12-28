import numpy as np
import pandas as pd
from sklearn.cluster import DBSCAN
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

ALEA = 42 # graine fixe : memes resultats a chaque execution
KM_PAR_DEGRE = 111.0  # 111 km
COS_FRANCE = np.cos(np.radians(46.5))  #  76 km au milieu de la France


def preparer(episodes, type_ep):
    ep = episodes[episodes["type"] == type_ep].copy()
    ep["date_debut"] = pd.to_datetime(ep["date_debut"])
    ep["date_fin"] = pd.to_datetime(ep["date_fin"])
    return ep.reset_index(drop=True)


def _classer(ev):
    ev = ev.sort_values(["score", "debut"], ascending=[False, True]).reset_index(drop=True)
    ev["rang"] = np.arange(1, len(ev) + 1)
    return ev

def baseline(ep, seuil):
    """
    Regroupement par date : un jour compte s il y a au moins seuil stations en vague
    les jours qui comptent et qui se suivent forment un evenement
    """
    colonnes = ["debut", "fin", "nb_stations", "duree_jours", "score", "rang"]
    if ep.empty:
        return pd.DataFrame(columns=colonnes)

    jours = ep.assign(jour=[pd.date_range(d, f) for d, f in zip(ep["date_debut"], ep["date_fin"])])
    jours = jours.explode("jour")[["station_id", "jour"]]
    par_jour = jours.groupby("jour")["station_id"].nunique()
    retenus = par_jour[par_jour >= seuil].index.sort_values()
    if len(retenus) == 0:
        return pd.DataFrame(columns=colonnes)
    # groupe des qu il y a un trou d'au moins un jour
    groupe = (pd.Series(retenus).diff() != pd.Timedelta(days=1)).cumsum().to_numpy()
    lignes = []

    for g in np.unique(groupe):
        jours_g = retenus[groupe == g]
        debut, fin = jours_g.min(), jours_g.max()
        stations = jours[(jours["jour"] >= debut) & (jours["jour"] <= fin)]["station_id"].nunique()
        duree = (fin - debut).days + 1
        lignes.append({"debut": debut, "fin": fin, "nb_stations": stations, "duree_jours": duree,
                       "score": float(stations * duree)})
        
    return _classer(pd.DataFrame(lignes))


def regrouper_dbscan(ep, jours, km, min_stations):
    """
    DBSCAN sur (milieu de l'episode, latitude, longitude), mis a l'echelle pour que
    jours d'ecart et km d'ecart pesent autant (distance 1 = le rayon eps)
    """
    milieu = ep["date_debut"] + (ep["date_fin"] - ep["date_debut"]) / 2

    x = np.column_stack([
        (milieu - pd.Timestamp("1991-01-01")).dt.days.to_numpy() / jours,
        ep["latitude"].to_numpy() * KM_PAR_DEGRE / km,
        ep["longitude"].to_numpy() * KM_PAR_DEGRE * COS_FRANCE / km,
    ])
    return DBSCAN(eps=1.0, min_samples=min_stations).fit_predict(x) 


def evenements_ia(ep, jours, km, min_stations):
    """
    Un evenement par groupe DBSCAN (les episodes isoles, groupe -1, sont laisses de cote)
    """
    colonnes = ["debut", "fin", "nb_stations", "duree_jours", "intensite_extreme",
                "intensite_moyenne", "etendue_km", "jours_station"]
    if ep.empty:
        return pd.DataFrame(columns=colonnes)
    ep = ep.assign(groupe=regrouper_dbscan(ep, jours, km, min_stations))
    ep = ep[ep["groupe"] >= 0]
    if ep.empty:
        return pd.DataFrame(columns=colonnes)
    chaud = (ep["intensite"] > 0).mean() >= 0.5 # canicule : tx ; froid : tn negative
    
    g = ep.groupby("groupe")
    ev = pd.DataFrame({
        "debut": g["date_debut"].min(),
        "fin": g["date_fin"].max(),
        "nb_stations": g["station_id"].nunique(),
        "intensite_extreme": g["intensite"].max() if chaud else g["intensite"].min(),
        "intensite_moyenne": g["intensite"].mean(),
        "etendue_km": np.hypot(g["latitude"].std().fillna(0) * KM_PAR_DEGRE,
                               g["longitude"].std().fillna(0) * KM_PAR_DEGRE * COS_FRANCE),
        "jours_station": g["duree_jours"].sum(),
    }).reset_index(drop=True)
    ev["duree_jours"] = (ev["fin"] - ev["debut"]).dt.days + 1
    return ev[colonnes]


VARIABLES_IF = ["nb_stations", "duree_jours", "intensite_extreme", "intensite_moyenne",
                "etendue_km", "jours_station"]


def classer_isolation_forest(ev, fin_apprentissage):
    """Score d'atypicite de chaque evenement (Isolation Forest). Plus un evenement est facile
    a isoler des autres, plus son score est grand.
    La foret APPREND seulement sur les evenements qui commencent au plus tard l'annee
    `fin_apprentissage` (periode de reglage) : elle ne voit jamais la periode de test
    (cours S3, « Time-based split »). Elle donne ensuite un score a tous les evenements."""
    if len(ev) == 0:
        return _classer(ev.assign(score=pd.Series(dtype=float)))
    x = np.log1p(ev[VARIABLES_IF].abs().astype(float).to_numpy())
    appris = (ev["debut"].dt.year <= fin_apprentissage).to_numpy()
    if appris.sum() < 2:
        return _classer(ev.assign(score=0.0))
    echelle = StandardScaler().fit(x[appris])
    foret = IsolationForest(n_estimators=300, random_state=ALEA).fit(echelle.transform(x[appris]))
    return _classer(ev.assign(score=-foret.score_samples(echelle.transform(x))))


def chaine_ia(ep, jours, km, min_stations, fin_apprentissage):
    return classer_isolation_forest(evenements_ia(ep, jours, km, min_stations), fin_apprentissage)
