# Observation des extrêmes climatiques en France

Projet de groupe du module **Architecture de projet Big Data** (ESGI, 5e année IABD).

La chaîne télécharge 32 ans de mesures quotidiennes (1991–2022) de **2 888 stations Météo-France** de métropole et de Corse, les range dans un **lakehouse en architecture médaillon** (Bronze, Silver, Gold) avec PySpark, puis produit un **catalogue des épisodes extrêmes** (canicules, vagues de froid), validé avec les records officiels de l'API.

Source : API climato (`https://climato.chom.engineering`), sans clé : `/v2/journaliere`, `/ref/stations` et `/v2/records`.

## Interface d'exploration (front, D49)

Une application web (Streamlit), écrite par Khaoula Chetioui, pour explorer le Gold : bande des
32 années, chiffres clés, carte des stations, palmarès, et **Vigie**, un agent qui répond en
français aux questions sur les épisodes (API Mistral). Elle affiche le **catalogue hybride (D47)** :
17 049 canicules et 36 570 vagues de froid sur les 2 888 stations.
Ce n'est pas l'IA évaluée du projet (partie IA, D48) : c'est une interface de consultation.

```bash
pip install -r climate-project/front/requirements.txt
python3 climate-project/front/exporter_gold.py   # copie le Gold dans data/front/episodes.parquet
streamlit run climate-project/front/app.py        # ouvre http://localhost:8501
```

L'agent Vigie demande une clé Mistral : `MISTRAL_API_KEY=...` dans un fichier `.env` à la racine
du dépôt (ignoré par Git), ou en variable d'environnement. Sans clé, le reste de l'application fonctionne.

## Équipe

- Sirine Hamiche
- Thinhinane Akriche
- Khaoula Chetioui

## La chaîne en un coup d'œil

```
API climato ──extract_api.py──▶ ZONE BRUTE (JSON + SHA-256) ──load_bronze.py──▶ BRONZE (Parquet, tout en texte)
                                                                                     │ build_silver.py
                                                                                     ▼
              GOLD (épisodes, records, validation) ◀──build_gold.py── SILVER (format large, contrôles qualité)
```

| Étage | Contenu | Détails |
|---|---|---|
| Zone brute | Réponses de l'API telles quelles, empreinte SHA-256, batch log (`RECU` / `CHARGE` / `ECHEC`) | [`ingestion_batch/README.md`](climate-project/ingestion_batch/README.md) |
| Bronze | Parquet, aucune conversion, une partition par batch | idem |
| Silver | Une ligne par station et par jour (tx, tn, rr), un statut qualité par mesure, quarantaine, **table Iceberg rangée par année**, corrections par MERGE (D38, D39) | [`silver/README.md`](climate-project/silver/README.md) |
| Gold | Épisodes extrêmes, records par station et par mois, validation avec `/v2/records` | [`gold/README.md`](climate-project/gold/README.md) |

Les décisions d'architecture (D1 à D42), avec leurs preuves mesurées, sont dans le journal des décisions (`docs/`). Les contrats de données (ODCS v3) sont dans [`climate-project/contracts/`](climate-project/contracts/).

## Prérequis

- Python 3.12, Java 17 ;
- `pip install -r climate-project/ingestion_batch/requirements.txt` (PySpark 4.1.1, PyYAML) ;
- environ **5 Go libres** sur le disque, et **16 Go de mémoire** conseillés (Spark utilise jusqu'à environ 4,5 Go) ;
- **Internet la première fois** : Spark télécharge les bibliothèques Iceberg et OpenLineage, puis les garde sur l'ordinateur ;
- **Internet la première fois** : Spark télécharge la bibliothèque Iceberg (`iceberg-spark-runtime-4.1_2.13`, version 1.11.0), puis la garde sur l'ordinateur ;
- ou seulement **Docker Desktop** (au moins 6 Go de mémoire ; image 0.2 : Iceberg et OpenLineage inclus, testée le 24/12 avec `docker compose run --rm ingestion ./climate-project/lancer_chaine.sh --rejouer`) — (voir [`ingestion_batch/README.md`](climate-project/ingestion_batch/README.md)).

## Lancer toute la chaîne

Depuis la racine du dépôt :

```bash
# Périmètre complet : 2 888 stations x 32 ans (environ 1 h 52, dont 1 h 49 de téléchargement)
./climate-project/lancer_chaine.sh

# Périmètre de test : 10 grandes stations (environ 2 min) - pour développer et vérifier vite
./climate-project/lancer_chaine.sh --test

# Sans appeler l'API : reconstruit Bronze, Silver et Gold depuis la zone brute (environ 3 min)
./climate-project/lancer_chaine.sh --rejouer
```

Le script enchaîne : **0.** choix des stations (`choisir_stations.py`) → **1.** téléchargement → **2.** Bronze → **3.** Silver → **4.** Gold. Chaque étape écrit son log dans `climate-project/data/_meta/logs/<date_heure>_<mode>/`, avec un `resume.csv` (étape, code de sortie, durée). Si une étape échoue, la chaîne s'arrête ; **une simple relance suffit** : les batchs déjà faits sont ignorés.

Le téléchargement est **volontairement séquentiel** (un appel à la fois, pause de 0,5 s), comme le demande la documentation de l'API (« une seule machine : restez raisonnable »). Il n'est fait qu'une fois : les étages suivants se reconstruisent depuis la zone brute.

Le périmètre se règle dans `climate-project/ingestion_batch/config.yaml` (`perimetre: complet` ou `test`), ou sans modifier le fichier avec la variable `PERIMETRE=test`.

## Résultats attendus (périmètre complet, données téléchargées les 22 et 23/12/2026)

| Étage | Résultat |
|---|---|
| Choix des stations | 37 233 stations actives depuis 1991 → France 9 395 → Météo-France 7 603 → température 3 287 → période 1991–2022 : 3 269 → **métropole + Corse : 2 888** |
| Téléchargement | 5 777 batchs (2 888 mesures + 2 888 records + 1 référentiel), 0 échec |
| Bronze | 14 996 377 lignes de mesures, 0 échec |
| Silver | 2 888 batchs publiés, **0 ligne perdue, 0 quarantaine** |
| Gold | **17 049 canicules, 36 570 vagues de froid** (méthode hybride, D47 ; méthode A seule : 7 830 / 62 544) ; 35 740 fortes pluies mises de côté (`episodes_experimental`, D31) |
| Validation | environ 32 000 couples station × mois ; **35 KO (0,11 %)**, tous expliqués par la source (records recalculés, stations côtières, définition de la journée) : le Gold finit en « A VERIFIER », ce n'est pas une panne |

Les données de l'API peuvent évoluer (une migration de la source est en cours) : une relance plus tard peut donner des chiffres légèrement différents.

## Durées mesurées (MacBook Air, 10 cœurs, 16 Go)

| Étape | Durée |
|---|---|
| Téléchargement | 1 h 49 |
| Bronze | 22 à 64 s (53 min avant la décision D37) |
| Silver | 71 à 95 s |
| Gold | environ 47 s avec les méthodes A et B (42 s avec la méthode A seule ; 4 cœurs = meilleur compromis mesuré) |

OpenLineage (D41) ajoute environ 7 % de temps.

Mesures détaillées (1, 2, 4 et 8 cœurs, 3 essais) : [`climate-project/mesures/`](climate-project/mesures/).

## Deux catalogues d'épisodes (D42)

- **Méthode A** (`gold/episodes`) : mêmes seuils partout (canicule tx >= 35 °C, froid tn <= -5 °C, 3 jours) : un **danger absolu**.
- **Méthode B** (seuils dans `gold/seuils_stations`, épisodes dans le catalogue hybride `episodes`, D47) : seuils propres à chaque station (95e percentile des tx d'été, 5e percentile des tn d'hiver, 1991-2020 ; `gold/seuils_stations`) : une **anomalie pour l'endroit**. 1 175 stations ont un seuil (au moins 15 saisons de référence).
- Comparaison : `python3 climate-project/mesures/comparer_methodes.py`.

## Traçabilité (OpenLineage, D41)

Chaque programme Spark note ce qu'il lit et écrit dans `climate-project/data/_meta/lineage/evenements.jsonl`. Pour voir la carte de la chaîne :

```bash
python3 climate-project/lineage/carte_lineage.py
```

Pour désactiver la traçabilité sans toucher au code : `OPENLINEAGE=0 ./climate-project/lancer_chaine.sh`.

## Tests

```bash
python3 climate-project/tests/test_silver_qualite.py       # règles de qualité du Silver (13/13)
python3 climate-project/tests/test_silver_incremental.py   # données en retard et corrections (10/10)
python3 climate-project/tests/test_silver_reprise.py       # reprise après panne (7/7)
python3 climate-project/tests/test_gold.py               # Gold : detection, methode B, catalogue hybride (21/21)
python3 climate-project/tests/test_ia.py                 # IA : corrige, baseline, DBSCAN, evaluation (15/15)
```

Les tests travaillent sur des données fabriquées, dans un dossier temporaire : ils ne touchent jamais aux vraies données.

### Tests automatiques sur GitHub (D43)

À chaque `push` (toutes les branches) et à chaque pull request vers `main`, GitHub Actions relance les 5 suites de tests (66 tests depuis D48) sur une machine neuve (Ubuntu, Java 17, Python 3.12, PySpark 4.1.1), à partir du seul contenu du dépôt : fichier `.github/workflows/tests.yml`. Le résultat (✅ ou ❌) s'affiche à côté de chaque commit et dans l'onglet **Actions**. Première exécution le 24/12 : tout vert en 8 min 13.

## Règles de l'équipe

- `climate-project/data/` **n'est jamais versionné** : les données se régénèrent avec la chaîne.
- Aucun identifiant ni mot de passe dans le code (variables d'environnement uniquement).
- On ne corrige jamais nous-mêmes une valeur de la source : une valeur douteuse est marquée (`SUSPECT`, `INVALIDE`), jamais modifiée.
- Ajouter les fichiers un par un (`git add <fichier>`), jamais `git add .`.

## Gold en Iceberg (D45)

Les tables du Gold sont des **tables Iceberg** (`lake.gold.episodes`, `lake.gold.seuils_stations`, `lake.gold.records_stations`, `lake.gold.validation_records`, `lake.gold.episodes_experimental`), dans `climate-project/data/iceberg/gold/`. Chaque table est publiée **en une seule opération** : un lecteur (par exemple l'IA) voit l'ancienne version complète ou la nouvelle, jamais un Gold à moitié écrit (limite D27 levée). Seules les 2 dernières versions sont gardées. Vérifié le 27/12 : Gold Iceberg identique à l'ancien Gold Parquet (6 tables, 0 différence), sur 10 et sur 2 888 stations ; Gold complet en environ 60 s.

Lecture : `spark.table("lake.gold.episodes")` (Spark avec les réglages de `climate-project/lakehouse.py`).

## Catalogue hybride des épisodes (D47)

La table `episodes` contient **une ligne par épisode**. Pour chaque station et chaque type, on utilise le **seuil B** de la station (95e / 5e percentile sur 1991-2020) si elle a assez d'historique, sinon le **seuil fixe A** (35 / -5 °C). La colonne `methode` indique le seuil utilisé. Une station n'a qu'une méthode par type : un épisode n'apparaît qu'une fois. Sur 2 888 stations : 17 049 canicules (B : 14 737 sur 1 175 stations ; secours A : 2 312 sur 747 stations) et 36 570 vagues de froid (B : 17 128 sur 1 187 stations ; secours A : 19 442 sur 1 175 stations). Les méthodes A et B « pures » restent calculables avec `mesures/comparer_methodes.py`.

## Partie IA (D48)

Dossier `climate-project/ia/`. **Question** : parmi les événements trouvés, les plus exceptionnels sont-ils les vraies vagues recensées par Météo-France, et l'IA fait-elle mieux qu'une méthode simple ? Le corrigé (`reference_evenements.csv`, 36 vagues officielles) et les règles (`PROTOCOLE.md`) ont été fixés avant tout calcul.

- **Baseline (sans IA)** : un jour compte si assez de stations sont en vague ; les jours qui se suivent forment un événement ; classement par stations × durée.
- **IA** : DBSCAN regroupe les épisodes proches dans le temps et sur la carte ; Isolation Forest note les événements (exceptionnalité).
- **Réglage** sur 1991-2010 (`regler_*.py`), **examen unique** sur 2011-2022 (`examen.py`) ; résultats dans `ia/resultats/`.

**Résultat** : égalité, 10/15 canicules officielles dans le top 10 pour l'IA comme pour la baseline (2/2 pour le froid). Le gain n'est pas démontré : les deux top 10 sont parfaits et la mesure plafonne. DBSCAN retrouve des vagues que la baseline rate (2013, 2016), mais fusionne des vagues proches dans le temps (2015, 2020, 2022). Perspectives : une mesure qui ne plafonne pas, un K plus grand, des critères d'Isolation Forest sans les petits événements, un nouvel examen sur 2023-2025.

## Limites connues

- **Ne pas utiliser le même dossier `data/` depuis le Mac et depuis Docker.** Iceberg note des chemins complets : une table écrite dans le conteneur (`/projet/...`) n'est plus lisible sur le Mac, et inversement (constaté le 27/12). Après un passage par Docker, `lancer_chaine.sh --rejouer` sur le Mac reconstruit tout.
- 95 des 2 888 stations retenues n'ont aucune mesure : l'API répond avec 0 ligne (`"n": 0`) sur 1991-2022, surtout pour des stations de montagne des Alpes. La chaîne les accepte sans erreur ; le Silver compte 2 793 stations avec des mesures.
- Avertissement OpenLineage connu dans les logs (« OpenLineageExtensionProvider … different classloaders ») : un module facultatif d'Iceberg n'est pas chargé ; aucun effet sur les données ni sur la carte de traçabilité.
- Exécution locale (`local[*]`) : l'accès au cluster et au stockage S3 de l'école n'a pas été fourni. Seuls les chemins de `config.yaml` changeraient.
- Méthode B (D42) : seulement 1 175 stations ont un seuil (au moins 15 saisons sur 1991-2020) ; pour les stations mesurées sur une partie de la période, le seuil est un peu trop haut (réchauffement). Méthode C (Météo-France) pour la canicule : amélioration possible.
- La pluie (`rr`) de la source est surestimée d'environ 65 % : les fortes pluies sont hors du catalogue officiel (D31).
- Silver en Iceberg rangé par année : 32 fichiers d'environ 2,6 Mo, encore sous la taille conseillée (128 à 512 Mo), car le Silver complet ne pèse que 85 Mo.
