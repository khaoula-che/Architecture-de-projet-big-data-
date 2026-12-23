# Ingestion par batchs : API climato → zone brute → Bronze

Projet « Observation des extrêmes climatiques en France » · module Architecture de projet Big Data (ESGI, IABD).

## Ce que fait l'ingestion

```
API climato
   │  extract_api.py (Python)
   ▼
ZONE BRUTE   data/raw/      réponses JSON telles quelles + empreinte SHA-256   → batch log : RECU
   │  load_bronze.py (PySpark)
   ▼
BRONZE       data/bronze/   Parquet, tous les champs en texte + colonnes techniques → batch log : CHARGE
```

- **Un batch = une station × 32 ans (1991–2022)** (D32). Nom fixe : `v2j_<station>_1991-01-01_2023-01-01`. Les records de l'API forment un batch par station et par jour (`v2r_<station>_<date>`), le référentiel un batch par jour (`ref_stations_<date>`, stations actives depuis 1991, y compris les stations fermées : D33).
- **Batch log** (`data/_meta/batch_log.csv`) : une ligne par batch, avec son empreinte, son nombre de lignes et son statut (`RECU`, `CHARGE`, `ECHEC`).
- **Bronze** : aucune conversion ni filtre. Partitionné par `_batch_id`. Colonnes techniques : `_source`, `_endpoint`, `_batch_id`, `_fichier`, `_ligne`, `_checksum`, `_ingere_le`.

## Périmètre

Réglé dans `config.yaml` (`perimetre`), ou par la variable `PERIMETRE` :
- **`complet`** (par défaut) : les **2 888 stations** de `data/_meta/stations_retenues.csv`, écrite par `choisir_stations.py` selon une règle (D33, D33 bis) : France métropolitaine et Corse, réseau Météo-France, mesure de la température, station active entre 1991 et 2022 (fermées comprises). Environ 15 millions de lignes.
- **`test`** : 10 grandes stations (Lille, Brest, Paris-Montsouris, Strasbourg, Lyon, Grenoble, Bordeaux, Toulouse, Marseille, Nice), pour développer vite (21 batchs, environ 25 s de téléchargement).

## Prérequis

- Python 3.12, Java 17
- `pip install -r climate-project/ingestion_batch/requirements.txt`

## Lancer (depuis la racine du dépôt)

La façon simple est de lancer toute la chaîne : `./climate-project/lancer_chaine.sh` (voir le README à la racine). Étape par étape :

```bash
# 0. Choisir les stations (écrit data/_meta/stations_retenues.csv) - périmètre complet seulement
python3 climate-project/ingestion_batch/choisir_stations.py

# 1. Télécharger les batchs (ceux déjà reçus et intacts sont ignorés)
python3 climate-project/ingestion_batch/extract_api.py
PERIMETRE=test python3 climate-project/ingestion_batch/extract_api.py      # 10 stations seulement

# 2. Charger dans Bronze les batchs au statut RECU
python3 climate-project/ingestion_batch/load_bronze.py
```

## Lancer avec Docker (recommandé pour l'équipe)

Seul **Docker Desktop** est nécessaire : l'image contient Java 17, Python 3.12 et PySpark 4.1.1. Les fichiers `Dockerfile`, `docker-compose.yml` et `.dockerignore` sont à la racine du dépôt. Toutes les commandes se lancent **depuis la racine**.

```bash
# Construire l'image (la première fois : quelques minutes)
docker compose build

# Lancer l'ingestion dans le conteneur
docker compose run --rm ingestion python3 climate-project/ingestion_batch/extract_api.py
docker compose run --rm ingestion python3 climate-project/ingestion_batch/load_bronze.py

# Voir la Spark UI pendant l'exécution (http://localhost:4040)
docker compose run --rm --service-ports ingestion python3 climate-project/ingestion_batch/load_bronze.py
```

Le dossier du projet est **partagé** avec le conteneur : le code est lu depuis le disque local, et `climate-project/data/` y est écrit. Il n'est pas nécessaire de reconstruire l'image après une modification du code, seulement après une modification de `requirements.txt`.

> Le fichier `climate-project/docker-compose.yml` correspond à l'ancienne ingestion Kafka (branche `ingestion`). Il n'est pas utilisé ici.

## Rejeu et reconstruction

| Action | Commande | Résultat attendu |
|---|---|---|
| Relancer l'extraction | `extract_api.py` | tous les batchs de mesures `ignore` : aucun doublon, pas d'appel inutile à l'API |
| Relancer le chargement | `load_bronze.py` | `Rien a charger` |
| Reconstruire tout le Bronze depuis la zone brute | `load_bronze.py --tout` (ou `lancer_chaine.sh --rejouer`) | 5 777 batchs `CHARGE` au périmètre complet, en environ 1 min, mêmes comptes qu'avant |

## Points à connaître sur l'API

- La date de fin `to` est **exclue** : la période 1991–2022 se demande du 01/01/1991 au 01/01/2023.
- **20 000 lignes au plus** par réponse : une station sur 32 ans en fait 11 688 au plus, donc un seul appel (la pagination reste gérée).
- Timeout de 15 s et un seul réessai après 2 s sur erreur 503, comme le conseille la documentation.
- Un appel à la fois, avec une pause de 0,5 s : environ 1,1 s par appel (« une seule machine : restez raisonnable »).
- Par défaut, `/ref/stations` ne rend que les stations actives depuis 365 jours : on demande `actif_depuis=1991-01-01`, sinon les 881 stations fermées seraient mises en quarantaine par le Silver (D33).
- Chaque réponse JSON tient sur une seule ligne : le Bronze la lit en mode « une ligne », environ 100 fois plus vite que l'option `multiLine` (D37).

## Règles

- `climate-project/data/` **n'est jamais versionné** : les données se régénèrent avec les programmes.
- Les identifiants S3 ne seront **jamais** écrits dans le code (variables d'environnement uniquement).

## Limites et suite

- Exécution locale (`local[*]`, 4 Go de mémoire pour Spark, réglable par `SPARK_DRIVER_MEMORY`). Le passage au stockage objet de l'école (S3) et au cluster changerait seulement les chemins de `config.yaml`.
- `/ref/station-parametre` n'est pas ingéré.
- L'ancienne ingestion Kafka (branche `ingestion`) est conservée mais n'est plus utilisée (D1).
