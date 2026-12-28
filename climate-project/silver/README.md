# Couche Silver : Bronze → observations journalières propres

Projet « Observation des extrêmes climatiques en France » · module Architecture de projet Big Data (ESGI, IABD).

## Ce que fait le Silver

```
bronze/v2_journaliere ─┐                    ┌─▶ lake.silver.observations_jour   table Iceberg (format large)
                       ├─▶ build_silver.py ─┼─▶ silver/quarantaine        lignes inutilisables + motif
bronze/ref_stations ───┘     (PySpark)      └─▶ _meta/rapport_qualite_silver.csv   bilan par batch
```

Pour chaque ligne du Bronze :
1. **Conversion** : texte → nombres (`tx`, `tn`, `tm`, `rr`) et dates.
2. **Jointure avec le référentiel** (sa dernière version) : nom, département, latitude, longitude, altitude de la station.
3. **Quarantaine** des lignes inutilisables : date illisible ou hors période du batch (Q3), station inconnue (Q6).
4. **Dédoublonnage** : une seule ligne par `(station_id, date)` ; la plus récente gagne (`_ingere_le`, puis `_batch_id`).
5. **Contrôles de qualité par mesure** : `qc_tx`, `qc_tn`, `qc_rr` ∈ {OK, SUSPECT, INVALIDE, ABSENT}.
6. **Écriture** dans la table Iceberg `lake.silver.observations_jour`, rangée par année (partition cachée `years(date)`), triée par station et date. Voir « Stockage Iceberg » plus bas.
7. **Bilan par batch** : lignes Bronze = Silver + doublons + quarantaine → statut `PUBLIE` (sinon `ECHEC`).

## Format LARGE (décision d'équipe)

Une ligne = une station × un jour, avec une colonne par mesure.

> Format large retenu, car le produit Gold (épisodes extrêmes) exploite tx, tn et rr conjointement par station et par jour. Le format long, proposé dans le cours, est mieux adapté à un catalogue de nombreuses variables hétérogènes, ce qui n'est pas notre cas (3 variables).
> Point faible : si l'on ajoute beaucoup de mesures (vent, pression, neige…), le format long deviendra plus intéressant.

## Règles de qualité

| Règle | Contrôle | Résultat |
|---|---|---|
| Absence | valeur vide | `ABSENT` (la valeur reste NULL, jamais 0) |
| Conversion | texte non convertible (ex. `mq`) | `INVALIDE` |
| Q1 | `tx` ou `tn` hors de [−50 ; 55] °C, `rr` < 0 | `INVALIDE` |
| Q1 | `rr` > 500 mm en un jour | `SUSPECT` |
| Q2 | `tn` > `tx` le même jour | `tx` et `tn` `INVALIDE` |
| Q4 | `tx` − `tn` > 30 °C le même jour (D34) | `tx` et `tn` `INVALIDE` |
| Q3 | date illisible ou hors période du batch | ligne en **quarantaine** |
| Q6 | station absente du référentiel | ligne en **quarantaine** |

Les seuils sont dans `climate-project/ingestion_batch/config.yaml` (section `qualite`).
Un problème sur **une mesure** marque seulement cette mesure : la ligne reste en Silver. Un problème sur **toute la ligne** l'envoie en quarantaine.

## Stockage Iceberg (D38, D39)

Le Silver est une **table Apache Iceberg** (catalogue local `lake`, dossier `data/iceberg/`, réglages dans `lakehouse.py` et la section `iceberg` de `config.yaml`). La quarantaine reste en Parquet.

| Mode | Ce qui se passe dans la table |
|---|---|
| `--tout` | la table est remplacée en une seule opération ; l'ancienne version reste dans l'historique |
| incrémental (par défaut) | les mois touchés par les nouveaux batchs sont recalculés, puis appliqués par **MERGE** sur `(station_id, date)` : mis à jour, ajouté, ou supprimé si la ligne n'est plus valide |

Le MERGE est en mode *merge-on-read* : les fichiers des mois non touchés ne sont pas réécrits ; les lignes remplacées sont notées dans de petits fichiers de suppression, fusionnés par un compactage (`rewrite_data_files`).

Sur le périmètre complet : 14 996 377 lignes, 32 à 42 fichiers, 85 Mo (contre 384 fichiers et environ 290 Mo en Parquet rangé par année et mois), Silver et Gold identiques. La première exécution télécharge la bibliothèque Iceberg (Internet nécessaire une fois).

Lire la table (dans un programme PySpark configuré avec `lakehouse.avec_iceberg`) : `spark.table("lake.silver.observations_jour")`.

## Entretien de la table

À lancer de temps en temps (par exemple après plusieurs traitements incrémentaux), quand aucun autre traitement n'écrit dans le Silver :

```bash
python3 climate-project/silver/entretenir_silver.py              # garde les 2 dernières versions
python3 climate-project/silver/entretenir_silver.py --garder 5
```

Il compacte les fichiers (tri par station et date), range les fichiers de suppression, supprime les anciennes versions et les fichiers orphelins, puis vérifie que le nombre de lignes n'a pas changé. Bilan dans `data/_meta/entretien_silver.csv`.

## Lancer (depuis la racine du dépôt)

Prérequis : l'ingestion Bronze a été faite (voir `climate-project/ingestion_batch/README.md`).

```bash
# Publier dans le Silver les batchs Bronze au statut CHARGE pas encore publiés
python3 climate-project/silver/build_silver.py

# Avec Docker
docker compose run --rm ingestion python3 climate-project/silver/build_silver.py
```

## Rejeu et reconstruction

| Action | Commande | Résultat attendu |
|---|---|---|
| Relancer | `build_silver.py` | `Rien a publier` : aucun doublon |
| Reconstruire tout le Silver depuis le Bronze | `build_silver.py --tout` | un `PUBLIE` par batch (10 en mode test, 2 888 au complet), même contenu qu'avant |

## Test des règles de qualité

```bash
python3 climate-project/tests/test_silver_qualite.py
```
Ce test fabrique des lignes piégées dans un dossier temporaire (les vraies données ne sont pas touchées), lance `build_silver.py` dessus et vérifie chaque règle. Attendu : **`13/13 tests reussis`**. Voir aussi `test_silver_incremental.py` (10/10 : corrections et données en retard, MERGE) et `test_silver_reprise.py` (7/7 : reprise après panne).

## Résultats

- Périmètre de test (`--test`, 10 stations × 32 ans) : 10 batchs publiés, 0 échec.
- Périmètre complet (2 888 stations × 32 ans) : 2 888 batchs publiés, 14 996 377 lignes, 0 doublon, 0 quarantaine, 0 ligne perdue.

## Documents liés

- Contrat de données : `climate-project/contracts/silver_observations_jour.odcs.yaml`
- Rapport de qualité : `climate-project/data/_meta/rapport_qualite_silver.csv` (non versionné)

## Limites

- Exécution locale. Le passage au stockage objet de l'école et au cluster ne changerait que l'entrepôt Iceberg et les chemins de `config.yaml`.
- Bornes horaires de la « journée » de l'API (0 h–24 h ou 6 h–6 h UTC) : à confirmer avec le professeur.
- Contrôles de la valeur figée et du saut brutal (Q5) proposés dans le cours : non implémentés (notre Q4 est l'écart tx − tn, D34).
- La table Iceberg doit être entretenue régulièrement (voir « Entretien de la table »), sinon les anciennes versions restent sur le disque.