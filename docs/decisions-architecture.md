# Journal des décisions d'architecture — Projet « Extrêmes climatiques en France »

À reprendre dans le dossier d'architecture (S4) et la soutenance. Chaque ligne = une question possible du jury.

## Ingestion (Bronze)

| # | Décision | Justification |
|---|---|---|
| D1 | Ingestion par batchs incrémentaux | Choix du cours (S2 p.6) : des batchs rejouables sans doublon, suivis dans un batch log (D5, D6, D32). |
| D2 | Source : API climato `/v2/journaliere` + `/ref/stations` (+ `/v2/records`, voir D23) | Remplace un CSV local non versionné. |
| D3 | Périmètre de test : 10 stations Météo-France × années complètes 2003, 2019, 2022 | Petit pour construire et vérifier vite ; canicules connues ; années complètes pour couvrir chaleur, froid et pluie, sans appel API supplémentaire. |
| D4 | Architecture API → zone brute → Bronze (2 programmes) | Schéma du cours (S2 p.13). Reconstruction sans rappeler l'API, preuve de ce qui a été reçu (SHA-256). |
| D5 | 1 batch = 1 station × 1 année ; batch_id déterministe | Une correction ou un échec ne touche qu'un batch ; même nom pour la même demande, ce qui garantit l'idempotence. **Remplacé par D32.** |
| D6 | Batch log en CSV (RECU / CHARGE / ECHEC) | Lisible ; passage en Parquet possible plus tard. |
| D7 | Bronze en Parquet, tout en texte, partitionné par `_batch_id` | Règle du Bronze (aucune conversion) ; format du lakehouse. |
| D8 | Stockage local pour le test, stockage objet S3 de l'école ensuite | Le cluster doit lire les mêmes fichiers ; seuls les chemins de `config.yaml` changent. |
| D9 | Docker (Java 17, Python 3.12, PySpark 4.1.1) pour l'équipe | Même environnement pour tous ; ne sert pas au déploiement sur le cluster de l'école. |

## Silver

| # | Décision | Justification |
|---|---|---|
| D10 | **Silver en format LARGE** (une ligne par station et par jour, colonnes tx / tn / rr + un qc_flag par mesure) | **« Format large retenu, car le produit Gold (épisodes extrêmes) exploite tx, tn et rr conjointement par station et par jour. Le format long, proposé dans le cours, est mieux adapté à un catalogue de nombreuses variables hétérogènes, ce qui n'est pas notre cas (3 variables). »** Point faible : si l'on ajoute beaucoup de mesures (vent, pression, neige…), le format long deviendra plus intéressant. |
| D11 | Un qc par mesure (qc_tx, qc_tn, qc_rr) : OK / SUSPECT / INVALIDE / ABSENT | Une mesure douteuse n'empêche pas d'utiliser les autres du même jour ; ABSENT applique « absence ≠ zéro ». |
| D12 | Problème sur une mesure → qc (la valeur est gardée et marquée) ; problème sur toute la ligne → quarantaine | Option « conserver avec un indicateur » (S1 p.18) + quarantaine pour les lignes inutilisables. On ne supprime rien : le Gold choisit ce qu'il utilise (OK et SUSPECT selon D22 ; INVALIDE et ABSENT exclus). |
| D13 | Seuils : température possible entre −50 et 55 °C ; pluie > 500 mm/jour = SUSPECT | Exemple du cours ; seuils dans `config.yaml`. |
| D14 | Dédoublonnage : une ligne par (station, date), la plus récente gagne | Règle déterministe (S2). Les lignes écartées (« doublons » dans le rapport) sont en pratique des valeurs **remplacées** par une correction plus récente ; elles restent dans le Bronze. |
| D15 | Jointure avec la dernière version du référentiel (left join) | Ajoute nom, département, position, altitude ; rend détectables les stations inconnues (Q6). Le référentiel évolue (21 559 stations le 10/11, 21 556 le 12/11), d'où un batch de référentiel par jour. |
| D16 | Silver partitionné par **année / mois**, trié par station et date | Conseil du cours (S2 p.30) ; le Gold cherche par période (partition pruning). À réévaluer au passage à l'échelle (voir plus bas). **Remplacé par D39 (Iceberg rangé par année).** |
| D17 | Suivi du Silver dans son rapport de qualité (PUBLIE / ECHEC), sans modifier le batch log du Bronze | Le code de l'ingestion reste intact. |
| D18 | Test des règles sur des données fabriquées, dans un dossier temporaire | Les vraies données sont propres ; le test prouve les règles sans toucher aux vraies données (11/11). |

## Gold

| # | Décision | Justification |
|---|---|---|
| D19 | **Définition des épisodes en 3 temps** : A (seuils fixes) pour le test → B (seuils propres à chaque station, percentiles sur une période de référence ~30 ans) au passage à l'échelle → C (méthode Météo-France pour la canicule : moyennes sur 3 jours de tn et tx, comparées à des seuils départementaux) en bonus, pour comparer | A : simple, vérifiable avant la S4. B : plus réaliste (un même seuil n'a pas le même sens à Brest et à Marseille), mais exige un long historique (nos 3 années de test sont chaudes et biaiseraient les percentiles). C : référence officielle, sert de validation de la détection ; demande une table de seuils départementaux à trouver et vérifier, et ne concerne que la canicule. Paramètres dans `config.yaml`. |
| D20 | **Seuils (méthode A)** : canicule = tx ≥ 35 °C au moins 3 jours de suite ; vague de froid = tn ≤ −5 °C au moins 3 jours de suite ; fortes pluies = rr ≥ 50 mm, 1 jour suffit (jours consécutifs regroupés) | 35 °C = très forte chaleur en France ; 3 jours distinguent un épisode d'un jour isolé ; les pluies extrêmes tiennent souvent en un jour (orages, épisodes cévenols). |
| D21 | **Tolérance d'un jour manquant** (ABSENT ou INVALIDE) au sein d'un épisode — **provisoire, peut évoluer** : 1 jour manquant ne coupe pas l'épisode, 2 jours manquants de suite le coupent ; il faut au moins 3 jours (chaleur/froid) dépassant réellement le seuil ; le jour manquant ne compte pas ; un épisode commence et finit sur un jour qui dépasse ; le nombre de jours manquants est indiqué | Plus réaliste : un trou de mesure ne doit pas faire disparaître une vraie canicule. Transparence via la colonne `nb_jours_manquants`. Prouvé par le test (S3, S4, S9). |
| D22 | **Valeurs SUSPECT gardées avec un signalement** (`contient_suspect`) ; INVALIDE et ABSENT jamais utilisés comme valeurs | Une pluie extrême est précisément ce que l'on cherche ; l'exclure risquerait d'effacer un vrai record. |
| D23 | **Records de l'API (`/v2/records`) ingérés par la chaîne Bronze**, modification faite sur la branche `ingestion-batch` puis fusionnée (`git merge`) dans `silver-batch` et `gold-batch` | Référence de validation rangée comme les autres sources (zone brute, checksum, batch log) ; chaque modification dans la branche de son sujet, historique lisible. Test de non-régression : 30 batchs de mesures ignorés, Bronze reconstruit (42 batchs), 10 950 mesures inchangées. |
| D24 | **Validation du Gold** : cohérence (nos extrêmes ≤ records historiques depuis 1941) et concordance (même valeur le jour du record s'il est dans nos années) | Preuve de « correction » demandée par le jury. Limite assumée : même source (v2), donc contrôle de la chaîne et non référence indépendante. Résultat : cohérence 120/120, concordance 17 + 7 OK, 0 KO. |
| D25 | **Gold recalculé en entier** à chaque exécution | Simple et sûr sur un petit volume. L'incrémental est porté par le Silver (D28) ; le Gold, petit, est simplement recalculé. |
| D26 | **Test de la détection en mémoire** (séries fabriquées, appel direct de `detecter()`) | Nos données n'ont aucun jour manquant : D21 n'aurait jamais été vérifiée sans ce test (10/10). |
| D27 | **Panne pendant le Gold : risque accepté pour le test.** Le recalcul complet efface l'ancien Gold avant d'écrire le nouveau ; une panne peut le laisser incomplet jusqu'à la relance, qui le reconstruit à l'identique (vérifié : 28 / 13 / 99, 0 KO). Au passage à l'échelle : **publication en double version** (nouvelle version écrite à côté, puis bascule d'un pointeur « actuel ») ou format de table transactionnel (**Delta Lake / Iceberg**) | Les lecteurs ne doivent jamais voir un Gold à moitié écrit. Sur le périmètre de test, le Gold se recalcule en quelques secondes et n'a pas encore de lecteurs. |

## S4 — Données en retard, corrections et reprise après panne

| # | Décision | Justification |
|---|---|---|
| D28 | **Correction du Silver incrémental** : seuls les mois touchés par les nouveaux batchs sont recalculés, à partir de **tous** les batchs qui ont des lignes dans ces mois ; quarantaine réécrite par batch entier ; bilan calculé sur les batchs entiers ; nouvelle colonne **`_ligne`** (contrat Silver v1.1.0) ; contrôle `perdues = 0` (chaque ligne valide du Bronze est soit dans le Silver, soit remplacée, soit en quarantaine) | Deux défauts trouvés en relisant le code : la quarantaine d'un ancien batch pouvait être perdue, et le bilan était faux en cas de correction. `_ligne` permet de savoir exactement quelle ligne du Bronze a été retenue. Non-régression : 30 batchs PUBLIE, perdues = 0, 10 950 lignes, test qualité 11/11, Gold inchangé (28 / 13 / 99, 0 KO). |
| D29 | **Test des données en retard et des corrections** (`test_silver_incremental.py`) : livraison du lundi, puis livraison en retard du mardi (2 corrections + 3 jours en retard), puis recalcul complet `--tout` | Prouve : correction appliquée, jours en retard ajoutés, aucun doublon, juillet non réécrit, quarantaine intacte, ancienne valeur gardée dans le Bronze, **incrémental = recalcul complet** (10/10). |
| D30 | **Reprise après panne par conception** : on note « c'est fait » (RECU, CHARGE, PUBLIE) seulement quand c'est vraiment fini ; écritures via un fichier/dossier temporaire puis renommage ; Silver en écriture dynamique (brouillon caché puis remplacement) | Une relance simple suffit, sans réparation manuelle. Vérifié : **B1** ingestion coupée (Ctrl+C) → 4 batchs ignorés, 37 reçus, 41 au total, aucun fichier partiel ; **B2** Silver tué brutalement (SIGKILL) à 5 moments, dont une fois en pleine écriture → relance identique à la référence (`test_silver_reprise.py`, 7/7) ; **B3** Gold coupé → relance identique (voir D27). |
| D31 | **Fortes pluies hors catalogue officiel** (`gold/episodes_experimental`, option A) | `rr` sur-compté d'environ +65 % par rapport aux normales Météo-France ; la doc de l'API reconnaît le risque (cumul glissant `precip_1h`). Accord du prof : on peut l'enlever en le justifiant et en le prouvant. |

## Passage à l'échelle (22/12) — commits 1385b9d et 50b86cf (branche gold-batch)

| # | Décision | Justification (preuve mesurée) |
|---|---|---|
| D32 | **1 batch = 1 station × 32 ans (1991–2022)** (remplace D5) | Étape 97, mêmes 116 880 lignes : découpe 1 an = 350 s / 320 fichiers ; 8 ans = 59 s ; 32 ans = 24 s / 10 fichiers. Le temps dépend du nombre d'appels (~1 s/appel, dont une pause de 0,5 s pour ménager l'API). 11 688 lignes < plafond de 20 000. Point faible : un échec refait toute la station (~1 s). |
| D33 | **Choix des stations par règle** (`choisir_stations.py`) : France + réseau Météo-France + mesure la température + active entre 1991 et 2022 | Comptes : référentiel par défaut 21 915 → **actif depuis 1991 : 37 233** → France 9 395 → mf 7 603 → température 3 287 → période 3 269. `/ref/stations` par défaut ne rend que les stations actives depuis 365 jours ; l'ancien compte **ratait 950 stations fermées**. Le référentiel est donc téléchargé avec `actif_depuis=1991-01-01` (sinon fausse quarantaine Q6). |
| D33 bis | **Métropole + Corse seulement** : **2 888 stations** (2 007 ouvertes, 881 fermées) | 381 stations d'outre-mer retirées : les seuils de la méthode A sont pensés pour la métropole (cas DTR09 La Réunion : journées partielles, record faux). Point faible : pas d'étude des extrêmes en outre-mer. |
| — | Timeout API 15 s, 2 tentatives | Valeurs conseillées par la doc de l'API (60 s et 3 tentatives auparavant). |
| D34 | **Q4 : tx − tn > 30 °C → tx et tn INVALIDE** (contrat Silver 1.2.0, test 13/13) | Palier 100, 512 119 jours : 99,9 % sous 23,4 °C ; au-dessus de 30 °C, seulement des erreurs (Lille 27/05/2005 tx 48,7 °C et 28/05/2005 46,9 °C, présentes dans la source) ; plus grande amplitude réelle 29,4 °C. La validation ignore désormais les valeurs INVALIDE. Non retenu : contrôle du « saut » (noté comme amélioration possible). |
| D35 | **Statut ECART dans la validation** (contrat Gold 1.3.0) : cohérence tn → ECART si écart ≤ 1 °C ; concordance tx/tn → ECART si écart ≤ 1 °C dans les deux sens, **ou** ≤ 3 °C dans le sens attendu (24 relevés horaires ratent le vrai extrême). Sinon KO | Mesuré aux paliers 100 et 500. Les records de l'API ont été **recalculés par la source entre le 24/11 et le 22/12** (ex. Brest janvier : 18,0 °C en 1934 → 19,7 °C en 2004), sans changer sa journalière. |
| D36 | **Mémoire Spark** : driver 4 Go (réglable par `SPARK_DRIVER_MEMORY`), pas de broadcast automatique dans le Silver | Palier 500 : le Silver a planté (« Not enough memory to build and broadcast the table ») avec 1 Go par défaut. |
| — | **35 KO gardés et documentés, sans élargir les seuils** | Élargir encore reviendrait à ajuster le test pour qu'il passe. La validation sert à repérer les anomalies, pas à obtenir 0 KO. |

### Résultats des paliers (avant optimisation)

| Palier | Téléchargement | Bronze | Silver | Gold | Mémoire Java max | Résultat |
|---|---|---|---|---|---|---|
| 100 | 226 s | 71 s | 13 s | 12 s | — | 538 791 lignes ; 263 canicules, 1 622 vagues de froid ; 14 KO → 2 KO après D34/D35 |
| 500 | 1 328 s | 245 s | 26 s | 18 s | 1,6 Go | 1 001 batchs, 0 échec ; 1 371 canicules, 9 472 froid ; 4 KO |
| **2 888** | **6 551 s (1 h 49)** | **3 177 s (53 min)** | 95 s | 56 s | 4,5 Go | 5 777 batchs, 0 échec ; perdues 0, quarantaine 0 ; **7 830 canicules, 62 544 vagues de froid** (35 740 fortes pluies expérimentales) ; ~32 000 couples validés, **35 KO (0,11 %)** ; disque 3,4 Go |

### Les 35 KO du palier 2 888, en 3 familles
1. **Gros écarts (5 à 10 °C) sur des stations côtières et des îles** (Brest, Marseille, Porquerolles, Ouessant, Cherbourg, Bastia…) : records de l'API invraisemblables. Anomalie des records de la source.
2. **Notre tn plus froide de 1,1 à 1,5 °C**, aux mêmes dates de fin de mois pour plusieurs stations : définition de la journée en cours de migration à la source.
3. **Notre tn plus chaude de 3,2 à 5,4 °C** : cause probable, peu de mesures dans la journée ; **non vérifié**.

## Mesures et optimisation sur 2 888 stations (22–23/12) — commits 701d949, 424c10f, ccd2959

| Cœurs | Gold avant optimisation | Après piste 1 | Speedup (avant) | Efficacité (avant) | Spill (avant) |
|---|---|---|---|---|---|
| 1 | 105,1 s | 92,4 s | 1,0× | 100 % | 0 |
| 2 | 67,6 s | 61,2 s | 1,55× | 78 % | 436 Mo |
| 4 | 53,0 s | 47,7 s | 1,98× | 50 % | 479 Mo |
| 8 | 46,4 s | 46,2 s | 2,27× | 28 % | 602 Mo |

**Meilleur compromis : 4 cœurs** (4 cœurs rapides + 6 cœurs d'efficacité sur le Mac, spill qui augmente, partie non parallèle). Fichiers : `mesures/resultats/mesures_gold_2888_*.csv`.

| # | Décision | Justification (preuve mesurée) |
|---|---|---|
| — | **Piste 2 abandonnée : déjà en place** | Le vrai `build_gold.py` relit les records déjà écrits ; seul `plan_gold.py` les recalculait. Erreur d'analyse corrigée en relisant le code. |
| — | **Piste 1 : les 3 records en une seule passe** | −12 % (1 cœur), −10 % (4), ≈ 0 (8). Records identiques : 32 008 / 32 008, 0 différence ; test Gold 10/10. |
| D37 | **Bronze en lecture « une ligne »** (option `multiLine` retirée) + messages écrits tout de suite dans les logs | 99 % du temps dans la lecture JSON + dépliage ; les fichiers tiennent tous sur une ligne ; sur 50 batchs : 79,7 s → 0,8 s. **Bronze complet : 53 min → 22 s**, identique ligne à ligne (14 996 377 / 33 262 / 37 233, 0 différence). |

**Chaîne complète sur 2 888 stations : ≈ 2 h 45 → ≈ 1 h 52**, dont 1 h 49 de téléchargement (limité volontairement).

## Chaîne reproductible, partitionnement et Iceberg (23/12) — branche `iceberg` fusionnée dans `gold-batch` (c79e348)

**Tâche A** : `lancer_chaine.sh` (modes normal, `--test`, `--rejouer`), périmètre `test`/`complet`, 4 Go aussi pour le Bronze. Vérification depuis un dépôt cloné neuf : 3 lancements (`--test`, `--test` relancé, `--rejouer`), 0 échec, Gold identique.

**Tâche B (Silver Parquet, Gold à 4 cœurs)** : année/mois 384 fichiers de 0,75 Mo, 48,3 s ; année 32 fichiers, 48,1 s ; aucun 4 fichiers, 42,6 s ; résultat identique. D16 gardée à cause de l'incrémental par mois (D28).

**Test de faisabilité Iceberg** (`iceberg-spark-runtime-4.1_2.13:1.11.0`, catalogue local « hadoop ») : 4/4 en 7 s (création, MERGE, relecture d'une version passée, compactage).

| # | Décision | Justification (preuve mesurée) |
|---|---|---|
| D38 | **Silver en table Iceberg** (`lake.silver.observations_jour`) ; `--tout` = remplacement en une seule opération ; incrémental = **MERGE** sur (station_id, date) limité aux mois touchés ; mode **merge-on-read** ; Bronze, quarantaine et Gold restent en Parquet (contrat Silver 1.3.0) | Silver Iceberg identique au Silver Parquet : 14 996 377 lignes, 0 différence ; MERGE de 1 826 batchs identique ; Gold identique (7 830 / 62 544 / 35 KO) ; tests 13/13, 10/10, 10/10, 7/7. Fichiers triés par station et date : 227 → 108 Mo. Le mode copy-on-write réécrivait juillet lors d'une correction d'août : merge-on-read écrit de petits fichiers de suppression à la place. Point faible : bibliothèque téléchargée par Spark la première fois. |
| D39 | **Silver rangé par année** (`years(date)`, partition cachée), **remplace D16** | Mesures `mesures/mesurer_iceberg.py` : par mois 394 fichiers / 108 Mo / Gold 50,5 s ; **par année 32 fichiers / 85 Mo / 48,3 s** ; aucun rangement 1 fichier / 59,1 s (lecture sur une seule tâche). Changement de rangement sans recalcul en 24 s. Avec Iceberg, le MERGE travaille sur la clé quel que soit le rangement. Limite : écarts de temps < 15 % non significatifs (le Mac chauffe). |
| D40 | **Entretien de la table Iceberg** (`silver/entretenir_silver.py`) : compactage trié, fichiers de suppression, anciennes versions (2 gardées par défaut, `--garder`), fichiers orphelins ; vérifie que le nombre de lignes ne change pas | Essai sur le périmètre complet : 42 → 32 fichiers, 14 → 2 versions, **disque 1 158 → 171 Mo** en 10 s, 14 996 377 lignes avant et après, Gold identique (7 830 / 62 544 / 35 KO). |
| D41 | **Traçabilité OpenLineage** (`openlineage-spark` 1.56.0, réglages dans `lakehouse.py`, section `openlineage` de `config.yaml`) : Bronze, Silver, Gold et entretien notent ce qu'ils lisent et écrivent dans `data/_meta/lineage/evenements.jsonl` ; `lineage/carte_lineage.py` reconstruit la chaîne ; désactivable par `OPENLINEAGE=0` | Test de faisabilité 3/3 (lecture et écriture Iceberg, Parquet, MERGE) ; chaîne de test : 101 événements, carte identique à l'architecture (16 liens), Gold identique (2 KO). Avertissement Java 17 (`InaccessibleObjectException`, extensions non chargées) supprimé par `--add-opens=java.base/java.security=ALL-UNNAMED`. Limite : `extract_api.py` n'utilise pas Spark, donc n'est pas tracé. |
| D42 | **Méthode B : seuils propres à chaque station**, gardée à côté de la méthode A (`gold/methode_b.py`, section `methode_b` de `config.yaml`) : canicule = tx au-dessus du 95e percentile des tx d'été (juin-août) 1991-2020 de la station ; froid = tn sous le 5e percentile des tn d'hiver (déc.-fév.) ; 3 jours, 1 manquant toléré ; seuil seulement si couverture >= 50 % (15 saisons), sinon INSUFFISANT ; tables `gold/seuils_stations` et `gold/episodes_methode_b` (contrat Gold 1.4.0) | Couverture 80 % : 631 stations seulement ; 50 % : 1 175 (canicule) et 1 187 (froid). Seuils plausibles (Brest 26,2 / -1,9 °C ; Lyon 34,5 / -5,4 ; La Meije 13,4 / -20,2), corrélés à l'altitude (-0,65 et -0,76). Mêmes stations : froid par station A 144,5 → B 14,7 au-dessus de 1 000 m ; Bretagne 17 → 783 canicules. Épisodes connus (part des stations) : août 2003 A 75 % / B 98 % ; juin 2019 31 / 70 % ; juillet 2022 21 / 59 % ; fin 1996 84 / 88 % ; janvier 2009 73 / 61 % (froid réel mais habituel pour les stations continentales) ; février 2012 90 / 98 %. A = danger absolu, B = anomalie pour l'endroit : les deux sont gardés. Limites : 1 175 stations ; seuils un peu hauts pour les stations mesurées sur une partie de 1991-2020. Test 8/8. |


**Corrections du 24/12 (B1 à B7)** : durées mises à jour (Gold 47 s avec la méthode B) ; `plan_gold.py` et `mesurer_gold.py` lisent la table Iceberg ; scripts de migration rangés dans `mesures/migration_iceberg/` ; 95 stations sans mesure (l'API répond `n = 0`, surtout des stations alpines) : le Silver compte 2 793 stations ; avertissement OpenLineage (classloaders) documenté, sans effet. Chaîne `--test` relancée depuis un clone neuf : 0 échec, Gold identique.

## Intégration continue (24/12) — branche `ci` fusionnée dans `gold-batch` (ccf42ae)

| # | Décision | Justification (preuve mesurée) |
|---|---|---|
| D43 | **Tests automatiques avec GitHub Actions** (`.github/workflows/tests.yml`) : les 5 suites à chaque `push` et à chaque pull request vers `main`, sur une machine neuve (Ubuntu, Java 17, Python 3.12, PySpark 4.1.1) ; traçabilité désactivée pendant les tests (`OPENLINEAGE=0`) ; bibliothèque Iceberg gardée en cache. Pas de livraison continue (CD) : pas de serveur à déployer, la chaîne se lance à la demande | Première exécution (commit 90d9e9d) : tout vert en 8 min 13 — Gold épisodes 16 s, méthode B 19 s, Silver qualité 36 s, incrémental 1 min 14, reprise 5 min 08. Prouve que le projet marche hors de nos Mac, avec le seul contenu du dépôt (Iceberg téléchargé, MERGE fonctionnel). |
| D44 | **Orchestration par script** (`lancer_chaine.sh`) : étapes dans l'ordre, arrêt à la première étape en échec, un log et une durée par étape, reprise par simple relance (D30). **Airflow non retenu** | Chaîne linéaire de 5 étapes, lancée à la demande sur des données historiques (1991–2022), sans données nouvelles chaque jour : planification, réessais par tâche et interface de suivi n'apportent pas assez pour un service de plus, lourd à côté de Spark sur un portable. Le sujet n'impose pas d'outil d'orchestration. Au passage en production (données quotidiennes), chaque étape deviendrait une tâche d'un DAG Airflow, sans modifier les programmes. |
| D45 | **Gold en tables Iceberg** (`lake.gold.*`, `ecrire_gold` dans `lakehouse.py`) : chaque table publiée par `createOrReplace` (tout ou rien), épisodes rangés par année, 2 dernières versions gardées (`expire_snapshots`). **Lève la limite D27** ; nécessaire car l'IA lit le Gold | Vérification `mesures/migration_iceberg/verifier_gold_iceberg.py` : 6 tables identiques à l'ancien Gold Parquet, 0 différence, sur 10 stations (220 épisodes) et sur 2 888 stations (70 374 épisodes A, 31 865 B, 2 793 seuils, 32 008 records et validations ; 35 KO inchangés). Gold complet 59,6 s (environ 47 s en Parquet) : coût de la publication et du nettoyage des versions, accepté. Découverte : un dossier `data/` utilisé depuis Docker puis depuis le Mac devient illisible (Iceberg note des chemins complets, `/projet/...` dans le conteneur) ; règle : un dossier de données par environnement, sinon `--rejouer`. |
| D46 | **Méthode B intégrée dans `gold/build_gold.py`** (fichier `methode_b.py` supprimé) : tout le Gold dans un seul fichier, avec un sommaire des 4 parties en tête (A, B, records, validation) | Choix d'organisation : moins de fichiers. Code déplacé tel quel, sans changer le calcul. Vérifié : tests 8/8 et 10/10 ; mêmes résultats sur 10 stations (220 / 342 épisodes, 2 KO) et sur 2 888 stations (7 830 / 62 544 ; B 14 737 / 17 128 ; 35 KO). |
| D47 | **Catalogue des épisodes en méthode hybride** (`episodes_catalogue` dans `build_gold.py`) : pour chaque station et chaque type, seuil B de la station si elle en a un (statut OK), sinon seuil fixe A ; une ligne par épisode, colonne `methode` = seuil utilisé ; table `episodes_methode_b` supprimée ; un seul fichier de tests Gold (`test_gold.py`, 21 tests) ; contrat Gold 1.6.0 | Fusion des tables A et B envisagée puis écartée (une même canicule aurait été comptée deux fois sans filtre sur `methode`) ; B seule écartée (environ 500 stations sans seuil perdaient tous leurs épisodes). La méthode hybride garde l'anomalie pour l'endroit (B, plus proche de la définition Météo-France) et toutes les stations (secours A). Vérifié : tests 21/21 ; 10 stations : 162 + 180 épisodes, tous B, 2 KO ; 2 888 stations : B 14 737 canicules (1 175 stations) et 17 128 froids (1 187), identiques à la méthode B ; secours A 2 312 canicules (747 stations) et 19 442 froids (1 175 stations) ; catalogue 17 049 canicules et 36 570 vagues de froid ; 35 740 fortes pluies et 35 KO inchangés. A et B purs restent calculables (`mesures/comparer_methodes.py`). |
| D48 | **Partie IA : regroupement et détection d'atypiques, évalués face à une baseline** (`climate-project/ia/`) : corrigé Météo-France (23 canicules, 13 vagues de froid, 1991-2022, `reference_evenements.csv`) et protocole fixés avant tout calcul (`PROTOCOLE.md`) ; entrée = catalogue hybride D47 ; baseline = règle par date (% des stations actives en vague, jours consécutifs) + classement stations × durée ; IA = DBSCAN (date, latitude, longitude en km, 1 jour = K km) + Isolation Forest (4 critères, 200 arbres, graine 42, appris sur 1991-2010) ; réglage sur 1991-2010, examen unique sur 2011-2022 ; un événement ne retrouve qu'une vague | Réglage 1991-2010 (canicules / froid) : baseline 4/8 et 9/11 (seuils 2 % et 5 %) ; DBSCAN 6/8 et 8/11 (K 25 ; 200 km et 5 voisins / 100 km et 20 voisins ; plateau après élargissement de la grille) ; Isolation Forest 5/8 et 8/11 (remonte des événements rares mais petits, ex. 4 stations de montagne en août 1997 ; réglages non modifiés). Examen 2011-2022 (lancé une fois, commit 44bd353) : baseline 10/15, IA 10/15, DBSCAN + stations × durée 10/15, froid 2/2 partout : **égalité, gain non démontré**. Les 3 top 10 sont parfaits : 10/15 est le maximum d'un top 10, la mesure plafonne (limite du protocole). L'IA retrouve juillet 2013 et août 2016, la baseline juin 2017 et la 3e vague de 2022 : DBSCAN fusionne des vagues proches dans le temps (2015, 2020, 2022). Tests : test_ia.py 15/15 ; CI 5 suites, 66 tests. Perspectives : mesure qui ne plafonne pas (top plus grand, rappel et précision), K plus grand, critères d'Isolation Forest sans les petits événements, nouvel examen sur 2023-2025. Corrigé ajouté à Git le 28/12 (ignoré par la règle `*.csv` au premier commit), sans modification. |

## Analyse exploratoire, interface et contrats (28–29/12) — PR #2 (bc97098), PR #4 (1566f0c)

| # | Décision | Justification (preuve mesurée) |
|---|---|---|
| — | **Analyse exploratoire après l'examen IA** (`ia/exploration.py`, `ia/resultats/exploration.csv`) : ne remplace pas le verdict de D48 | Contrôle : le top 10 redonne exactement les résultats officiels. Top 15 / 20 sur l'examen : baseline 13/15 et 15/15, IA 12/15 et 12/15, DBSCAN simple 11/15 et 12/15 ; sur le réglage, DBSCAN simple retrouve 8/8 dès le top 15 : égalité confirmée. K = 100 : 14/15 à l'examen mais 4/8 au lieu de 7/8 sur le réglage, **non adopté** (trouvé en regardant l'examen). |
| D49 | **Interface d'exploration** (`climate-project/front/`) : application Streamlit (`app.py`) avec bande des 32 années, chiffres clés, carte des stations et palmarès des épisodes ; export du Gold (`exporter_gold.py` → `data/front/episodes.parquet`, relu avec pandas sans Spark) ; un seul catalogue, le catalogue hybride D47. Pas d'agent conversationnel : l'onglet d'agent IA (API externe et clé) a été retiré | Interface testée sur 2 888 stations : 17 049 canicules (1 922 stations) et 36 570 vagues de froid (2 362 stations), comme D47. Sans agent, l'interface marche sans clé d'API ni service extérieur pour les données. Limite connue : la date affichée pour un record est celle du début de l'épisode. |
| D50 | **Contrats vérifiés par `datacontract-cli`** (`datacontract lint`, format ODCS v3) en local et dans GitHub Actions, avant les tests ; textes des contrats mis à jour (2 888 stations, D42, D45, D47) : Bronze 1.0.1, Silver 1.3.1, Gold 1.6.1 (dernier chiffre = texte seul) | Le contrat Gold ne pouvait pas être lu par un programme (`\'` interdit dans un texte YAML entre guillemets, ligne 109) ; après correction, 3 contrats valides. `lint` vérifie les fichiers, pas les données : les données restent vérifiées par les contrôles de la chaîne et les tests. CI #39 à #42 vertes. |

## Exploitation (30/12) — PR #6 (7fc5647)

| # | Décision | Justification (preuve mesurée) |
|---|---|---|
| D51 | **Exploitation documentée** : SLA du Gold dans son contrat (bloc `slaProperties`, contrat Gold 1.7.0 : fraîcheur 1 jour, recalcul complet en moins de 10 min, 0 ligne perdue, au plus 35 KO, 2 versions gardées) ; trois alertes (signal, seuil, responsable, action) et un runbook dans le dossier (partie 10) ; plan d'exécution du Gold régénéré (`mesures/resultats/plan_gold.txt`) et annoté (partie 8) | Demandé par le cours (S4) : un SLA écrit, des alertes avec un responsable et une procédure de reprise. Les seuils reprennent les valeurs mesurées (recalcul `--rejouer` d'environ 3 min, perdues = 0, 35 KO), sans les élargir. `datacontract lint` valide le contrat 1.7.0 ; CI #46 verte. |

## Points à réévaluer au passage à l'échelle
- **Définition des épisodes (D19)** : méthode B faite (D42) ; reste la méthode C (Météo-France) pour la canicule.
- **Publication du Gold (D27)** : faite, Gold en Iceberg (D45).
- **Vocabulaire du rapport de qualité** : la colonne `doublons` désigne des valeurs remplacées.
- **Améliorations possibles** : contrôle du saut, journées avec peu de mesures en SUSPECT, comparaison de la pluie avec une autre mesure de l'API.

## Questions ouvertes (envoyées au professeur)
- Accès au S3 de l'équipe et au cluster ; identifiants du bulk Iceberg de l'API (« délivrés sur demande »).
- Bornes horaires de la « journée » de `/v2/journaliere` (migration en cours selon la doc).
