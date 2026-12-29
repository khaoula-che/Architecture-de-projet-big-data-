# Protocole d'evaluation de la partie IA (fige le 27/12/2026, avant tout calcul)

## Question
Parmi les evenements trouves, les plus exceptionnels sont-ils les vraies vagues
recensees par Meteo-France ? L'IA fait-elle mieux qu'une methode simple ?

## Le corrige
`reference_evenements.csv` : vagues nationales officielles Meteo-France, 1991-2022
(source par ligne).
- reglage = 1991-2010 (8 canicules + 11 froids) : sert UNIQUEMENT a regler.
- test = 2011-2022 (15 canicules + 2 froids) : sert UNE SEULE FOIS a noter.
Ce fichier ne sera plus modifie apres ce commit.
Limites : les froids lus sur le graphique Meteo-France 1947-2025 n'ont que le
mois (colonne precision = mois : la periode couvre tout le mois). Le meme corrige
sert aux deux chaines, donc aucune n'est avantagee.

## Les deux chaines (meme Gold en entree : lake.gold.episodes, catalogue hybride D47)
Catalogue hybride : seuil B de la station si elle en a un, sinon seuil fixe A ;
un episode n'y apparait qu'une fois.
Modification du 27/12/2026, AVANT tout regard sur 2011-2022 : l'entree passe de la
methode A au catalogue hybride, car avec la methode A les canicules moyennes touchent
trop peu de stations (constate sur la periode de reglage 1991-2010 uniquement).
- Chaine IA : regroupement DBSCAN (temps + carte) puis classement Isolation Forest.
- Baseline (sans IA) : regroupement par date (jours consecutifs avec assez de
  stations en vague) puis classement par nombre de stations x duree.

## Regles
1. "Trouve" = un evenement et une vague officielle du meme type ont au moins
   1 jour en commun. Une vague officielle ne compte qu'une fois.
2. Mesure principale : canicules de la periode test. On prend le top 10 de
   chaque chaine et on compte les vagues officielles retrouvees (sur 15).
3. Le froid (2 vagues seulement en test) est donne a titre d'indication.
4. Les reglages des deux chaines sont choisis sur 1991-2010 seulement, de la
   meme facon. Apres le test sur 2011-2022, on ne change plus rien.
5. Verdict : l'IA "gagne" si elle retrouve strictement plus de vagues que la
   baseline. Egalite ou defaite : resultat ecrit tel quel dans le dossier.

## Reglages retenus (choisis sur 1991-2010 uniquement)
Regle d'egalite : si plusieurs reglages ont le meme score, on prend le plus petit.
- Baseline, canicule : seuil 2 % des stations (4/8 vagues officielles 1991-2010 dans le top 10 ;
  2, 5, 10, 15 et 20 % font aussi 4/8).
- Baseline, froid : seuil 5 % (9/11 ; 5, 10, 15 et 30 % font aussi 9/11).
- Chaine IA (DBSCAN), grille K 25/50/100/200 km par jour, rayon 100 a 400 km, 5/10/20 voisins
  (elargie car le meilleur etait en bordure ; le score n'a pas augmente : plateau) :
  canicule : K 25, rayon 200 km, 5 voisins (6/8 ; baseline 4/8) ;
  froid : K 25, rayon 100 km, 20 voisins (8/11 ; baseline 9/11).
  Classement provisoire identique aux deux chaines (stations x duree) : la difference vient
  du seul regroupement. Details : ia/resultats/reglage_*.csv.

## Precision du 28/12/2026 (avant tout regard sur 2011-2022)
- Regle 1 precisee : un evenement ne retrouve qu'UNE vague officielle (celle avec le plus
  de jours en commun), pour qu'un evenement geant ne compte pas plusieurs vagues.
  Elle s'applique aux deux chaines ; le reglage de la baseline est donc relance.
- Egalite pour DBSCAN : la premiere combinaison dans l'ordre K, puis rayon, puis
  minimum de voisins croissants.

## Isolation Forest (IA-3), reglages fixes a l'avance (28/12/2026, avant de lancer)
- 4 criteres par evenement : nb_stations, duree_jours, intensite (moyenne des extremes),
  etendue_km (diagonale du rectangle des stations) ; 200 arbres ; graine 42.
- Apprentissage sur les evenements DBSCAN de 1991-2010 uniquement ; pas de recherche de
  reglages. Le top 10 de la chaine IA est classe par cette note.

## Resultat du reglage IA-3 et lignes de l'examen (28/12/2026, avant tout regard sur 2011-2022)
- Sur 1991-2010, Isolation Forest fait 5/8 (canicule) et 8/11 (froid), contre 6/8 et 8/11 pour
  le classement simple des memes evenements DBSCAN : il remonte des evenements rares mais petits
  (ex. 4 stations de montagne, 10-24/08/1997). Reglages NON modifies (fixes a l'avance).
- L'examen 2011-2022 rapportera 3 lignes : baseline ; chaine IA officielle (DBSCAN + Isolation
  Forest, qui seule donne le verdict, regle 5) ; DBSCAN + classement simple (information :
  apport de chaque morceau).

## Resultat de l'examen 2011-2022 (28/12/2026, lance une seule fois, commit 44bd353)
- Canicules (15 vagues) : baseline 10/15 ; IA officielle (DBSCAN + Isolation Forest) 10/15 ;
  information DBSCAN + stations x duree 10/15. Froid (indication) : 2/2 pour les trois.
- VERDICT (regle 5) : EGALITE. Le gain de l'IA n'est pas demontre.
- Limite : un evenement ne retrouve qu'une vague, donc 10/15 est le maximum d'un top 10 ;
  les trois top 10 sont parfaits et la mesure ne peut pas les departager.
- Aucun reglage n'a ete modifie apres l'examen. Les pistes d'amelioration sont des perspectives.

## Analyse exploratoire (apres l'examen, 28/12/2026)

**Cette analyse a ete faite APRES l'examen. Elle ne remplace pas le verdict officiel
(egalite) et aucun reglage officiel n'a ete change.** Script : `exploration.py`,
resultats : `resultats/exploration.csv`.

Controle : avec le top 10, le script redonne exactement les resultats officiels
(reglage et examen).

**Essai 1 - une mesure qui ne plafonne pas (top 15 et top 20, memes chaines).**

| Canicule, periode test | Top 10 | Top 15 | Top 20 |
|---|---|---|---|
| Baseline | 10/15 | 13/15 | 15/15 |
| IA (DBSCAN + Isolation Forest) | 10/15 | 12/15 | 12/15 |
| DBSCAN simple | 10/15 | 11/15 | 12/15 |

Sur la periode test, avec plus de place, la baseline retrouve le plus de vagues : DBSCAN
colle des vagues proches dans le temps. Sur la periode de reglage, c'est l'inverse
(DBSCAN simple 8/8 des le top 15, baseline 6/8). Aucune methode ne gagne sur les deux
periodes : le verdict d'egalite est confirme.

**Essai 2 - DBSCAN plus strict sur les dates (K = 100 au lieu de 25).**
Sur l'examen, l'IA passe de 12/15 a 14/15 (top 20). Mais sur la periode de reglage, les
resultats baissent (canicule top 20 : 4/8 au lieu de 7/8 ; froid top 10 : 5/11 au lieu
de 8/11). K = 100 n'est donc pas adopte : il a ete trouve en regardant l'examen et il est
moins bon sur les annees de reglage. Cet essai montre pourquoi l'examen n'est lance
qu'une seule fois.

**Limite.** En froid, la periode test ne contient que 2 vagues officielles : la precision
n'y est pas interpretable. Le froid reste une indication.
