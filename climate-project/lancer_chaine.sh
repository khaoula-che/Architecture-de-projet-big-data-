#!/usr/bin/env bash
# lancer_chaine.sh - relance toute la chaine, dans l'ordre :
#   0. choix des stations (D33)  1. API -> zone brute  2. Bronze  3. Silver  4. Gold
#
# Usage (depuis n'importe quel dossier) :
#   ./climate-project/lancer_chaine.sh            perimetre du config.yaml (complet : 2 888 stations, ~1 h 52)
#   ./climate-project/lancer_chaine.sh --test     10 stations seulement (~2 min) : pour developper et tester
#   ./climate-project/lancer_chaine.sh --rejouer  sans appeler l'API : reconstruit Bronze, Silver et Gold
#                                                 depuis la zone brute deja telechargee (~3 min)
#
# Chaque etape ecrit son log dans data/_meta/logs/<date_heure>/ avec sa duree.
# Si une etape echoue, la chaine s'arrete : les etapes suivantes ont besoin de son resultat.
# Une simple relance suffit ensuite (D30 : les batchs deja faits sont ignores).
# Le Gold finit en "A VERIFIER" s'il reste des KO dans la validation (35 KO documentes au
# perimetre complet, D35) : ce n'est pas une panne, la chaine se termine normalement.

set -u
cd "$(dirname "$0")"                     # dossier climate-project/

MODE="normal"
case "${1:-}" in
  --test)    MODE="test"; export PERIMETRE=test ;;
  --rejouer) MODE="rejouer" ;;
  "")        ;;
  *)         echo "Option inconnue : $1 (attendu : --test ou --rejouer)"; exit 2 ;;
esac

LOGS="data/_meta/logs/$(date +%Y%m%d_%H%M%S)_$MODE"
mkdir -p "$LOGS"

# Empecher le Mac de se mettre en veille pendant la chaine (macOS seulement)
GARDER_EVEILLE=""
command -v caffeinate > /dev/null && GARDER_EVEILLE="caffeinate -i"

lancer() {   # lancer <nom> <script> [options]
  local nom="$1"; shift
  local debut=$(date +%s)
  echo "===== $nom ====="
  $GARDER_EVEILLE python3 -u "$@" > "$LOGS/$nom.log" 2>&1
  local code=$?
  local duree=$(( $(date +%s) - debut ))
  grep -E "^Bilan|^Perimetre|^Liste ecrite" "$LOGS/$nom.log"
  echo "duree : ${duree} s   (log : $LOGS/$nom.log)"
  echo "$nom;$code;$duree" >> "$LOGS/resume.csv"
  return $code
}

echo "etape;code_sortie;duree_s" > "$LOGS/resume.csv"
echo "Mode : $MODE   (logs dans $LOGS)"

if [ "$MODE" = "normal" ] && [ "${PERIMETRE:-}" != "test" ]; then
  lancer "0_choix_stations" ingestion_batch/choisir_stations.py || { echo "ARRET : choix des stations en echec"; exit 1; }
fi
if [ "$MODE" != "rejouer" ]; then
  lancer "1_extract_api" ingestion_batch/extract_api.py || { echo "ARRET : telechargement en echec (relancer : seuls les batchs manquants seront retelecharges)"; exit 1; }
  lancer "2_bronze" ingestion_batch/load_bronze.py || { echo "ARRET : Bronze en echec"; exit 1; }
  lancer "3_silver" silver/build_silver.py || { echo "ARRET : Silver en echec"; exit 1; }
else
  lancer "2_bronze" ingestion_batch/load_bronze.py --tout || { echo "ARRET : Bronze en echec"; exit 1; }
  lancer "3_silver" silver/build_silver.py --tout || { echo "ARRET : Silver en echec"; exit 1; }
fi

if lancer "4_gold" gold/build_gold.py; then
  echo "Chaine terminee : Gold OK (0 KO)."
else
  if grep -q "^Bilan : A VERIFIER" "$LOGS/4_gold.log"; then
    echo "Chaine terminee : Gold A VERIFIER (KO de la validation, voir $LOGS/4_gold.log et le journal D35)."
  else
    echo "ARRET : Gold en echec (voir $LOGS/4_gold.log)"; exit 1
  fi
fi
