#!/bin/sh
# Demonstration de bout en bout. Prerequis : Docker (8 Go de RAM pour Docker, 12 conseilles).
set -e; cd "$(dirname "$0")"; run() { docker compose exec -T jupyter "$@"; }
etape() { printf '\n=== %s ===\n' "$1"; }
case "${1:-aide}" in
  installer) etape "Donnees"; mkdir -p data/raw
    [ -s data/raw/Network_Dataset.csv ] || curl -fL -o data/raw/Network_Dataset.csv https://www.kaggle.com/api/v1/datasets/download/netslabdemo/netslab-5g-oran-idd/Network_Dataset.csv
    etape "Demarrage de la pile"; docker compose up -d --build
    etape "Attente d'Elasticsearch et Kibana"
    until run python -c "import requests,os;assert requests.get(os.environ['KIBANA_URL']+'/api/status').json()['status']['overall']['level']=='available'" 2>/dev/null; do sleep 5; done
    run python src/00_index_elastic.py; run python src/05_kibana.py ;;
  notebooks) for n in 01_traitement_et_ml 02_spark; do etape "$n"; run jupytext --to ipynb notebooks/$n.py; run jupyter nbconvert --to notebook --execute --inplace notebooks/$n.ipynb; done
    etape "Modele v1"; run python src/01_modele_initial.py ;;
  live) etape "Scoring + trafic (${2:-10} min)"; S="SESSION_LIVE=$(date +%Y%m%d-%H%M%S)"   # un dossier neuf par direct
    docker compose exec -d -e "$S" jupyter python src/03_scoring_streaming.py --minutes "${2:-10}"; docker compose exec -T -e "$S" jupyter python src/02_trafic_live.py --minutes "${2:-10}" ;;
  reentrainer) run python src/04_reentrainer.py ;;
  arreter) docker compose down ;;
  *) echo "usage : ./demo.sh installer | notebooks | live [minutes] | reentrainer | arreter" ;;
esac
