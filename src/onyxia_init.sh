#!/usr/bin/env bash
# Script d'initialisation Onyxia facultatif.
# Clone le depot sur le disque du service et lance une execution unique en arriere-plan.
W="${HOME:-/home/onyxia}/work"
PROJECT="Projet_BigData"
mkdir -p "$W"
nohup setsid bash -c '
  cd "'"$W"'" && rm -rf "'"$PROJECT"'" &&
  git clone -q --depth 1 https://github.com/ruben-ctm/Projet_BigData.git &&
  cd "'"$PROJECT"'" && bash src/onyxia_run.sh
' > "$W/Projet_BigData_run.out" 2>&1 &
exit 0
