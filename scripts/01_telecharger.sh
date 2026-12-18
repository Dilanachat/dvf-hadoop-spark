#!/usr/bin/env bash
# Télécharge les fichiers DVF géolocalisés (un .csv.gz par année) dans donnees/.
# Usage : ./scripts/01_telecharger.sh [année ...]   (défaut : 2021 à 2025)
set -euo pipefail
cd "$(dirname "$0")/.."

BASE_URL="https://files.data.gouv.fr/geo-dvf/latest/csv"
if [ $# -eq 0 ]; then set -- 2021 2022 2023 2024 2025; fi

mkdir -p donnees
for annee in "$@"; do
  cible="donnees/dvf_${annee}.csv.gz"
  if [ -f "$cible" ]; then
    echo "$cible existe déjà, ignoré"
    continue
  fi
  echo "Téléchargement de $annee"
  # Fichier temporaire : une coupure réseau ne laisse pas de fichier tronqué.
  curl -fL --retry 3 -o "$cible.part" "$BASE_URL/$annee/full.csv.gz"
  gzip -t "$cible.part"
  mv "$cible.part" "$cible"
done
ls -lh donnees
