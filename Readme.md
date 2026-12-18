# Analyse des ventes immobilières en France (DVF)

Projet d'apprentissage : Hadoop (HDFS), Spark et Docker sur les données publiques
DVF (2021-2025), soit plusieurs millions de transactions par an.

## Architecture
- HDFS : 1 NameNode, 2 DataNodes (réplication 2)
- Spark : 1 master, 2 workers

## Lancer
./scripts/01_telecharger.sh
docker compose up -d --build