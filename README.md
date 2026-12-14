# Crunch Spark - pages vues Wikipédia FR

Dans ce TP, j'utilise PySpark et l'API RDD pour analyser les pages vues de Wikipédia française du 1er novembre 2026. Le script répond aux quatre questions demandées : pages distinctes, vues totales, top 10 des articles et regroupement par nombre de mots dans le titre.

## Lancer le projet

```bash
docker compose up -d
python telecharger.py
docker exec crunch-spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
```

Les interfaces sont disponibles sur `http://localhost:8080` pour Spark et `http://localhost:18080` pour l'historique des applications.

Pour arrêter les conteneurs :

```bash
docker compose down
```
