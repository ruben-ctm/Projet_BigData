# Et avec 100 fois plus de données ?

## Mesure sur le cluster Onyxia
`src/06_scale.sh` reprend le brut depuis S3, réplique `routes.dat` ×1, ×10 et ×100 sur le disque du service, puis
`src/scale_test.py` rejoue la même requête avec cinq exécutions (médiane) après un warm-up. À ×100 : 6 766 300 routes,
237,7 Mo en CSV et 45,2 Mo en Parquet (300 Mo de disque pour les jeux répliqués). Service `vscode-pyspark`, namespace `user-r-combe-tamain-ece`,
pod à 4 CPU maximum et 3800Mi, Spark en `local[4]` avec un driver de 2 Go, exécution du **08/12/2026** (09:57–09:58 UTC).
Traces : `results/06_scale.log`, `results/scale_test.csv`. Résultats identiques entre moteurs et formats pour chaque facteur.

| Moteur, format | ×1 | ×10 | ×100 | Croissance ×1 → ×100 |
| --- | ---: | ---: | ---: | ---: |
| DuckDB, Parquet | 162 ms | 170 ms | 305 ms | ×1,9 |
| DuckDB, CSV | 308 ms | 471 ms | 1 742 ms | ×5,7 |
| Spark, Parquet | 662 ms | 604 ms | 872 ms | ×1,3 |
| Spark, CSV | 1 046 ms | 1 074 ms | 4 100 ms | ×3,9 |

Pour un volume multiplié par 100, le temps est multiplié par 1,3 à 5,7 selon le moteur et
le format. Le Parquet encaisse mieux la charge que le CSV (taille divisée par 5,3 à ×100 : 45,2 Mo contre
237,7 Mo). À ×100, DuckDB est plus rapide que Spark dans les deux formats ; le coût fixe de démarrage de Spark n'est pas inclus dans ces médianes.

**Réserves.** Cinq exécutions par point après un warm-up, Spark limité à 4 threads : les écarts de quelques dizaines de
millisecondes ne sont pas significatifs (par exemple Spark Parquet ×10 plus rapide que ×1). Répliquer les lignes donne des données très compressibles et très
régulières : des données réelles 100 fois plus grosses auraient plus de valeurs distinctes, donc des agrégats plus coûteux.
Les temps mesurés sont des bornes basses, pas des prévisions.

## Ce qui changerait (raisonnement, non mesuré)
- **Volume** : environ 390 Mo de CSV brut pour les trois fichiers (3,9 Mo × 100), environ 113 Mo en Parquet (rapport 3,5 mesuré à ×1).
  Cela tient sur un seul nœud : le ×100 de `routes.dat` a été traité par le pod de 3800Mi sans incident.
- **Spark** : le gold est écrit en un seul fichier (`coalesce(1)`), acceptable pour quelques milliers de lignes mais à remplacer
  par une écriture partitionnée si le gold grossit.
- **Stockage** : éviter les petits fichiers ; écrire le brut directement en Parquet partitionné (par pays par exemple).
- **Qualité** : la jointure de validation sur les aéroports reste peu coûteuse tant que `airports` (1 Mo) tient en mémoire ;
  Spark la diffuserait (broadcast). Si cette table devenait aussi grosse, il faudrait une jointure distribuée.
- **Limite du service** : au-delà de quelques gigaoctets, le mode `local[4]` d'un service Onyxia ne suffirait plus ; il faudrait
  un cluster Spark avec plusieurs exécuteurs.
