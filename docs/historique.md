# Incidents rencontrés

## 1. Quota du namespace saturé
Lors d'un premier essai, le service `vscode-pyspark` était limité à 2 Gi de mémoire. Des services restés actifs depuis le TP du
09/11 (`polaris`, `trino` et un `vscode-pyspark` en échec) occupaient environ 1750m de CPU et 1792Mi de mémoire du quota du
namespace (limites 4 CPU / 4 Gi). Nous les avons supprimés avec `helm uninstall` ; le service a ensuite reçu une limite de 4000m
de CPU et 3800Mi de mémoire. Leçon : vérifier « Mes services » et le quota avant chaque run.

## 2. Mémoire du driver Spark
En mode local, le driver Spark reçoit 1 Go par défaut, quelle que soit la taille du pod. `src/common.sh` fixe
`SPARK_DRIVER_MEMORY=3g` pour utiliser la mémoire disponible.

## 3. Threads Spark et limite CPU
`nproc` renvoie 16 dans le pod alors que la limite est de 4 CPU : avec `local[*]`, Spark lançait 16 threads pour 4 CPU, ce
qui rendait les mesures bruitées. Le projet utilise désormais `local[4]`.

