# Dossier evidence

Captures prises en direct le mardi 08/12/2026 pendant le run officiel, en plein écran : heure de Paris (UTC+1) dans la barre de
menus, namespace `user-r-combe-tamain-ece` dans l'URL ou dans le prompt du terminal (pod `vscode-pyspark-468296-0`). Les journaux
`results/*.log` sont en UTC.

| N°  | Contenu                                                       | Heure (Paris) |
| --- | ------------------------------------------------------------- | ------------- |
| 01  | Onyxia, Mes services : `vscode-pyspark` et quota du namespace | 10:37         |
| 02  | Terminal : namespace, date, `nproc`, `cpu.max`, `memory.max`  | 10:45         |
| 03  | `01_ingest` : manifeste et envoi sur S3                       | 10:45         |
| 04  | `02_silver` : rapport qualité, routes valides et rejetées     | 10:47         |
| 05  | `03_gold` : top 10 des hubs                                   | 10:48         |
| 06  | `04_benchmark` : Spark, DuckDB et Polars                      | 10:49         |
| 07  | `05_verify` : contrôles indépendants                          | 10:49         |
| 08  | `06_scale` : ×1, ×10, ×100                                    | 10:58         |
| 09  | `results/steps.tsv` (six OK) et `ls -l results/`              | 10:59         |
| 10  | Onyxia, Stockage : racine du bucket                           | 10:59         |
| 11  | `openflights/raw/`                                            | 10:59         |
| 12  | `openflights/silver/`                                         | 10:59         |
| 13  | `openflights/gold/hubs/`                                      | 11:00         |
| 14  | Exemple ISL/IST : routes de l'aéroport 1701                   | 11:01         |
