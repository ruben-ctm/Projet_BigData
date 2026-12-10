# Mesures et choix techniques

Requête mesurée : top 10 des aéroports par routes sortantes, en validant les deux extrémités de chaque route quel que soit
le format. Le même résultat est vérifié pour tous les moteurs et formats (« Resultats identiques : OUI » dans
`results/04_benchmark.log`). Exécution du **08/12/2026** (09:48 UTC) sur Onyxia, service `vscode-pyspark` du namespace
`user-r-combe-tamain-ece` : limite 4 CPU et 3800Mi, Spark en `local[4]`, driver 2 Go. Un warm-up hors mesure, puis cinq exécutions
par variante dans un ordre aléatoire reproductible (`BENCH_SEED`). Source : `results/benchmark.csv`.

| Variante | Exécutions (ms) | Médiane (ms) | Min (ms) |
| --- | --- | ---: | ---: |
| Spark, Parquet, `shuffle.partitions = 8` | 1246 ; 1155 ; 971 ; 939 ; 788 | 971 | 788 |
| Spark, Parquet, `shuffle.partitions = 200` (défaut) | 734 ; 648 ; 880 ; 824 ; 929 | 824 | 648 |
| Spark, CSV brut, `shuffle.partitions = 8` | 949 ; 899 ; 745 ; 914 ; 664 | 899 | 664 |
| DuckDB, Parquet | 30 ; 38 ; 34 ; 28 ; 27 | 30 | 27 |
| DuckDB, CSV brut | 324 ; 311 ; 312 ; 297 ; 297 | 311 | 297 |
| Polars, Parquet | 23 ; 21 ; 21 ; 17 ; 16 | 21 | 16 |
| Polars, CSV brut | 37 ; 37 ; 43 ; 40 ; 36 | 37 | 36 |

Autres mesures : démarrage de la session Spark 9 231 ms ; CSV brut 3 901 269 octets contre 1 129 655 octets pour le silver
Parquet (3,5 fois plus petit).

**Lectures** (à partir des médianes et des plages d'exécutions).
- **Spark, Parquet contre CSV** (8 partitions) : 971 ms contre 899 ms : les plages d'exécutions se recouvrent, on ne conclut pas à un écart.
- **`shuffle.partitions`, 8 contre 200** : 971 ms contre 824 ms : les plages d'exécutions se recouvrent, on ne conclut pas à un écart.
- **DuckDB contre Spark sur le même Parquet** : 30 ms contre 824 ms, soit 27 fois plus
  rapide ; Spark met en plus 9,2 s à démarrer, ce qui domine sur 4 Mo.
- **DuckDB, Parquet contre CSV** : 30 ms contre 311 ms : Parquet est 10,4 fois plus rapide.
- **Polars contre DuckDB, Parquet** : 21 ms contre 30 ms : Polars est 1,4 fois plus rapide.
- **Polars, Parquet contre CSV** : 21 ms contre 37 ms : Parquet est 1,8 fois plus rapide.

**Choix retenus.** Spark pour transformer (moteur du cours, capable de passer sur plusieurs nœuds), DuckDB pour la vérification
indépendante (autre moteur, autre code), Parquet pour silver et gold.

**Alternatives écartées.**
- *Polars* : mesuré ci-dessus, du même ordre que DuckDB sur ce volume ; il reste sur une seule machine, contrairement à Spark.
- *Spark seul, sans DuckDB* : la vérification ne serait plus indépendante (même moteur, même code).
- *Trino et Polaris* : un moteur SQL distribué et un catalogue n'apportent rien sur 4 Mo et ajoutent deux services à déployer
  dans un quota de 4 CPU / 4 Gi ; non mesurés.
- *Delta ou Iceberg* : aucun besoin de transactions ni de voyage dans le temps sur un jeu chargé une seule fois ; non mesurés.

**Limites.** Cinq exécutions par variante, de quelques millisecondes à quelques centaines : le bruit compte. Voir aussi
[passage à l'échelle](echelle_x100.md).
