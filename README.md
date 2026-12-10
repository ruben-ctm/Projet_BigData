# Framework Big Data : hubs aériens mondiaux

## Auteurs

COMBE-TAMAIN Ruben, REVERSAT Antoine, DREAN-AVRILLON Edwin.

## Prérequis

- Compte Onyxia (Datalab) avec un bucket S3 personnel, ici `user-r-combe-tamain-ece` (par défaut, le bucket est le namespace du service).
- Service **`vscode-pyspark`** (Spark, Python 3, `aws`, `git` inclus) : CPU limite 4000m, mémoire limite 3800Mi. Spark tourne en
  `local[4]` ; mémoire du driver fixée par `SPARK_DRIVER_MEMORY` (3g par défaut dans `src/common.sh`, 2 Go lors du run officiel).
- Supprimer les autres services du namespace avant de lancer : le quota (4 CPU / 4 Gi) plafonne le pod (voir `docs/historique.md`).
- `duckdb`, `pyarrow` et `polars` sont installés au besoin par `src/common.sh` (accès réseau pip requis).

## Dataset

**OpenFlights** (airports, airlines, routes) : https://github.com/jpatokal/openflights, dossier `data/`, version figée au commit `3b0e4d8`. Licence **ODbL**.
Téléchargé le **08/12/2026** (09:45 UTC) : 81 523 lignes, **3 901 269 octets (3,9 Mo)**.
Tailles et SHA-256 : `data/raw/MANIFEST.txt`.

## Problématique

Quels aéroports sont les principaux hubs mondiaux par routes sortantes ? Quelle part des routes est invalidée par le nettoyage,
et cela modifie-t-il le classement ? Comment les temps de Spark, DuckDB et Polars évoluent-ils quand les données sont multipliées par 100 ?

## Chemins S3

- Brut : `s3://user-r-combe-tamain-ece/openflights/raw/` (3 `.dat` + `MANIFEST.txt`).
- Silver : `s3://user-r-combe-tamain-ece/openflights/silver/` (`airports`, `airlines`, `routes`, `routes_rejected`, `quality_report`).
- Gold : `s3://user-r-combe-tamain-ece/openflights/gold/hubs/`.

## Reproduire

0. **Onyxia** : Catalogue de services → `vscode-pyspark` → régler CPU/mémoire (ci-dessus) → Lancer → Ouvrir, puis, dans un terminal :
```bash
git clone https://github.com/ruben-ctm/Projet_BigData.git && cd Projet_BigData
bash src/run_all.sh        # les 6 étapes ; les traces datées vont dans results/
```
1. Étapes : `01_ingest` (téléchargement, manifeste, envoi S3) → `02_silver` (Spark) → `03_gold` (Spark) → `04_benchmark`
   (Spark, DuckDB, Polars) → `05_verify` (DuckDB, indépendant) → `06_scale` (×1, ×10, ×100).
2. **Sortie attendue** : chaque étape se termine par `FIN <étape>`, puis `results/steps.tsv` liste six `OK` ;
   `02_silver` affiche `SILVER OK routes_valides=66771 routes_rejetees=892`, `03_gold` `GOLD OK hubs=3199`,
   `05_verify` `VERIFICATION : 7/7 controles OK`.
3. **Durée** : 4 min 19 s de calcul pour les six étapes (run du 08/12/2026, `results/*.log`).
4. **Redémarrer une étape** : `STEPS="05_verify" bash src/run_all.sh` (accepte plusieurs étapes). Les journaux s'ajoutent à la
   suite ; pour repartir propre, supprimer `results/<étape>.log` d'abord. `01_ingest` réécrit le brut sur S3 ; `02` et `03` écrasent silver et gold.
   Variables : `BUCKET`, `PREFIX`, `RESULTS_DIR`, `BENCH_RUNS=5`, `BENCH_SEED`, `SPARK_MAX_FACTOR=100`, `SPARK_DRIVER_MEMORY`.
   `data/raw/*.dat` est ignoré par Git.
5. **Depuis un autre namespace** : `RESULTS_DIR=results/mon_run bash src/run_all.sh` (le bucket par défaut est celui du namespace).
6. **Documentation** : `python3 src/make_docs.py all` régénère `docs/` et ce README à partir de `results/`.

## Résultats (run du 08/12/2026)

67 663 routes : 66 771 valides, 892 rejetées (1,32 %) ; ATL en tête avec 915 routes
sortantes (217 destinations distinctes). Rapport : [PDF](report/RapportProjet_COMBE-TAMAIN_REVERSAT_DREAN-AVRILLON.pdf).
Détails : [qualité](docs/qualite.md), [mesures](docs/mesures.md), [pipeline](docs/pipeline.md), [×100](docs/echelle_x100.md),
[incidents](docs/historique.md). Preuves : [evidence/](evidence/), [results/](results/). Tests : `python3 -m unittest discover -s tests`.
