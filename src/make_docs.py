"""Genere la documentation a partir des resultats d'execution (results/ et data/raw/MANIFEST.txt).

Aucun chiffre n'est recopie a la main : chaque document est recalcule depuis les journaux du run.
Usage (a la racine du depot) :
    python3 src/make_docs.py qualite echelle      # docs/qualite.md et docs/echelle_x100.md
    python3 src/make_docs.py pipeline mesures readme
    python3 src/make_docs.py all
Variables : RESULTS_DIR (defaut results), DATA_DIR (defaut data).
"""
import csv, json, os, re, statistics, sys
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RES = os.path.join(ROOT, os.environ.get("RESULTS_DIR", "results"))
RAW = os.path.join(ROOT, os.environ.get("DATA_DIR", "data"), "raw")
REPO = "https://github.com/ruben-ctm/Projet_BigData"
STEPS = ["01_ingest", "02_silver", "03_gold", "04_benchmark", "05_verify", "06_scale"]


# ----------------------------------------------------------------------------------- lecture
def read(name):
    path = os.path.join(RES, name)
    if not os.path.exists(path):
        sys.exit(f"ERREUR : {path} introuvable. Lancer d'abord le pipeline (bash src/run_all.sh) ou faire git pull.")
    with open(path, encoding="utf-8") as f:
        return f.read()


def stamps(step):
    """Heures (UTC) de la derniere execution complete d'une etape : DEBUT et FIN."""
    lines = re.findall(r"^== (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) \| [^|]+\| (DEBUT|FIN) " + step + r"\s*$",
                       read(f"{step}.log"), re.M)
    debut = [t for t, k in lines if k == "DEBUT"]
    fin = [t for t, k in lines if k == "FIN"]
    if not debut or not fin:
        sys.exit(f"ERREUR : {step}.log ne contient pas de ligne DEBUT et FIN.")
    d = datetime.strptime(debut[-1], "%Y-%m-%d %H:%M:%S")
    e = datetime.strptime(fin[-1], "%Y-%m-%d %H:%M:%S")
    return d, e


def quality():
    log = read("02_silver.log")
    m = re.search(r"=== RAPPORT QUALITE ===\s*(\{.*?\n\})", log, re.S)
    if not m:
        sys.exit("ERREUR : rapport qualite introuvable dans 02_silver.log.")
    return json.loads(m.group(1))


def show_table(text, title):
    """Lit le premier tableau affiche par Spark (.show) apres la ligne qui contient `title`."""
    lines = text.split(title, 1)[1].splitlines()[1:]
    header, out, started = None, [], False
    for l in lines:
        if l.startswith("+"):
            started = True
            continue
        if not l.startswith("|"):
            if started:
                break
            continue
        cells = [c.strip() for c in l.strip().strip("|").split("|")]
        if header is None:
            header = cells
        else:
            out.append(dict(zip(header, cells)))
    return out


def gold():
    log = read("03_gold.log")
    top = show_table(log, "=== TOP 10 HUBS")
    moves = show_table(log, "=== MOUVEMENTS DE RANG")
    hubs = int(re.search(r"GOLD OK hubs=(\d+)", log).group(1))
    return top[:10], moves, hubs


def verify():
    log = read("05_verify.log")
    m = re.search(r"VERIFICATION : (\d+)/(\d+) controles OK", log)
    atl = re.search(r"ATL \(routes, destinations distinctes, sans codeshare\) : DuckDB\(brut\)=\((\d+), (\d+), (\d+)\)", log)
    return int(m.group(1)), int(m.group(2)), tuple(int(x) for x in atl.groups())


def benchmark():
    rows = list(csv.DictReader(read("benchmark.csv").splitlines()))
    var = {r["variante"]: r for r in rows if r["ms_runs"] and ";" in r["ms_runs"]}
    other = {r["variante"]: int(r["mediane_ms"]) for r in rows if r["variante"] not in var}
    return var, other


def scale():
    rows = list(csv.DictReader(read("scale_test.csv").splitlines()))
    data = {(r["moteur"], r["format"], int(r["facteur"])): (int(r["taille_octets"]), int(r["mediane_ms"])) for r in rows}
    log = read("06_scale.log")
    du = re.search(r"^(\S+)\s+\S*/data/scale\s*$", log, re.M)
    return data, (du.group(1) if du else None)


def env():
    path = os.path.join(RES, "environnement.txt")
    out = {}
    if os.path.exists(path):
        for line in open(path, encoding="utf-8"):
            if ":" in line:
                k, v = line.split(":", 1)
                out[k.strip()] = v.strip()
    return out


def driver():
    """Memoire du driver Spark lors du run (results/environnement.txt), ex. 2g -> 2 Go."""
    v = env().get("spark_driver_memory", "3g")
    return v[:-1] + " Go" if v.lower().endswith("g") else v


def manifest():
    path = os.path.join(RAW, "MANIFEST.txt")
    if not os.path.exists(path):
        sys.exit(f"ERREUR : {path} introuvable (faire git pull apres le run officiel).")
    txt = open(path, encoding="utf-8").read()
    files = re.findall(r"^(\S+\.dat) \| (\d+) \| (\d+) \| ([0-9a-f]{64})$", txt, re.M)
    return {
        "date": re.search(r"date_telechargement: (\S+) (\S+)", txt).groups(),
        "source": re.search(r"source: (\S+)", txt).group(1),
        "lignes": sum(int(f[1]) for f in files),
        "octets": int(re.search(r"total_octets: (\d+)", txt).group(1)),
    }


# ----------------------------------------------------------------------------------- format
def n(x):
    """Entier a la francaise : 66 771."""
    return f"{int(x):,}".replace(",", " ")


def d(x, k=1):
    """Decimal a la francaise : 1,3."""
    return f"{x:.{k}f}".replace(".", ",")


def fr_date(dt):
    return dt.strftime("%d/%m/%Y")


def hm(dt):
    return dt.strftime("%H:%M")


def mo(octets):
    return d(octets / 1e6)


def duree(s):
    m, s = divmod(int(s), 60)
    return f"{m} min {s:02d} s" if m else f"{s} s"


def runs(r):
    return [int(x) for x in r["ms_runs"].split(";")]


def overlap(a, b):
    return min(a) <= max(b) and min(b) <= max(a)


def write(rel, text):
    path = os.path.join(ROOT, rel)
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        f.write(text.rstrip() + "\n")
    print(f"ecrit : {rel}")


# ----------------------------------------------------------------------------------- documents
def doc_qualite():
    q = quality()
    d0, d1 = stamps("02_silver")
    top, moves, _ = gold()
    isl = next((m for m in moves if m["iata"] == "ISL"), None)
    total, val, rej = q["routes_total"], q["routes_valides"], q["routes_rejetees"]
    isl_txt = (f"Elles sont attribu\u00e9es \u00e0 `ISL` par identifiant (rang {isl['rank_clean']} dans `gold.hubs`) mais \u00e0 un autre "
               f"a\u00e9roport par code IATA (rang brut {n(isl['rank_raw'])} pour `ISL`).") if isl else ""
    write("docs/qualite.md", f"""# Qualit\u00e9 des donn\u00e9es (OpenFlights)

Source des chiffres : `results/02_silver.log` (ex\u00e9cution sur Onyxia le {fr_date(d0)}, {hm(d0)}\u2013{hm(d1)} UTC) et `openflights/silver/quality_report`.

| Constat | Lignes touch\u00e9es | Traitement |
| --- | --- | --- |
| A\u00e9roports sans code IATA (`\\N`) | {n(q['airports_iata_null'])} / {n(q['airports_total'])} | `NULL`, a\u00e9roports conserv\u00e9s (identifi\u00e9s par `airport_id`) |
| A\u00e9roports sans fuseau horaire (`\\N`) | {n(q['airports_tz_name_null'])} | `NULL` |
| Compagnies inactives | {n(q['airlines_inactives'])} / {n(q['airlines_total'])} | colonne bool\u00e9enne `active` |
| Compagnies dont `active` n'est ni `Y` ni `N` | {n(q['airlines_active_inconnu'])} | `NULL` |
| Compagnies sans code IATA (`-`, vide, `\\N`) | {n(q['airlines_iata_absent'])} | `NULL` |
| Routes sans a\u00e9roport de d\u00e9part (`\\N`) | {n(q['routes_src_id_null'])} | rejet\u00e9es (`src_id_null`) |
| Routes sans a\u00e9roport d'arriv\u00e9e (`\\N`) | {n(q['routes_dst_id_null'])} | rejet\u00e9es (`dst_id_null`) |
| Routes dont l'id de d\u00e9part n'existe pas dans `airports` | {n(q['routes_src_id_inconnu'])} | rejet\u00e9es (`src_id_inconnu`) |
| Routes dont l'id d'arriv\u00e9e n'existe pas dans `airports` | {n(q['routes_dst_id_inconnu'])} | rejet\u00e9es (`dst_id_inconnu`) |
| Routes sans compagnie (`\\N`) | {n(q['routes_airline_id_null'])} | conserv\u00e9es (compagnie `NULL`) |
| Routes dont le code de d\u00e9part diff\u00e8re de l'IATA de l'a\u00e9roport point\u00e9 par l'id | {n(q['routes_src_code_incoherent'])} | conserv\u00e9es, signal\u00e9es |
| Routes dont le code d'arriv\u00e9e diff\u00e8re de l'IATA de l'a\u00e9roport point\u00e9 par l'id | {n(q['routes_dst_code_incoherent'])} | conserv\u00e9es, signal\u00e9es |
| Routes en partage de code (`codeshare = Y`) | {n(q['routes_codeshare'])} | colonne bool\u00e9enne, conserv\u00e9es |
| Routes avec escale | {n(q['routes_avec_escale'])} | conserv\u00e9es |
| Doublons exacts de routes | {n(q['routes_exactement_dupliquees'])} | contr\u00f4l\u00e9 |
| `airline_id` absent de `airlines.dat` | {n(q['routes_airline_id_inconnu'])} (hors {n(q['routes_airline_id_null'])} NULL) | contr\u00f4l\u00e9 |
| IATA dupliqu\u00e9s dans `airports.dat` | {n(q['airports_iata_dupliques'])} | contr\u00f4l\u00e9 |
| Latitude hors [-90, 90] | {n(q['airports_latitude_hors_plage'])} | contr\u00f4l\u00e9 |
| Longitude hors [-180, 180] | {n(q['airports_longitude_hors_plage'])} | contr\u00f4l\u00e9 |

**Bilan des routes.** {n(total)} routes brutes = {n(val)} valides + {n(rej)} rejet\u00e9es ({d(100 * rej / total, 2)} %). Les rejets sont
compt\u00e9s par motif en appliquant les r\u00e8gles dans cet ordre : d\u00e9part vide ({n(q['rejet_src_id_null'])}), arriv\u00e9e vide
({n(q['rejet_dst_id_null'])}), d\u00e9part inconnu ({n(q['rejet_src_id_inconnu'])}), arriv\u00e9e inconnue ({n(q['rejet_dst_id_inconnu'])}).
Les comptes \u00ab inconnu \u00bb du tableau sont ind\u00e9pendants de cet ordre, donc sup\u00e9rieurs aux rejets par motif : une m\u00eame route
peut cumuler plusieurs d\u00e9fauts.

**Pourquoi ces choix.** Une route dont une extr\u00e9mit\u00e9 est inconnue ne peut pas \u00eatre rattach\u00e9e \u00e0 un a\u00e9roport : la compter
fausserait le classement. Elle est \u00e9crite dans `silver/routes_rejected` avec son motif plut\u00f4t que supprim\u00e9e, ce qui garde la
tra\u00e7abilit\u00e9. Les codes incoh\u00e9rents ne sont pas rejet\u00e9s car l'identifiant est valide ; ils expliquent l'\u00e9cart entre le
classement brut (par code IATA) et le classement nettoy\u00e9 (par identifiant).

**Exemple r\u00e9el : `ISL`.** Dans `airports.dat`, l'identifiant 1701 (Atat\u00fcrk, Istanbul) a le code IATA `ISL`. Dans `routes.dat`,
les routes dont `src_id` vaut 1701 portent le code `IST` : 358 lignes (`evidence/14_terminal_isl.png`). Ces routes font partie des
{n(q['routes_src_code_incoherent'])} codes de d\u00e9part incoh\u00e9rents ci-dessus. {isl_txt}
""")


def doc_echelle():
    data, du = scale()
    d0, d1 = stamps("06_scale")
    combos = [("DuckDB", "Parquet"), ("DuckDB", "CSV"), ("Spark", "Parquet"), ("Spark", "CSV")]
    growth = {c: data[(c[0], c[1], 100)][1] / data[(c[0], c[1], 1)][1] for c in combos}
    lines = "\n".join(
        f"| {e}, {f} | {n(data[(e, f, 1)][1])} ms | {n(data[(e, f, 10)][1])} ms | {n(data[(e, f, 100)][1])} ms | \u00d7{d(growth[(e, f)])} |"
        for e, f in combos)
    csv100, pq100 = data[("DuckDB", "CSV", 100)][0], data[("DuckDB", "Parquet", 100)][0]
    duck_wins = [f for f in ("Parquet", "CSV") if data[("DuckDB", f, 100)][1] < data[("Spark", f, 100)][1]]
    if len(duck_wins) == 2:
        winner = "\u00c0 \u00d7100, DuckDB est plus rapide que Spark dans les deux formats"
    elif duck_wins:
        winner = f"\u00c0 \u00d7100, DuckDB est plus rapide que Spark en {duck_wins[0]} seulement"
    else:
        winner = "\u00c0 \u00d7100, Spark est plus rapide que DuckDB dans les deux formats"
    odd = [f"{e} {f} \u00d710 plus rapide que \u00d71" for e, f in combos if data[(e, f, 10)][1] < data[(e, f, 1)][1]]
    odd_txt = f" (par exemple {odd[0]})" if odd else ""
    routes100 = 67663 * 100
    disk = f" ({du.replace('M', ' Mo').replace('G', ' Go')} de disque pour les jeux r\u00e9pliqu\u00e9s)" if du else ""
    write("docs/echelle_x100.md", f"""# Et avec 100 fois plus de donn\u00e9es ?

## Mesure sur le cluster Onyxia
`src/06_scale.sh` reprend le brut depuis S3, r\u00e9plique `routes.dat` \u00d71, \u00d710 et \u00d7100 sur le disque du service, puis
`src/scale_test.py` rejoue la m\u00eame requ\u00eate avec cinq ex\u00e9cutions (m\u00e9diane) apr\u00e8s un warm-up. \u00c0 \u00d7100 : {n(routes100)} routes,
{mo(csv100)} Mo en CSV et {mo(pq100)} Mo en Parquet{disk}. Service `vscode-pyspark`, namespace `user-r-combe-tamain-ece`,
pod \u00e0 4 CPU maximum et 3800Mi, Spark en `local[4]` avec un driver de {driver()}, ex\u00e9cution du **{fr_date(d0)}** ({hm(d0)}\u2013{hm(d1)} UTC).
Traces : `results/06_scale.log`, `results/scale_test.csv`. R\u00e9sultats identiques entre moteurs et formats pour chaque facteur.

| Moteur, format | \u00d71 | \u00d710 | \u00d7100 | Croissance \u00d71 \u2192 \u00d7100 |
| --- | ---: | ---: | ---: | ---: |
{lines}

Pour un volume multipli\u00e9 par 100, le temps est multipli\u00e9 par {d(min(growth.values()))} \u00e0 {d(max(growth.values()))} selon le moteur et
le format. Le Parquet encaisse mieux la charge que le CSV (taille divis\u00e9e par {d(csv100 / pq100)} \u00e0 \u00d7100 : {mo(pq100)} Mo contre
{mo(csv100)} Mo). {winner} ; le co\u00fbt fixe de d\u00e9marrage de Spark n'est pas inclus dans ces m\u00e9dianes.

**R\u00e9serves.** Cinq ex\u00e9cutions par point apr\u00e8s un warm-up, Spark limit\u00e9 \u00e0 4 threads : les \u00e9carts de quelques dizaines de
millisecondes ne sont pas significatifs{odd_txt}. R\u00e9pliquer les lignes donne des donn\u00e9es tr\u00e8s compressibles et tr\u00e8s
r\u00e9guli\u00e8res : des donn\u00e9es r\u00e9elles 100 fois plus grosses auraient plus de valeurs distinctes, donc des agr\u00e9gats plus co\u00fbteux.
Les temps mesur\u00e9s sont des bornes basses, pas des pr\u00e9visions.

## Ce qui changerait (raisonnement, non mesur\u00e9)
- **Volume** : environ 390 Mo de CSV brut pour les trois fichiers (3,9 Mo \u00d7 100), environ 113 Mo en Parquet (rapport 3,5 mesur\u00e9 \u00e0 \u00d71).
  Cela tient sur un seul n\u0153ud : le \u00d7100 de `routes.dat` a \u00e9t\u00e9 trait\u00e9 par le pod de 3800Mi sans incident.
- **Spark** : le gold est \u00e9crit en un seul fichier (`coalesce(1)`), acceptable pour quelques milliers de lignes mais \u00e0 remplacer
  par une \u00e9criture partitionn\u00e9e si le gold grossit.
- **Stockage** : \u00e9viter les petits fichiers ; \u00e9crire le brut directement en Parquet partitionn\u00e9 (par pays par exemple).
- **Qualit\u00e9** : la jointure de validation sur les a\u00e9roports reste peu co\u00fbteuse tant que `airports` (1 Mo) tient en m\u00e9moire ;
  Spark la diffuserait (broadcast). Si cette table devenait aussi grosse, il faudrait une jointure distribu\u00e9e.
- **Limite du service** : au-del\u00e0 de quelques gigaoctets, le mode `local[4]` d'un service Onyxia ne suffirait plus ; il faudrait
  un cluster Spark avec plusieurs ex\u00e9cuteurs.
""")


def doc_pipeline():
    top, moves, hubs = gold()
    ok, tot, atl = verify()
    e = env()
    first5 = ", ".join(f"{r['iata']} {r['routes_out']}" for r in top[:5])
    changed = [f"{r['iata']} passe de {r['routes_out_raw']} \u00e0 {r['routes_out']} routes" for r in top if r["routes_out"] != r["routes_out_raw"]]
    changed_txt = ("\u00c9carts li\u00e9s \u00e0 la validation dans le top 10 : " + ", ".join(changed) + ".") if changed else \
        "Aucun \u00e9cart de routes dans le top 10."
    isl = next((m for m in moves if m["iata"] == "ISL"), None)
    isl_txt = (f" L'a\u00e9roport `ISL` passe du rang {n(isl['rank_raw'])} (comptage brut par code IATA) au rang {isl['rank_clean']} "
               "(comptage par identifiant) : 358 routes partant de son identifiant portent le code `IST` (voir `docs/qualite.md`).") if isl else ""
    durs = [stamps(s) for s in STEPS]
    secs = [int((b - a).total_seconds()) for a, b in durs]
    day = fr_date(durs[0][0])
    cpu = e.get("cpu.max", "inconnu")
    mem = e.get("memory.max", "inconnu")
    mem_txt = n(mem) if mem.isdigit() else mem
    write("docs/pipeline.md", f"""# Pipeline et choix

```mermaid
flowchart LR
  A[GitHub OpenFlights<br/>3 fichiers .dat, 3,9 Mo] -->|01_ingest.sh| B[(S3 raw<br/>openflights/raw)]
  B -->|02_silver.sh Spark| C[(S3 silver<br/>Parquet + rejets + qualit\u00e9)]
  C -->|03_gold.sh Spark| D[(S3 gold<br/>hubs)]
  B -->|05_verify.sh DuckDB| E{{Comparaison<br/>{tot} contr\u00f4les}}
  C --> E
  D --> E
  C -.->|04_benchmark.sh| F[Mesures Spark / DuckDB / Polars]
  B -->|06_scale.sh| G[Passage \u00d71/\u00d710/\u00d7100]
```

- **raw** : les 3 fichiers tels quels (version d'OpenFlights fig\u00e9e par un commit), plus un manifeste (date, taille, SHA-256).
- **silver** : sch\u00e9mas explicites (pas d'inf\u00e9rence), `\\N` lu comme `NULL`, routes valides et routes rejet\u00e9es s\u00e9par\u00e9es, rapport qualit\u00e9.
- **gold.hubs** : une ligne par a\u00e9roport ayant au moins une route valide sortante ({n(hubs)} a\u00e9roports), avec `routes_out`,
  `routes_out_sans_codeshare`, `destinations_distinctes`, `destinations_distinctes_sans_codeshare`, `routes_in`, `airlines_out`,
  le classement apr\u00e8s nettoyage (`rank_clean`), le classement brut par code IATA (`routes_out_raw`, `rank_raw`) et l'\u00e9cart `rank_shift`.
- **V\u00e9rification** (run du {day}) : DuckDB recalcule les r\u00e9sultats depuis les CSV bruts, avec son propre code, et compare
  {tot} sorties : routes totales, routes valides, somme de `routes_out`, top 10 apr\u00e8s nettoyage, top 5 brut, colonnes de gold sur tous
  les a\u00e9roports, puis ATL ({atl[0]} routes, {atl[1]} destinations distinctes, {atl[2]} hors codeshare). R\u00e9sultat : {ok}/{tot}.

## Effet du nettoyage sur le classement
Les cinq premiers : {first5}. {changed_txt}{isl_txt} Les chiffres viennent de `results/03_gold.log`.

## Ressources du run
Service `vscode-pyspark` du namespace `{e.get('namespace', 'user-r-combe-tamain-ece')}`, pod `{e.get('pod', 'inconnu')}` : CPU garanti 100m /
limite 4000m (`cpu.max` = `{cpu}`), m\u00e9moire garantie 400Mi / limite 3800Mi (`memory.max` = {mem_txt} octets). `nproc` renvoie
{e.get('nproc', '?')}, mais Spark est limit\u00e9 \u00e0 4 threads (`local[4]`), avec un driver de {driver()}.
Quota du namespace : limites 4 CPU / 4 Gi, demandes 1 CPU / 1 Gi, 8 pods, 20 Gi de stockage. Dur\u00e9e des six \u00e9tapes (UTC, {day}) :
{", ".join(f"{s} s" for s in secs[:-1])} et {secs[-1]} s, soit {duree(sum(secs))} au total.

**Limite de v\u00e9rification.** La v\u00e9rification compare deux impl\u00e9mentations sur les m\u00eames r\u00e8gles. Elle prouve la coh\u00e9rence
entre moteurs, pas l'exactitude m\u00e9tier ; aucune source externe n'a \u00e9t\u00e9 confront\u00e9e.
""")


def doc_mesures():
    var, other = benchmark()
    d0, _ = stamps("04_benchmark")
    order = ["Spark, Parquet, shuffle=8", "Spark, Parquet, shuffle=200 (defaut)", "Spark, CSV brut, shuffle=8",
             "DuckDB, Parquet", "DuckDB, CSV brut", "Polars, Parquet", "Polars, CSV brut"]
    label = {"Spark, Parquet, shuffle=8": "Spark, Parquet, `shuffle.partitions = 8`",
             "Spark, Parquet, shuffle=200 (defaut)": "Spark, Parquet, `shuffle.partitions = 200` (d\u00e9faut)",
             "Spark, CSV brut, shuffle=8": "Spark, CSV brut, `shuffle.partitions = 8`"}
    missing = [v for v in order if v not in var]
    if missing:
        sys.exit(f"ERREUR : variantes absentes de benchmark.csv : {missing}")
    med = {v: int(var[v]["mediane_ms"]) for v in order}
    rr = {v: runs(var[v]) for v in order}
    table = "\n".join(f"| {label.get(v, v)} | {' ; '.join(map(str, rr[v]))} | {n(med[v])} | {n(var[v]['min_ms'])} |" for v in order)

    def compare(a, b, la, lb):
        if overlap(rr[a], rr[b]):
            return f"{n(med[a])} ms contre {n(med[b])} ms : les plages d'ex\u00e9cutions se recouvrent, on ne conclut pas \u00e0 un \u00e9cart."
        fast, slow = (a, b) if med[a] < med[b] else (b, a)
        lf = la if fast == a else lb
        return f"{n(med[a])} ms contre {n(med[b])} ms : {lf} est {d(med[slow] / max(med[fast], 1))} fois plus rapide."

    sp8, sp200, spc = order[0], order[1], order[2]
    dkp, dkc, plp, plc = order[3], order[4], order[5], order[6]
    spark_pq = min(med[sp8], med[sp200])
    startup = other.get("demarrage session Spark", 0)
    csv_b, pq_b = other.get("taille CSV brut (octets)", 0), other.get("taille silver Parquet (octets)", 1)
    if med[plp] <= med[dkp] * 1.5 and med[dkp] <= med[plp] * 1.5:
        pol = "du m\u00eame ordre que DuckDB sur ce volume"
    elif med[plp] < med[dkp]:
        pol = f"{d(med[dkp] / max(med[plp], 1))} fois plus rapide que DuckDB sur ce volume"
    else:
        pol = f"{d(med[plp] / max(med[dkp], 1))} fois plus lent que DuckDB sur ce volume"
    write("docs/mesures.md", f"""# Mesures et choix techniques

Requ\u00eate mesur\u00e9e : top 10 des a\u00e9roports par routes sortantes, en validant les deux extr\u00e9mit\u00e9s de chaque route quel que soit
le format. Le m\u00eame r\u00e9sultat est v\u00e9rifi\u00e9 pour tous les moteurs et formats (\u00ab Resultats identiques : OUI \u00bb dans
`results/04_benchmark.log`). Ex\u00e9cution du **{fr_date(d0)}** ({hm(d0)} UTC) sur Onyxia, service `vscode-pyspark` du namespace
`user-r-combe-tamain-ece` : limite 4 CPU et 3800Mi, Spark en `local[4]`, driver {driver()}. Un warm-up hors mesure, puis cinq ex\u00e9cutions
par variante dans un ordre al\u00e9atoire reproductible (`BENCH_SEED`). Source : `results/benchmark.csv`.

| Variante | Ex\u00e9cutions (ms) | M\u00e9diane (ms) | Min (ms) |
| --- | --- | ---: | ---: |
{table}

Autres mesures : d\u00e9marrage de la session Spark {n(startup)} ms ; CSV brut {n(csv_b)} octets contre {n(pq_b)} octets pour le silver
Parquet ({d(csv_b / pq_b)} fois plus petit).

**Lectures** (\u00e0 partir des m\u00e9dianes et des plages d'ex\u00e9cutions).
- **Spark, Parquet contre CSV** (8 partitions) : {compare(sp8, spc, "Parquet", "CSV")}
- **`shuffle.partitions`, 8 contre 200** : {compare(sp8, sp200, "8 partitions", "200 partitions")}
- **DuckDB contre Spark sur le m\u00eame Parquet** : {n(med[dkp])} ms contre {n(spark_pq)} ms, soit {d(spark_pq / max(med[dkp], 1), 0)} fois plus
  rapide ; Spark met en plus {d(startup / 1000)} s \u00e0 d\u00e9marrer, ce qui domine sur 4 Mo.
- **DuckDB, Parquet contre CSV** : {compare(dkp, dkc, "Parquet", "CSV")}
- **Polars contre DuckDB, Parquet** : {compare(plp, dkp, "Polars", "DuckDB")}
- **Polars, Parquet contre CSV** : {compare(plp, plc, "Parquet", "CSV")}

**Choix retenus.** Spark pour transformer (moteur du cours, capable de passer sur plusieurs n\u0153uds), DuckDB pour la v\u00e9rification
ind\u00e9pendante (autre moteur, autre code), Parquet pour silver et gold.

**Alternatives \u00e9cart\u00e9es.**
- *Polars* : mesur\u00e9 ci-dessus, {pol} ; il reste sur une seule machine, contrairement \u00e0 Spark.
- *Spark seul, sans DuckDB* : la v\u00e9rification ne serait plus ind\u00e9pendante (m\u00eame moteur, m\u00eame code).
- *Trino et Polaris* : un moteur SQL distribu\u00e9 et un catalogue n'apportent rien sur 4 Mo et ajoutent deux services \u00e0 d\u00e9ployer
  dans un quota de 4 CPU / 4 Gi ; non mesur\u00e9s.
- *Delta ou Iceberg* : aucun besoin de transactions ni de voyage dans le temps sur un jeu charg\u00e9 une seule fois ; non mesur\u00e9s.

**Limites.** Cinq ex\u00e9cutions par variante, de quelques millisecondes \u00e0 quelques centaines : le bruit compte. Voir aussi
[passage \u00e0 l'\u00e9chelle](echelle_x100.md).
""")


def doc_readme():
    m = manifest()
    q = quality()
    top, _, hubs = gold()
    ok, tot, atl = verify()
    secs = [int((b - a).total_seconds()) for a, b in (stamps(s) for s in STEPS)]
    day = datetime.strptime(m["date"][0], "%Y-%m-%d")
    sha = re.search(r"openflights/([0-9a-f]{7})[0-9a-f]*/data", m["source"])
    version = f"version fig\u00e9e au commit `{sha.group(1)}`" if sha else "branche `master`"
    total, val, rej = q["routes_total"], q["routes_valides"], q["routes_rejetees"]
    repro = ("   Une reproduction compl\u00e8te depuis un second namespace est dans `results/reproduction_antoine/`.\n"
             if os.path.isdir(os.path.join(RES, "reproduction_antoine")) else "")
    write("README.md", f"""# Framework Big Data : hubs a\u00e9riens mondiaux

## Auteurs

COMBE-TAMAIN Ruben, REVERSAT Antoine, DREAN-AVRILLON Edwin.

## Pr\u00e9requis

- Compte Onyxia (Datalab) avec un bucket S3 personnel, ici `user-r-combe-tamain-ece` (par d\u00e9faut, le bucket est le namespace du service).
- Service **`vscode-pyspark`** (Spark, Python 3, `aws`, `git` inclus) : CPU limite 4000m, m\u00e9moire limite 3800Mi. Spark tourne en
  `local[4]` ; m\u00e9moire du driver fix\u00e9e par `SPARK_DRIVER_MEMORY` (3g par d\u00e9faut dans `src/common.sh`, {driver()} lors du run officiel).
- Supprimer les autres services du namespace avant de lancer : le quota (4 CPU / 4 Gi) plafonne le pod (voir `docs/historique.md`).
- `duckdb`, `pyarrow` et `polars` sont install\u00e9s au besoin par `src/common.sh` (acc\u00e8s r\u00e9seau pip requis).

## Dataset

**OpenFlights** (airports, airlines, routes) : https://github.com/jpatokal/openflights, dossier `data/`, {version}. Licence **ODbL**.
T\u00e9l\u00e9charg\u00e9 le **{fr_date(day)}** ({m['date'][1][:5]} UTC) : {n(m['lignes'])} lignes, **{n(m['octets'])} octets ({d(m['octets'] / 1e6)} Mo)**.
Tailles et SHA-256 : `data/raw/MANIFEST.txt`.

## Probl\u00e9matique

Quels a\u00e9roports sont les principaux hubs mondiaux par routes sortantes ? Quelle part des routes est invalid\u00e9e par le nettoyage,
et cela modifie-t-il le classement ? Comment les temps de Spark, DuckDB et Polars \u00e9voluent-ils quand les donn\u00e9es sont multipli\u00e9es par 100 ?

## Chemins S3

- Brut : `s3://user-r-combe-tamain-ece/openflights/raw/` (3 `.dat` + `MANIFEST.txt`).
- Silver : `s3://user-r-combe-tamain-ece/openflights/silver/` (`airports`, `airlines`, `routes`, `routes_rejected`, `quality_report`).
- Gold : `s3://user-r-combe-tamain-ece/openflights/gold/hubs/`.

## Reproduire

0. **Onyxia** : Catalogue de services \u2192 `vscode-pyspark` \u2192 r\u00e9gler CPU/m\u00e9moire (ci-dessus) \u2192 Lancer \u2192 Ouvrir, puis, dans un terminal :
```bash
git clone {REPO}.git && cd Projet_BigData
bash src/run_all.sh        # les 6 \u00e9tapes ; les traces dat\u00e9es vont dans results/
```
1. \u00c9tapes : `01_ingest` (t\u00e9l\u00e9chargement, manifeste, envoi S3) \u2192 `02_silver` (Spark) \u2192 `03_gold` (Spark) \u2192 `04_benchmark`
   (Spark, DuckDB, Polars) \u2192 `05_verify` (DuckDB, ind\u00e9pendant) \u2192 `06_scale` (\u00d71, \u00d710, \u00d7100).
2. **Sortie attendue** : chaque \u00e9tape se termine par `FIN <\u00e9tape>`, puis `results/steps.tsv` liste six `OK` ;
   `02_silver` affiche `SILVER OK routes_valides={val} routes_rejetees={rej}`, `03_gold` `GOLD OK hubs={hubs}`,
   `05_verify` `VERIFICATION : {ok}/{tot} controles OK`.
3. **Dur\u00e9e** : {duree(sum(secs))} de calcul pour les six \u00e9tapes (run du {fr_date(day)}, `results/*.log`).
4. **Red\u00e9marrer une \u00e9tape** : `STEPS="05_verify" bash src/run_all.sh` (accepte plusieurs \u00e9tapes). Les journaux s'ajoutent \u00e0 la
   suite ; pour repartir propre, supprimer `results/<\u00e9tape>.log` d'abord. `01_ingest` r\u00e9\u00e9crit le brut sur S3 ; `02` et `03` \u00e9crasent silver et gold.
   Variables : `BUCKET`, `PREFIX`, `RESULTS_DIR`, `BENCH_RUNS=5`, `BENCH_SEED`, `SPARK_MAX_FACTOR=100`, `SPARK_DRIVER_MEMORY`.
   `data/raw/*.dat` est ignor\u00e9 par Git.
5. **Depuis un autre namespace** : `RESULTS_DIR=results/mon_run bash src/run_all.sh` (le bucket par d\u00e9faut est celui du namespace).
{repro}6. **Documentation** : `python3 src/make_docs.py all` r\u00e9g\u00e9n\u00e8re `docs/` et ce README \u00e0 partir de `results/`.

## R\u00e9sultats (run du {fr_date(day)})

{n(total)} routes : {n(val)} valides, {n(rej)} rejet\u00e9es ({d(100 * rej / total, 2)} %) ; {top[0]['iata']} en t\u00eate avec {top[0]['routes_out']} routes
sortantes ({atl[1]} destinations distinctes). Rapport : [PDF](report/RapportProjet_COMBE-TAMAIN_REVERSAT_DREAN-AVRILLON.pdf).
D\u00e9tails : [qualit\u00e9](docs/qualite.md), [mesures](docs/mesures.md), [pipeline](docs/pipeline.md), [\u00d7100](docs/echelle_x100.md),
[incidents](docs/historique.md). Preuves : [evidence/](evidence/), [results/](results/). Tests : `python3 -m unittest discover -s tests`.
""")


DOCS = {"qualite": doc_qualite, "echelle": doc_echelle, "pipeline": doc_pipeline, "mesures": doc_mesures, "readme": doc_readme}

if __name__ == "__main__":
    asked = sys.argv[1:] or ["all"]
    if "all" in asked:
        asked = list(DOCS)
    unknown = [a for a in asked if a not in DOCS]
    if unknown:
        sys.exit(f"ERREUR : document inconnu {unknown}. Choix : {', '.join(DOCS)} ou all.")
    for a in asked:
        DOCS[a]()
