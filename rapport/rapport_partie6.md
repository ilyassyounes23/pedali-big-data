# Partie 6 — Analyse de graphes avec GraphX et GraphFrames

## 1. Objectif

Construire et analyser le graphe orienté **stations → trajets** issu de la
couche Silver, avec deux API complémentaires :

- **GraphFrames** (PySpark, DataFrames) : motifs, degrés, PageRank, soldes
  nets par période, recommandations de rééquilibrage ;
- **GraphX** (Scala, RDD) : degrees, PageRank, connectedComponents,
  ShortestPaths vers les gares de référence.

## 2. Modèle du graphe

| Élément | Définition |
|---|---|
| **Sommet** | Une station (400 stations, `id`, `name`, `city`, `zone_type`, `capacity`, `latitude`, `longitude`) |
| **Arête** | Un couple `(start_station → end_station)` agrégé sur les trajets `ENDED` de la Silver : `n_trips`, `avg_duration_s`, `avg_distance_km`, `ca_mad` |
| **Attribut période** | `matin` (5h-11h), `journee` (11h-17h), `soir` (17h-5h) calculé sur `event_time` — déclinaison `edges_period` pour les soldes nets |

### Préparation (`build_graph_tables`)

- Source : `s3a://lake/silver/trips_clean/` filtré `status = ENDED`
  (**111 764 trajets** à la date du run) ;
- **36 701 arêtes** brutes → exclusions :
  - **boucles** (départ = arrivée) : **0** — le producteur tire toujours 2
    stations distinctes ; traitées à part et exportées (`prep/loops`) ;
  - **orphelines** (extrémité absente du référentiel) : **0** ;
- Résultat : **36 701 arêtes propres**, ~9 000 par ville, exportées en
  Parquet sous `lake/gold/graph_analysis/` (partition `ville=` pour les
  résultats, `city=` pour les métriques GraphX).

## 3. GraphFrames (PySpark)

Fichier : `scripts/partie6_graphframes.py` (+ `partie6_finish.py` pour la
reprise des motifs après correction du typage des sommets).

### 3.1 Motifs (`GraphFrame.find`)

| Ville | Allers-retours `(a)→(b);(b)→(a)` | Boucles de 3 `(a)→(b)→(c)→(a)` | Corridors ≥ 10 trajets |
|---|---|---|---|
| Casablanca | 931 | 414 | 6 |
| Marrakech | 1 073 | 466 | 6 |
| Rabat | 1 354 | 1 221 | 7 |
| Tanger | 1 401 | 1 185 | 10 |

Sous-graphes seuillés pour maîtriser le coût des motifs :
`n_trips ≥ 3` (allers-retours), `n_trips ≥ 5` (boucles de 3) ;
déduplication par canonisation (paire `least/greatest`, cycle trié).

### 3.2 Degrés et PageRank

Par ville : `inDegrees`/`outDegrees` GraphFrames + degrés **pondérés**
(somme des `n_trips` entrants/sortants) + `pageRank(0.15, 10 itérations)`.
Top Casablanca : `S-CAS-069 Californie #4` (PR 1,069), `S-CAS-080 Ain Sebaa
#4`, `S-CAS-061 Maarif #4`, `S-CAS-011 Gare Casa-Port` — les stations
résidentielles bien connectées et les gares ressortent, cohérent avec
l'attractivité du réseau.

### 3.3 Soldes nets par période

`solde_net = arrivées − départs` par station et période, rapporté à la
capacité (`solde_ratio`). **Seuil explicite : |solde_ratio| ≥ 0,30**
→ **321 stations en alerte** sur 1 200 (400 stations × 3 périodes).

### 3.4 Rééquilibrage (`rebalancing/`)

- `actions` : chaque station en alerte classée `REAPPROVISIONNER`
  (solde < 0, elle se vide) ou `DELESTER` (solde > 0, elle se remplit) ;
- `tournees_camions` : par ville × période, appariement glouton des 5
  plus grosses sources vers les 5 plus gros puits → **17 tournées**
  proposées (ex. `CAM-CAS-JOU-1` : Maarif → 2 Mars #2, 81 vélos,
  solde source −165,84 → cible +5,40).

### 3.5 Vérification des scénarios injectés

| Scénario producer.py | Résultat |
|---|---|
| Station qui se vide (`S-CAS-001` Maarif, 15 % des trajets Casa partent de là) | **Confirmé** : `journee` → 4 395 départs / 249 arrivées, `solde_net = −4 146`, `solde_ratio = −165,84` ; classée n°1 source de réapprovisionnement |
| Boucle touristique Marrakech (`S-MAR-002→003→004→002`, 12 % des trajets MAR) | **Confirmé** : le cycle `S-MAR-003→S-MAR-004→S-MAR-002` est retrouvé dans les motifs ; ~1 100 trajets par arête du triangle |
| Flux pendulaires (résidentiel ↔ centre d'affaires, 65 % des trajets 7-9h / 17-19h) | **Confirmé** : table `scenarios/flux_pendulaires` — ex. Rabat `journee` : 2 011 trajets résidentiel→affaires vs 1 856 dans l'autre sens ; Tanger 1 940 vs 2 019 |

## 4. GraphX (Scala)

Fichier : `scripts/partie6_graphx.scala`, lancé via `spark-shell` dans le
conteneur jupyter (GraphX est natif dans Spark 3.5, aucun jar à ajouter ;
les entrées `vid: Long` sont produites par `export_graphx_inputs`).

```scala
val g = Graph(vertices, edges)          // Edge(src_vid, dst_vid, n_trips)
g.degrees / g.inDegrees / g.outDegrees
PageRank.run(g, 10, 0.15)               // org.apache.spark.graphx.lib
g.connectedComponents()
ShortestPaths.run(gcity, Seq(landmark)) // lib.ShortestPaths (GraphOps
                                        // .shortestPaths n'existe plus en 3.x)
```

### Résultats

- **Composantes connexes** : exactement **4 composantes de 100 sommets** —
  une par ville (Casablanca=0, Marrakech=100, Rabat=200, Tanger=300) :
  les réseaux urbains sont isolés les uns des autres ;
- **PageRank** : top par ville cohérents avec GraphFrames
  (ex. Rabat : `S-RAB-019 Les Orangers`, `S-RAB-046 Gare Rabat-Ville #3`) ;
- **ShortestPaths** : depuis la gare la plus capacitaire de chaque ville
  (ex. `Gare Casa-Port`, `Gare Marrakech #5`, `Gare Tanger-Ville #2`) —
  distances en nombre de sauts : Casablanca max = 2, Tanger max = 2
  (graphe très dense : ~9 000 arêtes / 100 sommets par ville).

## 5. Comparaison GraphFrames vs GraphX (sous-graphe Casablanca)

Table `comparaison_deg_pagerank` (100 stations jointes sur `id`) :

| Métrique | Corrélation | Écart max |
|---|---|---|
| degrés entrants | **1,0000** | 0 |
| degrés sortants | **1,0000** | 0 |
| PageRank | **1,0000** | ~1,6×10⁻¹⁵ |

**Résultats strictement identiques** : même algorithme (power iteration,
α=0,15), mêmes données — seules changent l'API (DataFrame/Python vs
RDD/Scala) et l'ergonomie. GraphFrames gagne sur l'expressivité des motifs
et la jointure avec les DataFrames ; GraphX sur le contrôle fin des RDD et
les algorithmes `lib.*` (PageRank itératif, ShortestPaths multi-landmarks,
connectedComponents optimisés par pré-groupe de edges).

**Limite de la centralité** : le PageRank mesure l'**attractivité**
(structure de correspondance : plus une station est traversée, plus elle
est centrale) mais ignore la *demande* (fréquentation réelle) et la
*capacité* : une station centrale saturée n'apparaît pas plus critique
qu'une station excentrée à flux élevé — d'où le complément par les soldes
nets et les corridors.

## 6. Restitution

Exports Parquet sous `s3a://lake/gold/graph_analysis/` :

```
prep/{vertices,edges,edges_period,loops}          # graphe source
centralite/ville=<Ville>/                          # degrés + PageRank (GF)
motifs_aller_retour/ville=<Ville>/
motifs_boucle3/ville=<Ville>/
corridors/ville=<Ville>/
soldes_periode/                                    # 1200 lignes (400×3)
rebalancing/{actions,tournees_camions}/
scenarios/flux_pendulaires/
graphx_in/{vertices,edges}                         # entrées GraphX (vid)
graphx_out/metrics/ (partition city)               # degrés+PR+composantes+dist
graphx_out/shortest_paths/ville=<Ville>/
comparaison_deg_pagerank/
```

**Visualisation** : `rapport/captures/partie6_network_Casablanca.png`
(sommets ∝ PageRank, arêtes ∝ n_trips, couleurs par `zone_type`,
positions lat/lon réelles).

**Métriques pour le tableau de bord** : PageRank et solde_ratio par
station/période, nombre de corridors ≥ seuil, taille des composantes,
file de tournées camions du jour.

## 7. Versions et dépendances

| Composant | Version |
|---|---|
| Spark | 3.5.0 (Scala 2.12.18) |
| GraphFrames | `io.graphframes:graphframes-spark3_2.12:0.9.2` (jar dans `/opt/spark/jars`, Dockerfile spark) |
| Bindings PySpark | `graphframes-py 0.9.2` — wheel PyPI exige Python ≥3.10 alors que l'image embarque Python 3.8 : package extrait + patch `from __future__ import annotations` (Dockerfile jupyter) |
| GraphX | `spark-graphx_2.12-3.5.0.jar` (natif Spark) + `org.apache.spark.graphx.lib.{PageRank,ShortestPaths}` |
| Delta Lake | 3.1.0 (partie 5) |

## 8. Commandes de reproduction

```bash
# GraphFrames (PySpark) — dans le conteneur jupyter
docker exec jupyter python3 scripts/partie6_graphframes.py   # ~1 h (scan Silver)
docker exec jupyter python3 scripts/partie6_finish.py        # motifs + scénarios

# GraphX (Scala) — spark-shell
docker exec jupyter /opt/spark/bin/spark-shell \
  --master spark://spark-master:7077 --conf spark.driver.host=jupyter \
  -i /workspace/scripts/partie6_graphx.scala

# Comparaison + visualisation
docker exec jupyter python3 scripts/partie6_compare.py
docker exec jupyter python3 scripts/partie6_viz.py Casablanca
```

## 9. Limites

- **Périodes** : le producteur Kafka horodate avec `now()` → les données
  Silver se concentrent sur les heures du run (`journee` domine) ; les
  périodes `matin`/`soir` sont peu denses — à relativiser dans le rapport.
- **Motifs** : seuils `n_trips` choisis pour borner le coût de `find()` ;
  les motifs remontés sont donc des motifs *fréquents*, pas exhaustifs.
- **Graphe dense** : ~90 arêtes/sommet → diamètres de 2 sauts, PageRank
  peu discriminant entre stations voisines ; les soldes nets apportent le
  signal opérationnel.
- **Rebalancement** : appariement glouton source→cible par magnitude de
  solde, sans optimisation de tournée (VRP) ni contrainte logistique —
  suffisant pour une PoC.
