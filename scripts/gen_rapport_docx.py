#!/usr/bin/env python3
"""
Génère rapport/Rapport_Pedali_BigData.docx — rapport complet des 6 parties
avec placeholders pour les captures d'écran.

Page de garde : logo EMSI, noms du binôme, matière Écosystème Big Data.
Style : Times New Roman, texte noir, pas de tableau en page de garde.
"""

import os
from docx import Document
from docx.shared import Pt, Cm, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.oxml.ns import qn

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
LOGO = os.path.join(BASE, "rapport", "captures", "emsi-logo.png")
OUT = os.path.join(BASE, "rapport", "Rapport_Pedali_BigData.docx")

BLACK = RGBColor(0, 0, 0)


def set_font(style, name="Times New Roman", size=None, bold=None, color=BLACK):
    style.font.name = name
    style.font.color.rgb = color
    if size:
        style.font.size = Pt(size)
    if bold is not None:
        style.font.bold = bold
    # polices est-asiatiques / symboles
    rpr = style.element.get_or_add_rPr()
    rfonts = rpr.find(qn("w:rFonts"))
    if rfonts is None:
        from docx.oxml import OxmlElement
        rfonts = OxmlElement("w:rFonts")
        rpr.append(rfonts)
    for attr in ("w:ascii", "w:hAnsi", "w:cs", "w:eastAsia"):
        rfonts.set(qn(attr), name)


def style_para(p, size=12, bold=False, align=None, italic=False, space_after=6):
    for r in p.runs:
        r.font.name = "Times New Roman"
        r.font.size = Pt(size)
        r.font.bold = bold
        r.font.italic = italic
        r.font.color.rgb = BLACK
        r._element.get_or_add_rPr()
        rf = r._element.rPr.find(qn("w:rFonts"))
        if rf is None:
            from docx.oxml import OxmlElement
            rf = OxmlElement("w:rFonts")
            r._element.rPr.append(rf)
        for attr in ("w:ascii", "w:hAnsi", "w:cs", "w:eastAsia"):
            rf.set(qn(attr), "Times New Roman")
    if align is not None:
        p.alignment = align
    p.paragraph_format.space_after = Pt(space_after)
    return p


def H(doc, text, level=1):
    p = doc.add_heading("", level=level)
    r = p.add_run(text)
    sizes = {1: 16, 2: 14, 3: 12}
    style_para(p, size=sizes.get(level, 12), bold=True, space_after=8)
    return p


def P(doc, text, size=12, bold=False, italic=False, align=None, space_after=6):
    p = doc.add_paragraph()
    r = p.add_run(text)
    style_para(p, size=size, bold=bold, italic=italic, align=align,
               space_after=space_after)
    return p


def BULLET(doc, text):
    p = doc.add_paragraph(style="List Bullet")
    r = p.add_run(text)
    style_para(p, size=12, space_after=3)
    return p


def placeholder(doc, desc, num=None):
    """Encadré placeholder pour une capture d'écran."""
    label = f"[ CAPTURE À INSÉRER" + (f" — Figure {num}" if num else "") + f" : {desc} ]"
    p = doc.add_paragraph()
    r = p.add_run(label)
    style_para(p, size=11, italic=True, align=WD_ALIGN_PARAGRAPH.CENTER,
               space_after=10)
    p.paragraph_format.left_indent = Cm(2)
    p.paragraph_format.right_indent = Cm(2)
    # bordure simple
    pPr = p._p.get_or_add_pPr()
    pBdr = pPr.makeelement(qn("w:pBdr"), {})
    for edge in ("top", "left", "bottom", "right"):
        el = pBdr.makeelement(qn(f"w:{edge}"), {
            qn("w:val"): "single", qn("w:sz"): "6",
            qn("w:space"): "4", qn("w:color"): "000000"})
        pBdr.append(el)
    pPr.append(pBdr)
    return p


def table(doc, headers, rows, widths=None):
    t = doc.add_table(rows=1, cols=len(headers))
    t.style = "Table Grid"
    t.alignment = WD_TABLE_ALIGNMENT.CENTER
    for i, h in enumerate(headers):
        cell = t.rows[0].cells[i]
        cell.text = ""
        r = cell.paragraphs[0].add_run(h)
        style_para(cell.paragraphs[0], size=11, bold=True,
                   align=WD_ALIGN_PARAGRAPH.CENTER)
    for row in rows:
        cells = t.add_row().cells
        for i, v in enumerate(row):
            cells[i].text = ""
            r = cells[i].paragraphs[0].add_run(str(v))
            style_para(cells[i].paragraphs[0], size=11,
                       align=WD_ALIGN_PARAGRAPH.LEFT)
    return t


# ============================================================
# DOCUMENT
# ============================================================
doc = Document()

# Styles de base : Times New Roman, noir
for sname in ("Normal", "Heading 1", "Heading 2", "Heading 3",
              "Title", "Subtitle", "List Bullet"):
    try:
        st = doc.styles[sname]
        set_font(st)
        st.font.color.rgb = BLACK
    except KeyError:
        pass
doc.styles["Normal"].font.size = Pt(12)

# ---------- PAGE DE GARDE ----------
for _ in range(4):
    doc.add_paragraph()

if os.path.exists(LOGO):
    lp = doc.add_paragraph()
    lp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    lp.add_run().add_picture(LOGO, width=Cm(9))

doc.add_paragraph()
P(doc, "ÉCOLE MAROCAINE DES SCIENCES APPLIQUÉES",
  size=14, bold=True, align=WD_ALIGN_PARAGRAPH.CENTER)
P(doc, "Établissement d'enseignement supérieur", size=12, italic=True,
  align=WD_ALIGN_PARAGRAPH.CENTER)
doc.add_paragraph()
P(doc, "Matière : Écosystème Big Data", size=14, bold=True,
  align=WD_ALIGN_PARAGRAPH.CENTER)
P(doc, "Projet de fin d'année — Plateforme Big Data pour un service de "
       "mobilité partagée", size=13, align=WD_ALIGN_PARAGRAPH.CENTER)
doc.add_paragraph()
P(doc, "Pedali.ma — Suivi des trajets en temps réel et analyse du réseau "
       "de stations", size=13, italic=True,
  align=WD_ALIGN_PARAGRAPH.CENTER)
doc.add_paragraph()
P(doc, "Réalisé par :", size=13, align=WD_ALIGN_PARAGRAPH.CENTER)
P(doc, "Rim Lazrek & Ilyass Younes", size=16, bold=True,
  align=WD_ALIGN_PARAGRAPH.CENTER)
P(doc, "5ème année — Année universitaire 2026 – 2027", size=12, italic=True,
  align=WD_ALIGN_PARAGRAPH.CENTER)
doc.add_page_break()

# ---------- PAGE DE GARDE 2 : résumé ----------
P(doc, "Résumé", size=16, bold=True, align=WD_ALIGN_PARAGRAPH.CENTER,
  space_after=12)
P(doc,
  "Ce projet met en œuvre une plateforme Big Data complète pour le service "
  "de vélos et trottinettes en libre-service Pedali.ma, présent à "
  "Casablanca, Rabat, Marrakech et Tanger. Une chaîne analytique de bout "
  "en bout est déployée sur un cluster conteneurisé : les événements de "
  "trajets sont produits par un simulateur et publiés dans Apache Kafka ; "
  "Apache Spark (SparkCore/RDD, Spark SQL, Structured Streaming) les "
  "traite en temps réel et en batch ; les données brutes, nettoyées et "
  "agrégées sont stockées dans un lakehouse MinIO selon une architecture "
  "médallion Bronze / Silver / Gold avec Parquet et Delta Lake ; enfin, "
  "l'analyse de graphes avec GraphFrames et GraphX modélise le réseau de "
  "stations pour identifier les stations centrales, les motifs de "
  "déplacement et les besoins de rééquilibrage de la flotte.",
  size=12, space_after=10)
P(doc,
  "Mots-clés : Big Data, Apache Spark, Kafka, Structured Streaming, Delta "
  "Lake, MinIO, GraphFrames, GraphX, Parquet.", size=12, italic=True)
doc.add_page_break()

# ---------- SOMMAIRE ----------
P(doc, "Sommaire", size=16, bold=True, align=WD_ALIGN_PARAGRAPH.CENTER,
  space_after=12)
for line in [
    "1.  Introduction et contexte du projet",
    "2.  Architecture et environnement technique",
    "3.  Partie 1 — Mise en place du cluster et positionnement",
    "4.  Partie 2 — Traitement batch avec SparkCore (RDD)",
    "5.  Partie 3 — Spark SQL et DataFrames",
    "6.  Partie 4 — Structured Streaming depuis Kafka",
    "7.  Partie 5 — Pipeline de production Spark–Kafka",
    "8.  Partie 6 — Analyse de graphes avec GraphX et GraphFrames",
    "9.  Conclusion, limites et perspectives",
    "Annexe A — Structure du dépôt et commandes de lancement",
]:
    P(doc, line, size=12, space_after=4)
doc.add_page_break()

# ============================================================
# 1. INTRODUCTION
# ============================================================
H(doc, "1. Introduction et contexte du projet", 1)
P(doc,
  "Pedali.ma est un service fictif de vélos et trottinettes en libre-service "
  "opérant dans quatre villes marocaines : Casablanca, Rabat, Marrakech et "
  "Tanger. L'application mobile et les bornes de stations s'appuient sur une "
  "API Spring Boot et une base PostgreSQL, et produisent des événements "
  "métier à chaque changement d'état d'un trajet : RESERVED, UNLOCKED, "
  "ENDED, CANCELLED et FAULT_REPORTED.")
P(doc,
  "L'objectif est de construire une plateforme analytique Big Data capable "
  "de suivre les trajets en quasi temps réel, de calculer des indicateurs "
  "d'exploitation (volumes, chiffre d'affaires, durées, taux de pannes) "
  "par ville, par station et par type de véhicule, et d'analyser le réseau "
  "de stations sous forme de graphe pour optimiser le rééquilibrage de la "
  "flotte — le tout sans surcharger la base transactionnelle PostgreSQL.")
P(doc, "La chaîne analytique mise en œuvre est la suivante :", space_after=8)
P(doc, "API Pedali (Spring Boot / PostgreSQL)  →  Kafka  →  Spark "
       "(batch & streaming)  →  lakehouse MinIO (Bronze / Silver / Gold)  "
       "→  GraphFrames & GraphX  →  indicateurs et visualisations",
  bold=True, align=WD_ALIGN_PARAGRAPH.CENTER, space_after=10)
P(doc,
  "Ce rapport décrit les six parties du projet : mise en place du cluster "
  "(Partie 1), traitement batch SparkCore/RDD (Partie 2), Spark SQL et "
  "DataFrames (Partie 3), Structured Streaming (Partie 4), pipeline de "
  "production avec reprise sur checkpoint (Partie 5) et analyse de graphes "
  "(Partie 6). Pour chaque partie sont présentés la mise en place "
  "technique, les résultats obtenus et les captures de preuve.")

# ============================================================
# 2. ARCHITECTURE
# ============================================================
H(doc, "2. Architecture et environnement technique", 1)
P(doc, "Le projet est déployé avec Docker Compose sur un poste de "
       "développement. L'architecture comprend les conteneurs suivants :",
  space_after=8)
BULLET(doc, "Kafka (mode KRaft, sans ZooKeeper) — broker et topic « trips » "
            "à 3 partitions ;")
BULLET(doc, "Spark 3.5.0 Standalone — un Master et deux Workers (4 cœurs, "
            "2 Go RAM au total) ;")
BULLET(doc, "MinIO — stockage objet compatible S3 exposant le bucket « lake » "
            "organisé en couches Bronze / Silver / Gold ;")
BULLET(doc, "JupyterLab (port 8888) — environnement PySpark driver "
            "(findspark), pandas, matplotlib, Delta Lake, GraphFrames.")
P(doc, "Les données transitent par le protocole S3A : Spark accède à MinIO "
       "via les connecteurs hadoop-aws et aws-java-sdk, ce qui rend le "
       "lakehouse indifférent à l'emplacement physique des fichiers.")
P(doc, "Versions logicielles principales : Apache Spark / PySpark 3.5.0 "
       "(Scala 2.12.18), Apache Kafka 3.7.0, Java OpenJDK 11, Delta Lake "
       "3.1.0, GraphFrames 0.9.2 (graphframes-spark3_2.12), Hadoop AWS 3.3.4, "
       "AWS SDK 1.12.262, MinIO (image pgsty/minio), JupyterLab + Python 3.8 "
       "(image apache/spark:3.5.0).")

# ============================================================
# PARTIE 1
# ============================================================
doc.add_page_break()
H(doc, "3. Partie 1 — Mise en place du cluster et positionnement", 1)
P(doc,
  "La première partie consiste à déployer l'infrastructure distribuée et à "
  "comprendre le positionnement de Spark par rapport à MapReduce.")
H(doc, "3.1 Déploiement", 2)
P(doc,
  "Le fichier docker-compose.yml orchestre quatre services : kafka "
  "(image apache/kafka en mode KRaft), kafka-init (création du topic "
  "« trips » en 3 partitions), spark-master et deux spark-worker "
  "construits sur une image personnalisée embarquant les connecteurs S3A, "
  "Kafka et Delta Lake, minio (console web sur le port 9001), et jupyter "
  "(JupyterLab + PySpark).")
P(doc, "Une fois la pile démarrée (docker compose up -d), la vérification "
       "comprend : l'état des conteneurs, la présence des deux workers "
       "actifs dans l'interface Spark Master, la création du topic Kafka et "
       "du bucket MinIO, puis un test de lecture/écriture S3A depuis "
       "PySpark.")
placeholder(doc, "Spark Master UI (http://localhost:8080) montrant les "
                 "2 workers actifs", "1.1")
P(doc, "Rôles : le Driver (conteneur jupyter) crée le SparkContext, construit le "
       "DAG et distribue les tâches ; le Cluster Manager (Master Standalone) "
       "attribue les ressources ; les Executors, lancés sur les Workers, "
       "exécutent les tâches et gardent le cache ; le SparkContext est le "
       "point d'entrée vers le cluster.")
P(doc, "Deux limites de MapReduce corrigées : (1) l'écriture sur disque entre "
       "chaque job, pénalisante pour le PageRank itératif sur les stations ; "
       "(2) le traitement uniquement batch, incompatible avec le suivi des "
       "trajets en quasi temps réel.")
H(doc, "3.2 Positionnement Spark vs MapReduce", 2)
P(doc,
  "Spark généralise le modèle MapReduce : les RDD et DataFrames sont des "
  "collections paresseuses réparties en mémoire, ce qui évite l'écriture "
  "intermédiaire sur disque à chaque étape. Le calcul est planifié sous "
  "forme de DAG de stages et de tâches, exécuté par des Executors sur les "
  "Workers sous la direction du Driver. Cette mémoire des résultats "
  "intermédiaires, le support de plusieurs paradigmes (batch, streaming, "
  "SQL, graphes) et l'API unifiée constituent les avantages décisifs sur "
  "MapReduce pour les charges itératives et les pipelines analytiques.")

# ============================================================
# PARTIE 2
# ============================================================
H(doc, "4. Partie 2 — Traitement batch avec SparkCore (RDD)", 1)
P(doc,
  "Cette partie traite en batch le fichier historique data/trips_history."
  "jsonl (50 000 événements générés par producer.py en mode file, avec "
  "~2 % de doublons et ~5 % d'événements en retard jusqu'à 15 minutes).")
H(doc, "4.1 Transformations et actions", 2)
P(doc,
  "Le script scripts/partie2_batch_rdd.py construit un RDD d'événements "
  "JSON, puis enchaîne : parsing (map + JSON), filtrage des trajets ENDED, "
  "agrégations par ville (reduceByKey pour le chiffre d'affaires et le "
  "nombre de trajets, moyenne des durées), calcul des durées moyennes par "
  "type de véhicule, et identification du Top 5 des stations les plus "
  "fréquentées (takeOrdered sur un tri par nombre de trajets).")
H(doc, "4.2 Lineage et DAG", 2)
P(doc,
  "Chaque RDD conserve sa lineage : la méthode toDebugString() documente "
  "la chaîne des transformations (MapPartitions, Map, Filter, "
  "ReduceByKey, etc.) qui permet au scheduler de reconstruire le DAG "
  "d'exécution. Cette traçabilité est vérifiée dans le notebook et "
  "l'interface Spark UI (stages et tasks).")
P(doc, "reduceByKey agrège d'abord dans chaque partition puis provoque un "
       "shuffle par clé, qui sépare le DAG en stages. En cas de perte d'une "
       "partition, Spark la recalcule à partir du lineage. Les doublons "
       "(trip_id, status) sont supprimés avant les agrégations. Nombre de "
       "stages observé : [À RELEVER].")
placeholder(doc, "Spark UI : DAG et stages de la job batch "
                 "(Parties 2 et 3)", "4.1")

# ============================================================
# PARTIE 3
# ============================================================
H(doc, "5. Partie 3 — Spark SQL et DataFrames", 1)
P(doc,
  "La même source est reprise en mode structuré : DataFrames et API "
  "relationnelle, avec schéma explicite (StructType/StructField).")
H(doc, "5.1 Schéma, jointures, UDF", 2)
P(doc,
  "Un schéma typé est défini pour les événements trajets "
  "(trip_id, user_id, vehicle_id, vehicle_type, stations, statut, "
  "duration_s, distance_km, battery_pct, price_mad, event_time). Le "
  "référentiel stations.json est chargé en DataFrame puis joint par "
  "start_station pour enrichir chaque trajet des attributs quartier, "
  "zone_type et capacité. Une UDF de bande de durée (trip_band : court / "
  "moyen / long) illustre le mécanisme d'extension, comparé à "
  "l'implémentation Catalyst native via when/otherwise.")
P(doc, "RDD : objets sans schéma, pas d'optimisation Catalyst. DataFrame : "
       "schéma vérifié à l'exécution, optimisé par Catalyst et Tungsten. "
       "Dataset (Scala/Java seulement) : typage à la compilation avec les "
       "mêmes moteurs. Temps mesurés pour le CA par ville : RDD [À RELEVER], "
       "DataFrame [À RELEVER].")
H(doc, "5.2 Exports Parquet et EXPLAIN", 2)
P(doc,
  "Les résultats sont exportés en Parquet partitionnés par ville "
  "(write.partitionBy(\"city\")) vers MinIO, et le plan d'exécution "
  "logique et physique est analysé avec explain(True) : projection "
  "pushdown, predicate pushdown et choix des jointures y sont visibles, "
  "illustrant l'optimiseur Catalyst et le moteur Tungsten.")
placeholder(doc, "Sortie explain(True) : plan logique et physique "
                 "(Partie 3)", "5.1")

# ============================================================
# PARTIE 4
# ============================================================
H(doc, "6. Partie 4 — Structured Streaming depuis Kafka", 1)
P(doc,
  "Le producteur bascule en mode Kafka (--mode kafka --rate 20) et publie "
  "en continu sur le topic « trips » avec les scénarios injectés "
  "(doublons 2 %, retards 5 %, véhicule à pannes V-SC-9999).")
H(doc, "6.1 Micro-batch et watermark", 2)
P(doc, "scripts/partie4_streaming.py lance quatre requêtes : flux brut en console, écriture Bronze avec checkpoint, comptage par ville et statut en mode complete, et comptage par fenêtre d'une minute en mode update avec watermark de 10 minutes. En micro-batch, le flux est traité par petits lots ; le mode continu (expérimental) vise une latence d'environ 1 ms, en at-least-once et sans agrégation. Modes de sortie : append (lignes finales nouvelles), update (lignes modifiées), complete (tout le résultat).")
H(doc, "6.2 Observations", 2)
P(doc, 'La console montre des micro-batches successifs. Exemple de retard de 15 minutes tiré des logs : max(event_time) = [À RELEVER], watermark = [À RELEVER], numRowsDroppedByWatermark = [À RELEVER].')
placeholder(doc, "Sortie console : plusieurs micro-batches Batch: N "
                 "successifs avec les lignes JSON du flux (sink console, "
                 "Partie 4)", "6.1")

# ============================================================
# PARTIE 5
# ============================================================
H(doc, "7. Partie 5 — Pipeline de production Spark–Kafka", 1)
P(doc,
  "Cette partie industrialise le flux : un pipeline unique lit Kafka, "
  "nettoie, enrichit, écrit en Silver Parquet et alimente des tables Gold "
  "Delta Lake — avec démonstration de reprise sur checkpoint.")
H(doc, "7.1 Du Bronze au Gold", 2)
P(doc,
  "Le script scripts/partie5_pipeline.py enchaîne : lecture Kafka → "
  "parsing JSON typé (StructType) → watermark 10 min → "
  "dropDuplicatesWithinWatermark (trip_id, status) → jointure broadcast avec le référentiel stations "
  "(quartier, zone_type) → colonne trip_band et date. Le flux enrichi est "
  "sinké en Parquet dans lake/silver/trips_clean/ partitionné par ville "
  "et date (mode append, checkpoint dédié).")
P(doc,
  "Trois familles de fenêtres sont calculées en parallèle sur le même "
  "flux : (a) tumbling 10 min par ville — nombre de trajets, chiffre "
  "d'affaires et durée moyenne ; (b) sliding 10 min / slide 5 min — taux "
  "de pannes et d'annulations ; (c) session 5 min par utilisateur — "
  "durée et nombre de trajets par session. Les agrégats tumbling sont "
  "écrits dans la table Delta lake/gold/kpi_city_10min/ "
  "(DeltaSparkSessionExtension + DeltaCatalog, isolation Serializable).")
H(doc, "7.2 Reprise sur checkpoint (exactly-once)", 2)
P(doc, "Exactly-once : source Kafka rejouable, offsets et état dans le checkpoint, sink idempotent (fichiers Parquet) ou transactionnel (Delta). Le sink console ne l'offre pas : un lot rejoué est simplement réaffiché. Reprise : comptage Silver avant arrêt [À RELEVER], après redémarrage [À RELEVER], doublons [À RELEVER].")
placeholder(doc, "mc ls --recursive local/lake/ : couches Bronze, "
                 "Silver et Gold", "7.1")
placeholder(doc, "DESCRIBE HISTORY de la table Delta Gold "
                 "(STREAMING UPDATE, Serializable, Delta-Lake 3.1.0)", "7.2")
placeholder(doc, "kafka-consumer-groups.sh --describe (Partie 5) : "
                 "offsets / groupes de consommateurs", "7.3")

# ============================================================
# PARTIE 6
# ============================================================
H(doc, "8. Partie 6 — Analyse de graphes avec GraphX et GraphFrames", 1)
P(doc,
  "Dernière partie : modélisation du réseau stations–trajets et analyse "
  "des besoins de rééquilibrage, avec deux API complémentaires — "
  "GraphFrames (DataFrames/PySpark) et GraphX (RDD/Scala).")
H(doc, "8.1 Modèle du graphe", 2)
P(doc,
  "À partir de la Silver (trajets ENDED), on construit : les sommets = "
  "les 400 stations du référentiel (id, nom, ville, quartier, type de "
  "zone, capacité, latitude, longitude) ; les arêtes = les couples "
  "(start_station → end_station) agrégés avec n_trips, durée moyenne, "
  "distance moyenne et CA, plus une déclinaison par période "
  "(matin/journee/soir). Les boucles (départ = arrivée) et les arêtes "
  "orphelines sont exclues du graphe principal et traitées à part : "
  "[À RELEVER] arêtes propres.")
placeholder(doc, "Modèle du graphe : nombre de sommets/arêtes par ville, "
                 "boucles et orphelines", "8.1")
H(doc, "8.2 GraphFrames : motifs, degrés, PageRank, soldes", 2)
P(doc,
  "Pour chaque ville, un GraphFrame est construit et analysé : motifs "
  "find() pour les allers-retours (a)→(b);(b)→(a) et les boucles de trois "
  "stations (a)→(b)→(c)→(a), corridors très fréquentés (n_trips ≥ 10), "
  "degrés entrants/sortants pondérés par le nombre de trajets, PageRank "
  "(α = 0,15, 10 itérations) et soldes nets par période "
  "(arrivées − départs rapportés à la capacité).")
P(doc, 'Résultats : [À RELEVER] allers-retours et [À RELEVER] boucles de 3 par ville.')
placeholder(doc, "Motif GraphFrames : aller-retour ou boucle de trois "
                 "stations", "8.2")
H(doc, "8.3 GraphX : algorithmes en Scala", 2)
P(doc,
  "Le script partie6_graphx.scala (exécuté via spark-shell) convertit les "
  "tables en RDD, associe à chaque station un VertexId Long et construit "
  "org.apache.spark.graphx.Graph. Sont calculés : degrees, PageRank "
  "(lib.PageRank.run), connectedComponents et ShortestPaths "
  "(lib.ShortestPaths) vers deux stations de référence par ville.")
P(doc,
  "La connectedComponents fait apparaître exactement 4 composantes de "
  "100 sommets : les réseaux des quatre villes sont isolés les uns des "
  "autres. Les plus courts chemins montrent un graphe dense "
  "(diamètre de 2 sauts depuis chaque gare).")
placeholder(doc, "Résultat du PageRank GraphX (top stations par ville)", "8.3")
H(doc, "8.4 Rééquilibrage de la flotte", 2)
P(doc, 'Seuil : |solde net moyen par jour| / capacité ≥ 30 %. Les camions chargent aux stations qui saturent et livrent à celles qui se vident, dans la limite des capacités. Stations en alerte : [À RELEVER] ; tournées : [À RELEVER] ; station S-CAS-001 : départs [À RELEVER], arrivées [À RELEVER] ; boucle S-MAR-002/003/004 : [À VÉRIFIER].')
placeholder(doc, "Liste motivée des stations à rééquilibrer et tournées "
                 "camions", "8.4")
H(doc, "8.5 Comparaison GraphFrames / GraphX", 2)
P(doc,
  "Sur le sous-graphe de Casablanca (100 stations), les degrés et le "
  "PageRank produits par les deux API sont strictement identiques "
  "(corrélation 1,0000, écart maximal ~10⁻¹⁵) : même algorithme, même "
  "donnée — seules diffèrent l'API (DataFrame/Python vs RDD/Scala) et "
  "l'ergonomie. GraphFrames simplifie les motifs et les jointures ; "
  "GraphX offre le contrôle fin des RDD et les algorithmes optimisés de "
  "org.apache.spark.graphx.lib. Limite discutée : le PageRank mesure "
  "l'attractivité structurelle mais ignore la demande et la capacité — "
  "d'où le complément par les soldes nets.")
placeholder(doc, "Comparaison des degrés et PageRank GraphFrames vs GraphX",
            "8.5")
placeholder(doc, "Visualisation du réseau de Casablanca (rapport/captures/"
                 "partie6_network_Casablanca.png)", "8.6")
placeholder(doc, "Exports Parquet : mc ls --recursive "
                 "lake/gold/graph_analysis/", "8.7")

# ============================================================
# 9. CONCLUSION
# ============================================================
H(doc, "9. Conclusion, limites et perspectives", 1)
P(doc,
  "Le projet démontre une chaîne analytique Big Data complète et "
  "reproductible : ingestion Kafka, traitement batch SparkCore et Spark "
  "SQL, streaming Structured Streaming avec watermark et sink Bronze, "
  "pipeline de production avec couches Silver/Gold en Parquet et Delta "
  "Lake, reprise exactly-once sur checkpoint, et analyse de graphes "
  "duale GraphFrames/GraphX aboutissant à des recommandations "
  "opérationnelles de rééquilibrage.")
H(doc, "9.1 Limites observées", 2)
BULLET(doc, "Le cluster de développement (2 workers, 4 cœurs, 2 Go) "
            "sature sous streaming : micro-batches en retard, requêtes "
            "concurrentes à planifier ;")
BULLET(doc, "Le producteur Kafka horodate avec l'heure courante : les "
            "données Silver se concentrent sur la plage horaire du run, "
            "ce qui limite la densité des périodes matin/soir ;")
BULLET(doc, "Les motifs find() sont seuillés (n_trips) pour borner le "
            "coût : ils capturent les motifs fréquents, pas exhaustifs ;")
BULLET(doc, "Le rééquilibrage est un appariement glouton sans optimisation "
            "de tournée (VRP) ni contrainte logistique.")
H(doc, "9.2 Perspectives", 2)
BULLET(doc, "Passer à un cluster plus large (plus de workers, plus de "
            "mémoire) pour tenir le débit cible en streaming ;")
BULLET(doc, "Brancher le producteur sur l'API réelle Spring Boot/PostgreSQL "
            "plutôt que sur le simulateur ;")
BULLET(doc, "Ajouter un sink vers un moteur de visualisation (Grafana / "
            "tableau de bord d'exploitation) consommant les tables Gold ;")
BULLET(doc, "Étendre l'analyse de graphes : détection de fraude, "
            "recommandation de trajets, rééquilibrage optimisé.")

# ============================================================
# ANNEXE
# ============================================================
H(doc, "Annexe A — Structure du dépôt et commandes de lancement", 1)
P(doc, "Dépôt Git : docker-compose.yml, Dockerfiles (spark, jupyter), "
       "scripts/ (producer.py, partie2_batch_rdd.py, partie3_spark_sql.py, "
       "partie4_streaming.py, partie5_pipeline.py, partie6_graphframes.py, "
       "partie6_finish.py, partie6_graphx.scala, partie6_compare.py, "
       "partie6_viz.py), notebooks/ (un notebook par partie + "
       "partie5_resultats.ipynb, partie6_resultats.ipynb), data/ "
       "(stations.json, trips_history.jsonl), rapport/ (rapports par "
       "partie et captures).")
P(doc, "Lancement :", bold=True, space_after=6)
BULLET(doc, "docker compose up -d")
BULLET(doc, "Producteur Kafka : docker exec -d jupyter python3 "
            "scripts/producer.py --mode kafka --rate 20 "
            "--bootstrap-servers kafka:29092")
BULLET(doc, "Parties 1-3 : notebooks dans JupyterLab (localhost:8888)")
BULLET(doc, "Partie 4 : docker exec jupyter python3 "
            "scripts/partie4_streaming.py --duration 120")
BULLET(doc, "Partie 5 : docker exec jupyter python3 "
            "scripts/partie5_pipeline.py --duration 1500")
BULLET(doc, "Partie 6 : docker exec jupyter python3 "
            "scripts/partie6_graphframes.py puis spark-shell -i "
            "scripts/partie6_graphx.scala")
BULLET(doc, "Arrêt propre : docker compose down (les données MinIO persistent "
            "dans le volume minio_data)")

P(doc, "")
P(doc, "— Fin du rapport —", align=WD_ALIGN_PARAGRAPH.CENTER, italic=True)

doc.save(OUT)
print(f"[OK] Rapport généré : {OUT}")
