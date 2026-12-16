# SahlPay.ma - Plateforme Big Data Temps Réel & Détection de Fraude

> **Module Écosystème Big Data 2 - 5ème année EMSI (2026-2027)**  
> Projet académique : Conception et déploiement d'une chaîne analytique distribuée pour portefeuille mobile.

---

## 📌 Présentation du Projet

**SahlPay.ma** est une solution de paiement mobile fictive traitant deux types d'opérations :
* **P2M (Paiement Commerçant)** via QR Code.
* **P2P (Transfert d'argent entre particuliers)**.

L'objectif est de déployer une infrastructure Big Data distribuée capable d'ingérer, de nettoyer, d'agréger et d'analyser en temps réel les flux transactionnels sans surcharger la base PostgreSQL transactionnelle, tout en identifiant des topologies suspectes de fraude via l'analyse de graphes.

### Chaîne analytique :
```
SahlPay API (PostgreSQL) 
       │
       ▼
 Apache Kafka (3 partitions - Topic 'transactions')
       │
       ▼
 Spark Structured Streaming (Micro-batch & Watermarking)
       │
       ├──► Couche Bronze (MinIO / S3 - JSON brut)
       ├──► Couche Silver (MinIO / S3 - Parquet nettoyé & enrichi)
       └──► Couche Gold   (Delta Lake - Métriques & Agrégations temporelles)
       │
       ▼
 GraphFrames (PySpark) & GraphX (Scala RDD) 
       │
       ▼
 Détection d'anomalies (Cycles, Appareils partagés, Collecteurs) & Restitution Parquet
```

---

## 🛠️ Versions et Dépendances Figées

* **Apache Spark** : `3.5.3` (Mode Standalone : 1 Master, 2 Workers)
* **Apache Kafka** : `3.7.0` (Mode KRaft sans Zookeeper, 3 partitions)
* **MinIO Object Storage** : Compatible Amazon S3
* **Delta Lake (Delta-Spark)** : `3.2.0`
* **GraphFrames** : `0.8.3-spark3.5-s_2.12`
* **Scala** : `2.12.18` (GraphX)
* **Python** : `3.11`
* **Jupyter Lab** : Intégré dans le conteneur `sahlpay-jupyter`

---

## 📁 Architecture du Dépôt

```
BigData/
├── docker-compose.yml          # Déploiement multi-conteneurs (Kafka, Spark, MinIO, Jupyter)
├── docker/
│   └── Dockerfile.jupyter      # Image Jupyter avec connecteurs Delta, Kafka, GraphFrames
├── scripts/
│   ├── producer.py             # Simulateur de transactions (batch & streaming Kafka)
│   ├── generate_merchants.py   # Générateur du référentiel commerçants (300 marchands)
│   ├── init_minio.py           # Initialisation du bucket 'lake' et des répertoires MinIO
│   ├── partie1_test_cluster.py # Partie 1 : Validation de l'interconnexion Spark Master/Workers
│   ├── partie2_batch_rdd.py    # Partie 2 : Traitement Batch avec SparkCore (API RDD)
│   ├── partie3_spark_sql.py    # Partie 3 : Traitement structuré (Spark SQL / DataFrames / UDF)
│   ├── partie4_streaming_kafka.py # Partie 4 : Structured Streaming depuis Kafka + Watermarking
│   ├── partie5_production_pipeline.py # Partie 5 : Pipeline Exactly-Once, Fenêtrages & Delta Lake
│   ├── partie6_graphframes.py  # Partie 6 : Analyse de graphes PySpark (Motifs & Degrés)
│   └── partie6_graphx.scala    # Partie 6 : Analyse de graphes GraphX Scala (PageRank & CC)
├── notebooks/                  # Notebooks interactifs Jupyter (Parties 1 à 6)
├── docs/
│   └── captures/               # Preuves d'exécution et captures d'écran obligatoires
├── rapport/                    # Rapport final (PDF / Markdown)
└── data/                       # Référentiels (merchants.json, transactions_history.jsonl)
```

---

## 🚀 Guide de Démarrage et Exécution

### 1. Démarrage des Conteneurs Docker
Lancez l'ensemble des services en arrière-plan :
```bash
docker compose up -d
```
Vérifiez l'état des conteneurs :
```bash
docker compose ps
```

Accès aux interfaces web :
* **Spark Master UI** : [http://localhost:8080](http://localhost:8080) (2 Workers actifs attendus)
* **MinIO Console** : [http://localhost:9001](http://localhost:9001) (`minioadmin` / `minioadmin`)
* **Jupyter Lab** : [http://localhost:8888](http://localhost:8888)

---

### 2. Initialisation des Données & MinIO
Générez les données de base et configurez le Data Lake :
```bash
# Générer le référentiel merchants (300 lignes)
python scripts/generate_merchants.py

# Générer l'historique de 50 000 transactions pour le batch
python scripts/producer.py --mode file --n 50000

# Initialiser le bucket 'lake' dans MinIO
python scripts/init_minio.py
```

---

### 3. Exécution Partie par Partie

#### 🔹 Partie 1 : Validation Cluster Spark
```bash
docker exec -it sahlpay-jupyter python /workspace/scripts/partie1_test_cluster.py
```

#### 🔹 Partie 2 : Traitement Batch SparkCore (RDD)
```bash
docker exec -it sahlpay-jupyter python /workspace/scripts/partie2_batch_rdd.py
```
*Opérations : parsing JSON, filtrage `COMPLETED`, agrégation `reduceByKey` par ville, calcul montant moyen en un seul passage, top 5 commerçants, lineage avec `toDebugString()`.*

#### 🔹 Partie 3 : Spark SQL, DataFrames & Optimisation Catalyst
```bash
docker exec -it sahlpay-jupyter python /workspace/scripts/partie3_spark_sql.py
```
*Opérations : Schémas explicites `StructType`, requêtes SQL vs DataFrame, jointure `BroadcastHashJoin`, benchmark UDF vs `when/otherwise`, export Parquet partitionné par `city`, plan logique et physique `explain(True)`.*

#### 🔹 Partie 4 : Structured Streaming depuis Kafka
Ouvrez un premier terminal pour injecter le flux en continu :
```bash
python scripts/producer.py --mode kafka --rate 20
```
Dans un second terminal, lancez la consommation streaming :
```bash
docker exec -it sahlpay-jupyter python /workspace/scripts/partie4_streaming_kafka.py
```
*Opérations : Ingestion topic `transactions`, parsing JSON avec `from_json`, sink console en mode `append`, écriture brute couche Bronze, agrégation avec watermark de 10 min en mode `complete`.*

#### 🔹 Partie 5 : Pipeline de Production, Fenêtrages & Delta Lake
Pendant que le `producer.py` tourne :
```bash
docker exec -it sahlpay-jupyter python /workspace/scripts/partie5_production_pipeline.py
```
*Opérations : Dédoublonnage streaming (`dropDuplicates`), jointure statique-dynamique avec `merchants`, écriture Silver Parquet partitionnée (`city`, `date`), fenêtres Tumbling 10 min, Sliding 10 min (taux de rejet), Session 5 min, écriture ACID Gold Delta Lake et `DESCRIBE HISTORY`.*

Vérification des offsets Kafka :
```bash
docker exec -it sahlpay-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
```

#### 🔹 Partie 6 : Détection de Fraude par Analyse de Graphes
**A. GraphFrames (PySpark) :**
```bash
docker exec -it sahlpay-jupyter spark-submit \
  --packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 \
  /workspace/scripts/partie6_graphframes.py
```
*Détection : Appareils partagés (mules), transferts circulaires ($A \to B \to C \to A$), comptes collecteurs (haut `inDegree`), export Parquet Gold et génération du graphe visuel `docs/captures/graph_anomalies.png`.*

**B. GraphX (Scala) :**
```bash
docker exec -it sahlpay-spark-master /opt/spark/bin/spark-shell \
  -i /workspace/scripts/partie6_graphx.scala
```
*Calculs distribués : RDD sommets/arêtes avec `VertexId (Long)`, calcul de centralité `PageRank`, composantes connexes `connectedComponents`.*

---

## 📊 Preuves et Captures Obligatoires

Toutes les captures requises par le cahier des charges sont archivées dans `docs/captures/` :
1. `spark_master_ui.png` : 2 Workers connectés et actifs.
2. `dag_stages_spark_ui.png` : Visualisation DAG et étapes de shuffle (Parties 2 et 3).
3. `explain_true_catalyst.png` : Sortie du plan optimisé (`BroadcastHashJoin`).
4. `micro_batches_console.png` : Micro-batches successifs en Structured Streaming.
5. `minio_lake_structure.png` : Arborescence `mc ls --recursive local/lake/` (Bronze, Silver, Gold).
6. `delta_describe_history.png` : Historique des transactions ACID Delta Lake.
7. `kafka_consumer_groups.png` : Affichage des offsets et partitions Kafka.
8. `graph_anomalies.png` : Visualisation du sous-graphe des transactions frauduleuses détectées.

---

## 👥 Équipe de Réalisation
* Binôme d'ingénierie Big Data - EMSI (2026-2027).
