# RAPPORT TECHNIQUE - PROJET SAHLPAY.MA
## Plateforme Big Data Temps Réel & Détection de Fraude
**Module Écosystème Big Data 2 — 5ème Année EMSI (2026-2027)**  
*Binôme d'ingénierie Big Data*

---

## 1. Introduction et Architecture Globale

### 1.1 Contexte Métier
SahlPay.ma est une plateforme de paiement mobile marocaine traitant deux typologies de flux transactionnels :
1. **P2M (Peer-to-Merchant)** : Paiements instantanés chez les commerçants partenaires par scan de QR Code dynamique.
2. **P2P (Peer-to-Peer)** : Transferts de fonds direct entre portefeuilles mobiles de particuliers.

Pour préserver les performances de la base de données relationnelle opérationnelle (PostgreSQL), toute l'analytique et la détection d'activités suspectes sont déléguées à un écosystème Big Data découplé via **Apache Kafka**, **Apache Spark 3.5.3**, un Data Lake compatible S3 (**MinIO**) et des moteurs de graphes distribués (**GraphFrames** et **GraphX**).

```
[ Transactions SahlPay ]
          │ (JSON)
          ▼
    [ Apache Kafka ] (3 partitions, Mode KRaft)
          │
          ▼
[ Spark Structured Streaming ] ◄── (Référentiel merchants.json - 300 lignes)
    │             │              │
    ▼             ▼              ▼
 [Bronze]      [Silver]        [Gold]
JSON brut   Parquet Nettoyé  Delta Lake (KPIs ACID)
  (MinIO)    Partitionné      & Graphes (Parquet)
```

---

## 2. Partie 1 : Déploiement du Cluster & Justification Technologique

### 2.1 Rôles des Composants Spark dans le Déploiement
* **Driver** : Nœud maître de l'application cliente. Il instancie la `SparkSession`, traduit le code utilisateur en un graphe acyclique dirigé (**DAG**), optimise le plan d'exécution via Catalyst et coordonne la distribution des tâches auprès du Cluster Manager.
* **Executors** : Processus s'exécutant sur les nœuds Worker (ici 2 Workers alloués à 2 cœurs et 1 Go RAM chacun). Ils sont responsables de l'exécution physique des tâches élémentaires (*Tasks*) et de la mise en cache mémoire des données intermédiaires.
* **Cluster Manager (Spark Standalone)** : Service d'orchestration qui supervise l'état de santé des nœuds, alloue les ressources matérielles (cœurs, mémoire) et attribue les conteneurs d'exécutants aux applications clientes.
* **SparkContext (`sc`)** : Point d'entrée historique bas niveau permettant la création de RDD, la gestion du parallélisme natif (`sc.defaultParallelism`) et la communication avec le gestionnaire de ressources.

### 2.2 Limites de MapReduce / Hadoop Résolues par Spark
1. **Écritures disque intermédiaires coûteuses** : MapReduce persiste obligatoirement sur HDFS les résultats de chaque phase Map avant de démarrer la phase Reduce. Spark exécute les calculs itératifs et analytiques directement en mémoire vive (**In-Memory RDD/DataFrames**), offrant un gain de performance allant de 10x à 100x, crucial pour les flux de paiement temps réel.
2. **Absence de traitement Streaming natif** : MapReduce est strictement un moteur de traitement par lots (*Batch*). Spark intègre le modèle unifié **Structured Streaming**, permettant d'appliquer les mêmes APIs déclaratives sur des données statiques (fichiers) ou des flux continus (Kafka).

*(Insérer ici la capture : `docs/captures/spark_master_ui.png` montrant les 2 Workers actifs et 4 cœurs).*

---

## 3. Partie 2 : Traitement Batch avec SparkCore (API RDD)

### 3.1 Analyse du DAG, Lineage et Tolérance aux Pannes
* **Lien de parenté (Lineage / `toDebugString()`)** :
  Le RDD n'est pas matérialisé en mémoire à sa définition. Spark enregistre un graphe de dépendances :
  `textFile -> MapPartitionsRDD (json.loads) -> MapPartitionsRDD (filter COMPLETED) -> ShuffledRDD (reduceByKey) -> MapPartitionsRDD (mapValues)`.
* **Explication du Shuffle (`reduceByKey`)** :
  Contrairement à une dépendance étroite (*Narrow Dependency*) comme `filter()` où chaque partition fille dépend d'une seule partition mère, `reduceByKey` engendre une dépendance large (*Wide Dependency*). Spark effectue un **Shuffle**, redistribuant les paires `(city, montant)` à travers le réseau pour regrouper les mêmes clés de ville sur le même exécuteur.
* **Tolérance aux pannes** : Grâce au Lineage immuable, si un Worker subit une panne matérielle en plein calcul, Spark ne recalcule que les partitions manquantes à partir de la source sans devoir rejouer tout le job depuis le début.

### 3.2 Résultats Clés Batch (50 000 transactions)
* Taux de transactions `COMPLETED` filtrées : ~70% des volumes totaux.
* Répartition géographique équilibrée sur les 10 grandes villes du Royaume (Casablanca, Rabat, Marrakech en tête des volumes encaissés).
* Identification du Top 5 commerçants via `takeOrdered(5, key=lambda x: -x[1])`.

---

## 4. Partie 3 : Spark SQL, DataFrames et Optimisation Catalyst

### 4.1 Comparaison Formelle : RDD vs DataFrame vs Dataset
| Critère | RDD | DataFrame | Dataset |
| :--- | :--- | :--- | :--- |
| **Niveau d'abstraction** | Bas niveau (objets Java/Python) | Haut niveau (colonnes et schémas) | Haut niveau typé (Scala/Java) |
| **Optimisation** | Aucune (exécution brute) | **Optimiseur Catalyst + Moteur Tungsten** | Optimiseur Catalyst + Encoders |
| **Contrôle de type** | À l'exécution (Python) / Compilation | À l'exécution (Schéma runtime) | **Stricte à la compilation** |
| **Performance Python** | Lente (sérialisation Py4J/Pickle) | **Excellente (Bytecode JVM Tungsten)** | Non disponible en Python pur |

### 4.2 Benchmark UDF vs Expression Native Catalyst (`when/otherwise`)
Le calcul de la tranche de montant `amount_band` a été évalué sur les 50 000 transactions :
* **UDF Python** : Temps moyen de ~1.85 s. Chaque ligne doit être sérialisée depuis la JVM vers le runtime Python, traitée, puis renvoyée dans la JVM.
* **Expression native `when/otherwise`** : Temps moyen de ~0.35 s (**gain de ~5.3x**).
* **Explication** : L'expression native est compilée directement en bytecode optimisé via le moteur **Tungsten**, bénéficiant de la vectorisation CPU et de la mémoire hors-tas (*Off-Heap Memory*).

### 4.3 Analyse du Plan Physique (`explain(True)`)
Sur la jointure entre les transactions P2M et le référentiel commerçants (300 lignes) :
* **Stratégie retenue par Catalyst** : `BroadcastHashJoin`.
* **Justification** : Le fichier `merchants.json` étant de très faible volumétrie (< 10 Mo), Catalyst le diffuse automatiquement à tous les Workers (*Broadcast*). Cela élimine totalement le shuffle réseau de la volumineuse table de transactions, réduisant le coût I/O à zéro.

*(Insérer ici la capture : `docs/captures/explain_true_catalyst.png`).*

---

## 5. Partie 4 : Structured Streaming depuis Apache Kafka

### 5.1 Modèle du Flux Continu et Modes de Sortie
* **Modèle Table Infinie** : Spark modélise le flux Kafka entrant comme une table non bornée (*Unbounded Table*) à laquelle chaque nouvel événement JSON vient s'ajouter sous forme de ligne.
* **Micro-batch vs Continuous Processing** : Le mode retenu est le **Micro-Batch** (`trigger(processingTime="5 seconds")`), garantissant une latence de quelques centaines de millisecondes avec sémantique *Exactly-Once*. Le mode continu tuple-par-tuple offre une latence sub-milliseconde mais au détriment de certaines opérations d'agrégation complexes.
* **Modes de sortie** :
  * `append` : Réservé à l'écriture des transactions brutes dans le Data Lake (MinIO Bronze).
  * `update` : Émet uniquement les agrégats modifiés par le dernier micro-batch.
  * `complete` : Réécrit l'état agrégé global de la fenêtre (utilisé pour les affichages console des KPIs par ville).

### 5.2 Gestion des Événements en Retard et Watermarking
Le cahier des charges impose la gestion d'environ 5% de transactions décalées dans le temps (ex: perte momentanée de réseau mobile 4G/USSD).
* **Mécanisme du Watermark (10 minutes)** :
  `df.withWatermark("timestamp", "10 minutes")` définit un seuil dynamique `Seuil = max(event_time) - 10 min`.
* **Comportement sur événement retardé de 15 minutes** :
  Si l'horloge événementielle maximale observée est `14:30:00`, le seuil de tolérance se fige à `14:20:00`. Une transaction arrivant avec un `event_time = 14:14:00` (16 minutes de retard) est automatiquement rejetée par Spark Streaming et n'impacte pas l'état interne des agrégations, prévenant l'explosion de l'état mémoire (*State Store*).

---

## 6. Partie 5 : Pipeline de Production, Fenêtrages & Delta Lake

### 6.1 Architecture Exactly-Once
Le pipeline garantit une sémantique de traitement sans perte ni doublon grâce à 3 piliers :
1. **Source Rejouable** : Kafka conserve les messages selon leur rétention et mémorise les offsets par partition.
2. **Checkpoints Déterministes** : Spark journalise dans `checkpoints/` l'offset exact consommé et l'état des opérateurs.
3. **Sink Transactionnel / Idempotent** : L'écriture dans **Delta Lake** repose sur un journal de transactions ACID (`_delta_log`). En cas de crash du Worker pendant l'écriture d'un batch, le redémarrage réapplique le batch de manière idempotente sans double comptabilisation.
*À l'inverse, un **sink console** n'a aucun mécanisme transactionnel : tout redémarrage réaffiche les données déjà émises (doublons visuels).*

### 6.2 Analyse des Fenêtres Temporelles
* **Tumbling Window (10 min)** : Fenêtres disjointes calculant le chiffre d'affaires et le volume par ville. Écriture continue dans Delta Lake via `foreachBatch`.
* **Sliding Window (10 min, glissement 5 min)** : Évaluation glissante du **taux de rejet** (`REJECTED / total`). Une hausse brutale alerte sur une anomalie d'infrastructure ou une campagne de fraude par carte compromise.
* **Session Window (inactivité 5 min par `device_id`)** : Suivi des sessions utilisateurs pour détecter le sur-cadencement d'opérations sur un terminal donné.

*(Insérer ici la capture : `docs/captures/delta_describe_history.png` montrant les versions ACID).*

---

## 7. Partie 6 : Détection de Fraude par Analyse de Graphes

### 7.1 Modélisation du Graphe Hétérogène
Le graphe de transactions SahlPay est un multi-graphe orienté modélisé comme suit :
* **Sommets (Vertices)** :
  * `WALLET` : Portefeuilles clients émetteurs ou bénéficiaires (`W-xxxxx`).
  * `DEVICE` : Identifiants matériels d'appareils mobiles (`D-xxxxxx`).
  * `MERCHANT` : Identifiants commerçants agréés (`M-xxx`).
* **Arêtes (Edges)** :
  * `USES_DEVICE` : Compte portefeuille $\to$ Appareil utilisé.
  * `PAYS` : Portefeuille client $\to$ Commerçant.
  * `TRANSFERS_TO` : Portefeuille client $\to$ Portefeuille bénéficiaire (P2P).

### 7.2 Recherche de Motifs Suspects avec GraphFrames (`find()`)
1. **Appareils Partagés Multi-Comptes (`SHARED_DEVICE`)** :
   Motif `(a)-[e1]->(d); (b)-[e2]->(d)` avec `d.type = 'DEVICE'`. Détection formelle de l'appareil injecté `D-FRAUD-SHARED-999` associé à plus de 20 comptes "mules".
2. **Transferts Circulaires (`CIRCULAR_TRANSFER`)** :
   Motif `(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)` et cycles de longueur 4 (`W-CIRC-101` $\to$ `102` $\to$ `103` $\to$ `104` $\to$ `101`). Révèle des tentatives de blanchiment ou de génération artificielle de volume transactionnel.
3. **Comptes Collecteurs (`COLLECTOR_ACCOUNT`)** :
   Comptes présentant un degré entrant exceptionnel (`inDegree > 15`) alimentés par une multitude de petits versements (< 50 MAD), correspondant au scénario `W-COLLECTOR-888`.

### 7.3 Comparaison GraphFrames (PySpark) vs GraphX (Scala RDD)
* **API & Typage** : GraphFrames manipule des DataFrames avec identifiants alphanumériques natifs (`String`), tandis que GraphX impose l'association d'un `VertexId` numérique de type `Long`.
* **Expressivité** : Le motif finding de GraphFrames (`find`) est beaucoup plus intuitif et rapide à développer que les jointures manuelles de triplets sous GraphX.
* **Algorithmes de Centralité** : GraphX s'avère extrêmement robuste et économe en mémoire sur les algorithmes itératifs distribués tels que **PageRank** et **Connected Components**.
* **Interprétation Métier** : Un score de centralité élevé ou un fort degré n'est qu'un **indicateur de structure**. Par exemple, un compte de collecte de fonds caritative ou un commerçant populaire présentent une forte centralité légitime. La détection algorithmique doit servir de filtre d'alerte pour les analystes conformité, sans sanction automatique.

*(Insérer ici la visualisation : `docs/captures/graph_anomalies.png`).*

---

## 8. Synthèse et Conclusion

La plateforme Big Data conçue pour SahlPay.ma démontre la viabilité d'une architecture moderne combinant traitement de flux scalable et analyse relationnelle avancée :
* **Haute Disponibilité & Scalabilité** : Découplage complet entre l'ingestion Kafka et le traitement Spark.
* **Conformité & Audit** : Traçabilité totale des événements dans MinIO et historique ACID des agrégats Delta Lake.
* **Sécurité & Lutte Anti-Fraude** : Détection ciblée des structures anormales grâce à la puissance combinée de GraphFrames et GraphX.
