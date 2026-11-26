from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, TimestampType
)
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, count as _count
)
import sys

def run_partie4():
    print("\n" + "="*70)
    print("  SAHLPAY - PARTIE 4 : STRUCTURED STREAMING DEPUIS KAFKA")
    print("="*70)

    master_url = sys.argv[1] if len(sys.argv) > 1 else "spark://spark-master:7077"
    kafka_server = sys.argv[2] if len(sys.argv) > 2 else "kafka:9092"

    spark = (
        SparkSession.builder
        .master(master_url)
        .appName("SahlPay-Partie4-StructuredStreaming-Kafka")
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "2")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Schéma des événements JSON (conforme à la Partie 3)
    tx_schema = StructType([
        StructField("tx_id", StringType(), False),
        StructField("type", StringType(), False),
        StructField("payer_wallet", StringType(), False),
        StructField("payee_id", StringType(), False),
        StructField("device_id", StringType(), False),
        StructField("city", StringType(), False),
        StructField("channel", StringType(), False),
        StructField("status", StringType(), False),
        StructField("amount_mad", DoubleType(), False),
        StructField("event_time", StringType(), False)
    ])

    print(f"\n[1] Connexion au topic Kafka 'transactions' sur {kafka_server}...")
    df_kafka_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_server)
        .option("subscribe", "transactions")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # 2. Conversion de la colonne value en JSON typé avec from_json
    print("[2] Désérialisation et parsing JSON avec schéma typé...")
    df_parsed = (
        df_kafka_raw
        .selectExpr("CAST(key AS STRING)", "CAST(value AS STRING)")
        .select(from_json(col("value"), tx_schema).alias("data"))
        .select("data.*")
        .withColumn("timestamp", to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
    )

    # 3. Sink console brut (outputMode: append)
    print("\n[3] Configuration Sink Console (Mode Append - Micro-Batches)...")
    console_query = (
        df_parsed.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .trigger(processingTime="5 seconds")
    )

    # 4. Écriture en parallèle du flux brut dans la couche Bronze (JSON)
    bronze_path = "/workspace/data/lake_bronze_transactions_raw"
    checkpoint_bronze = "/workspace/data/checkpoints_bronze_raw"
    print(f"[4] Écriture parallèle couche Bronze : {bronze_path}...")
    bronze_query = (
        df_parsed.writeStream
        .format("json")
        .outputMode("append")
        .option("path", bronze_path)
        .option("checkpointLocation", checkpoint_bronze)
        .trigger(processingTime="5 seconds")
    )

    # 5. Agrégation : Nombre de transactions par ville et par statut avec Watermark de 10 min
    # 6. Watermark de 10 min : les événements arrivant avec plus de 10 min de retard sont ignorés
    print("[5 & 6] Agrégation avec Watermark de 10 min (Ville & Statut - Mode Complete)...")
    df_watermarked = df_parsed.withWatermark("timestamp", "10 minutes")

    df_kpi_city_status = (
        df_watermarked
        .groupBy("city", "status")
        .agg(_count("tx_id").alias("nb_transactions"))
    )

    kpi_query = (
        df_kpi_city_status.writeStream
        .format("console")
        .outputMode("complete")
        .trigger(processingTime="10 seconds")
    )

    print("\n" + "-"*70)
    print("  EXPLICATION MODÈLE STRUCTURED STREAMING (QUESTIONS DE RAPPORT)")
    print("-" * 70)
    print(" • Modèle Source -> Transformation -> Sink :")
    print("   Spark traite le flux continu comme une 'Table Infinie' (Unbounded Table).")
    print("   Chaque nouvelle ligne arrivant dans Kafka est ajoutée à la table en continu.")
    print(" • Micro-batch vs Traitement Continu :")
    print("   - Micro-batch (trigger(processingTime='...')) : Regroupe les données par intervalles réguliers (latence ~100ms-1s).")
    print("   - Traitement Continu (trigger(continuous='1 second')) : Traitement tuple par tuple à latence sub-milliseconde.")
    print(" • Les 3 modes de sortie :")
    print("   - Append   : Écrit uniquement les nouvelles lignes validées (idéal pour fichiers Parquet/JSON).")
    print("   - Update   : Met à jour uniquement les lignes modifiées depuis le dernier batch.")
    print("   - Complete : Réécrit l'intégralité de la table d'agrégation à chaque batch.")
    print(" • Gestion du retard (Watermark 10 min) :")
    print("   Un événement avec 15 min de retard (< max(timestamp) - 10 min) est rejeté et n'altère pas les agrégats.")
    print("-" * 70 + "\n")

    print("[*] Démarrage des streams pour 30 secondes de démonstration...")
    q1 = console_query.start()
    q2 = bronze_query.start()
    q3 = kpi_query.start()

    # Laisser tourner 30 secondes pour capter les micro-batches
    try:
        spark.streams.awaitAnyTermination(timeout=30)
    except Exception as e:
        print(f"Stream timeout reached: {e}")
    finally:
        q1.stop()
        q2.stop()
        q3.stop()
        print("[✓] Démonstration Partie 4 terminée avec succès !")

    spark.stop()

if __name__ == "__main__":
    run_partie4()
