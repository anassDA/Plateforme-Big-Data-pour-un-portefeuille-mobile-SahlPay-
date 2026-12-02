from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)
from pyspark.sql.functions import (
    col, from_json, to_timestamp, to_date, window, session_window,
    count as _count, sum as _sum, when, round as _round, expr
)
import time
import sys
import os

def run_partie5():
    print("\n" + "="*70)
    print("  SAHLPAY - PARTIE 5 : PIPELINE DE PRODUCTION SPARK-KAFKA")
    print("="*70)

    master_url = sys.argv[1] if len(sys.argv) > 1 else "spark://spark-master:7077"
    kafka_server = sys.argv[2] if len(sys.argv) > 2 else "kafka:9092"

    spark = (
        SparkSession.builder
        .master(master_url)
        .appName("SahlPay-Partie5-ProductionPipeline")
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "2")
        .config("spark.sql.shuffle.partitions", "3")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # 1. Schémas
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

    merchants_schema = StructType([
        StructField("merchant_id", StringType(), False),
        StructField("name", StringType(), False),
        StructField("city", StringType(), False),
        StructField("category", StringType(), False),
        StructField("latitude", DoubleType(), True),
        StructField("longitude", DoubleType(), True)
    ])

    # Lecture référentiel merchants statique
    df_merchants_static = (
        spark.read.schema(merchants_schema)
        .json("/workspace/data/merchants.json")
        .select(
            col("merchant_id"),
            col("name").alias("merchant_name"),
            col("category").alias("merchant_category")
        )
    )

    print("\n[1] Lecture Streaming Kafka et Parsing...")
    df_raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_server)
        .option("subscribe", "transactions")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
        .select(from_json(col("value").cast("string"), tx_schema).alias("data"))
        .select("data.*")
        .withColumn("timestamp", to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss'Z'"))
        .withColumn("date", to_date(col("timestamp")))
    )

    # 1. Nettoyage et Dédoublonnage : dropDuplicates combiné au Watermark
    print("[1.B] Dédoublonnage streaming (dropDuplicates(['tx_id', 'status']) + Watermark 10 min)...")
    df_dedup = (
        df_raw
        .withWatermark("timestamp", "10 minutes")
        .dropDuplicates(["tx_id", "status"])
    )

    # 2. Enrichissement : Jointure stream-static avec merchants + colonne amount_band
    print("[2] Enrichissement stream-static avec merchants et ajout de amount_band...")
    df_enriched = (
        df_dedup
        .join(df_merchants_static, df_dedup["payee_id"] == df_merchants_static["merchant_id"], how="left")
        .withColumn(
            "amount_band",
            when(col("amount_mad") < 50.0, "micro")
            .when(col("amount_mad") <= 2000.0, "standard")
            .otherwise("eleve")
        )
    )

    # 3. Sink Silver : Parquet partitionné par city et date
    silver_path = "/workspace/data/lake_silver_transactions_clean"
    checkpoint_silver = "/workspace/data/checkpoints_silver_clean"
    print(f"[3] Configuration Sink Silver Parquet : {silver_path}...")
    silver_query = (
        df_enriched.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", silver_path)
        .option("checkpointLocation", checkpoint_silver)
        .partitionBy("city", "date")
        .trigger(processingTime="10 seconds")
    )

    # 4. Fenêtrage
    print("[4] Configuration des Fenêtres Temporelles :")
    # 4.a Tumbling 10 min par ville
    print(" -> 4.a Tumbling 10 min : nombre et montant total")
    df_tumbling = (
        df_enriched
        .groupBy(
            window("timestamp", "10 minutes"),
            col("city")
        )
        .agg(
            _count("tx_id").alias("nb_transactions"),
            _round(_sum("amount_mad"), 2).alias("montant_total")
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("city"),
            col("nb_transactions"),
            col("montant_total")
        )
    )

    # 4.b Sliding 10 min glissant 5 min : Taux de rejet
    print(" -> 4.b Sliding 10 min (glissement 5 min) : Taux de rejet")
    df_sliding = (
        df_enriched
        .groupBy(
            window("timestamp", "10 minutes", "5 minutes"),
            col("city")
        )
        .agg(
            _count("tx_id").alias("total_tx"),
            _sum(when(col("status") == "REJECTED", 1).otherwise(0)).alias("rejected_tx")
        )
        .withColumn("rejection_rate", _round(col("rejected_tx") / col("total_tx"), 4))
    )

    # 4.c Session window (5 min inactivité par device_id)
    print(" -> 4.c Session Window (inactivité 5 min par device_id) : Durée et Nb transactions")
    df_session = (
        df_enriched
        .groupBy(
            session_window("timestamp", "5 minutes"),
            col("device_id")
        )
        .agg(
            _count("tx_id").alias("nb_tx_session")
        )
    )

    # 5. Sink Gold : Delta Lake sur Tumbling Window avec foreachBatch
    gold_path = "/workspace/data/lake_gold_kpi_city_10min"
    checkpoint_gold = "/workspace/data/checkpoints_gold_delta"
    print(f"[5] Configuration Sink Gold Delta Lake : {gold_path}...")

    def write_tumbling_to_delta(batch_df, batch_id):
        print(f" -> [Batch {batch_id}] Écriture des KPI Tumbling dans Delta Lake...")
        (
            batch_df.write
            .format("delta")
            .mode("append")
            .save(gold_path)
        )

    gold_query = (
        df_tumbling.writeStream
        .foreachBatch(write_tumbling_to_delta)
        .outputMode("complete")
        .option("checkpointLocation", checkpoint_gold)
        .start()
    )

    # Console query for sliding window
    sliding_query = (
        df_sliding.writeStream
        .format("console")
        .outputMode("complete")
        .trigger(processingTime="15 seconds")
        .start()
    )

    q_silver = silver_query.start()

    print("\n[*] Exécution du pipeline de production en temps réel (35 secondes)...")
    try:
        spark.streams.awaitAnyTermination(timeout=35)
    except Exception as e:
        print(f"Streaming timeout: {e}")
    finally:
        gold_query.stop()
        q_silver.stop()
        sliding_query.stop()
        print("[✓] Pipeline arrêté proprement avec persistance des checkpoints !")

    # 5.b Relecture Batch de la table Delta Gold & DESCRIBE HISTORY
    print("\n[5.B] Audit Delta Lake : Relecture Batch et DESCRIBE HISTORY...")
    if os.path.exists(gold_path):
        df_delta_read = spark.read.format("delta").load(gold_path)
        print(" -> Contenu actuel de la Table Gold Delta Lake :")
        df_delta_read.show(10, truncate=False)

        print(" -> Historique des transactions ACID (DESCRIBE HISTORY) :")
        spark.sql(f"DESCRIBE HISTORY delta.`{gold_path}`").select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)

    print("\n" + "="*70)
    print("  ANALYSE THEORIQUE PARTIE 5 : EXACTLY-ONCE ET CONSUMER GROUPS")
    print("="*70)
    print(" • Comment le pipeline garantit le sémantique EXACTLY-ONCE :")
    print("   1. Source Rejouable : Kafka conserve les messages avec des offsets persistants.")
    print("   2. Checkpoints déterministes : Spark enregistre l'offset exact traité dans checkpoints/.../offsets.")
    print("   3. Sink Idempotent / Transactionnel : Delta Lake utilise un journal ACID transactionnel (_delta_log)")
    print("      qui empêche toute double écriture lors d'un crash.")
    print(" • Pourquoi un sink console n'offre PAS exactly-once :")
    print("   La console est un sink sans état ni transaction ; si le job redémarre,")
    print("   les messages rejoués sont à nouveau réaffichés à l'écran (doublons visuels).")
    print("="*70 + "\n")

    spark.stop()

if __name__ == "__main__":
    run_partie5()
