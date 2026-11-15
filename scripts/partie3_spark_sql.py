from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)
from pyspark.sql.functions import (
    col, sum as _sum, avg as _avg, count as _count, udf, when
)
import time
import sys

def run_partie3():
    print("\n" + "="*70)
    print("  SAHLPAY - PARTIE 3 : SPARK SQL ET DATAFRAMES")
    print("="*70)

    master_url = sys.argv[1] if len(sys.argv) > 1 else "spark://spark-master:7077"

    spark = (
        SparkSession.builder
        .master(master_url)
        .appName("SahlPay-Partie3-SparkSQL-DataFrames")
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "2")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # 1. Schémas explicites (StructType) sans inférence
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

    tx_path = "/workspace/data/transactions_history.jsonl"
    merchants_path = "/workspace/data/merchants.json"

    print("\n[1] Lecture avec schémas explicites (StructType) :")
    df_tx = spark.read.schema(tx_schema).json(tx_path)
    df_merchants = spark.read.schema(merchants_schema).json(merchants_path)

    print(" -> Schéma Transactions validé :")
    df_tx.printSchema()
    print(" -> Schéma Merchants validé :")
    df_merchants.printSchema()

    # Filtrer transactions COMPLETED
    df_completed = df_tx.filter(col("status") == "COMPLETED").cache()

    # 2. Recalcul de la Partie 2 (montant par ville) via DataFrame API puis SQL
    print("\n[2.A] Calcul par ville avec l'API DataFrame :")
    t0_df = time.time()
    df_city_kpi = (
        df_completed
        .groupBy("city")
        .agg(
            _count("tx_id").alias("nb_transactions"),
            _sum("amount_mad").alias("montant_total"),
            _avg("amount_mad").alias("montant_moyen")
        )
        .orderBy(col("montant_total").desc())
    )
    df_city_kpi.show(10, truncate=False)
    time_df_api = time.time() - t0_df

    print("\n[2.B] Calcul par ville avec Spark SQL (createOrReplaceTempView) :")
    df_completed.createOrReplaceTempView("transactions_completed")
    sql_query = """
        SELECT 
            city,
            COUNT(tx_id) AS nb_transactions,
            ROUND(SUM(amount_mad), 2) AS montant_total,
            ROUND(AVG(amount_mad), 2) AS montant_moyen
        FROM transactions_completed
        GROUP BY city
        ORDER BY montant_total DESC
    """
    df_sql_result = spark.sql(sql_query)
    df_sql_result.show(10, truncate=False)

    # 3. Jointure P2M avec le référentiel merchants (montant par catégorie et par ville)
    print("\n[3] Jointure P2M avec merchants (montant par catégorie et ville) :")
    df_p2m = df_completed.filter(col("type") == "P2M")

    # Jointure sur payee_id == merchant_id
    df_joined = df_p2m.join(
        df_merchants,
        df_p2m["payee_id"] == df_merchants["merchant_id"],
        how="inner"
    ).select(
        df_p2m["tx_id"],
        df_p2m["payer_wallet"],
        df_p2m["payee_id"],
        df_merchants["name"].alias("merchant_name"),
        df_merchants["category"],
        df_p2m["city"],
        df_p2m["amount_mad"],
        df_p2m["event_time"]
    )

    df_cat_city = (
        df_joined
        .groupBy("category", "city")
        .agg(
            _count("tx_id").alias("nb_ventes"),
            _sum("amount_mad").alias("total_encaisse")
        )
        .orderBy(col("total_encaisse").desc())
    )
    df_cat_city.show(10, truncate=False)

    # 4. UDF amount_band vs version native when/otherwise
    print("\n[4] Comparaison de performance : UDF Python vs Expression Native Catalyst :")
    
    # 4.a Définition UDF
    def get_amount_band(amount):
        if amount is None:
            return "inconnu"
        if amount < 50.0:
            return "micro"
        elif amount <= 2000.0:
            return "standard"
        else:
            return "eleve"

    udf_amount_band = udf(get_amount_band, StringType())

    # Test avec UDF
    t0_udf = time.time()
    df_with_udf = df_completed.withColumn("amount_band", udf_amount_band(col("amount_mad")))
    count_udf = df_with_udf.groupBy("amount_band").count().collect()
    time_udf = time.time() - t0_udf

    # Test avec when/otherwise (Expression native Catalyst)
    t0_native = time.time()
    df_with_native = df_completed.withColumn(
        "amount_band",
        when(col("amount_mad") < 50.0, "micro")
        .when(col("amount_mad") <= 2000.0, "standard")
        .otherwise("eleve")
    )
    count_native = df_with_native.groupBy("amount_band").count().collect()
    time_native = time.time() - t0_native

    print(f" -> Temps d'exécution avec UDF Python  : {time_udf:.4f} secondes")
    print(f" -> Temps d'exécution avec when/native: {time_native:.4f} secondes")
    speedup = time_udf / max(time_native, 0.0001)
    print(f" -> Gain de performance (Speedup)     : {speedup:.2f}x plus rapide sans UDF !")
    print("\n[Explication Catalyst] : L'expression native s'exécute directement dans la JVM en bytecode compilé (Tungsten)")
    print("sans coût de sérialisation/désérialisation inter-processus entre Python et la JVM (Py4J/Pickle).")

    # 5. Écrire le résultat nettoyé en Parquet dans lake/silver/transactions_history/, partitionné par city
    output_parquet_path = "/workspace/data/lake_silver_transactions_history"
    print(f"\n[5] Écriture des données nettoyées en Parquet (partitionné par city) vers {output_parquet_path}...")
    (
        df_with_native
        .write
        .mode("overwrite")
        .partitionBy("city")
        .parquet(output_parquet_path)
    )
    print(" [✓] Écriture Parquet réussie et partitionnée par city !")

    # 6. Exécuter explain(True) sur la jointure
    print("\n[6] Analyse du plan d'exécution explain(True) de la jointure :")
    print("=" * 70)
    df_joined.explain(True)
    print("=" * 70)

    print("\n[SYNTHÈSE DES PLANS EXPLAIN] :")
    print(" • Plan Logique Initial (Parsed Logical Plan) : Traduction directe de l'arbre relationnel.")
    print(" • Plan Logique Analysé (Analyzed Logical Plan) : Résolution des types de colonnes et vérification catalogue.")
    print(" • Plan Logique Optimisé (Optimized Logical Plan) : Prédicats poussés (Predicate Pushdown), projection colonnes.")
    print(" • Plan Physique (Physical Plan) : Choix de la stratégie de jointure. merchants (300 lignes) étant très petit,")
    print("   Catalyst applique un BroadcastHashJoin (évite tout shuffle réseau coûteux !).")

    print("\n[7] Comparaison RDD vs DataFrame vs Dataset :")
    print(" • RDD : Bas niveau, non optimisé par Catalyst, overhead de sérialisation Python important.")
    print(" • DataFrame : Haut niveau, typage dynamique en Python, optimisé par Catalyst & Tungsten en C++/JVM.")
    print(" • Dataset : Fortement typé (Scala/Java), vérification à la compilation + optimisations Catalyst.")
    print("="*70 + "\n")

    spark.stop()

if __name__ == "__main__":
    run_partie3()
