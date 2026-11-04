from pyspark.sql import SparkSession
import os
import sys

def test_cluster():
    print("\n" + "="*50)
    print("  SAHLPAY - PARTIE 1 : TEST DE CONNEXION AU CLUSTER")
    print("="*50)

    # Master URL can be passed as argument or default to spark-master:7077
    master_url = sys.argv[1] if len(sys.argv) > 1 else "spark://spark-master:7077"

    spark = (
        SparkSession.builder
        .master(master_url)
        .appName("SahlPay-Partie1-Validation")
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "2")
        .getOrCreate()
    )

    sc = spark.sparkContext

    print(f"\n[✓] Connexion réussie au Cluster Spark !")
    print(f" -> Version de Spark      : {spark.version}")
    print(f" -> Master                : {sc.master}")
    print(f" -> AppName               : {sc.appName}")
    print(f" -> Cœurs disponibles     : {sc.defaultParallelism}")
    print("="*50 + "\n")

    # Quick distributed test: parallelize a simple RDD
    rdd = sc.parallelize(range(1, 101), 4)
    total = rdd.reduce(lambda a, b: a + b)
    print(f"[✓] Test RDD distribué calculé par les Workers : Somme(1..100) = {total} (Attendu: 5050)")
    print("="*50 + "\n")

    spark.stop()

if __name__ == "__main__":
    test_cluster()
