from pyspark.sql import SparkSession
import json
import sys

def run_partie2():
    print("\n" + "="*70)
    print("  SAHLPAY - PARTIE 2 : TRAITEMENT BATCH AVEC SPARKCORE (RDD)")
    print("="*70)

    master_url = sys.argv[1] if len(sys.argv) > 1 else "spark://spark-master:7077"

    spark = (
        SparkSession.builder
        .master(master_url)
        .appName("SahlPay-Partie2-Batch-RDD")
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "2")
        .getOrCreate()
    )

    sc = spark.sparkContext
    # Reduce Spark verbosity for clean console output
    sc.setLogLevel("WARN")

    data_path = "/workspace/data/transactions_history.jsonl"
    print(f"\n[1] Chargement du fichier via sc.textFile('{data_path}')...")

    # 1. Charger le fichier en RDD et parser chaque ligne avec json.loads
    # Transformation (Lazy)
    raw_lines_rdd = sc.textFile(data_path)
    parsed_tx_rdd = raw_lines_rdd.map(lambda line: json.loads(line))

    total_records = parsed_tx_rdd.count() # Action
    print(f" -> Nombre total d'événements chargés : {total_records}")

    # 2. Avec filter, garder uniquement les transactions COMPLETED
    # Transformation (Lazy)
    completed_rdd = parsed_tx_rdd.filter(lambda tx: tx.get("status") == "COMPLETED").cache() # Cache pour réutilisation

    completed_count = completed_rdd.count() # Action
    print(f"[2] Nombre de transactions COMPLETED : {completed_count} ({round(completed_count/total_records*100, 2)}%)")

    # 3. Avec map + reduceByKey, calculer le montant total encaissé par ville
    # Transformation: map -> (city, amount)
    # Transformation: reduceByKey -> (city, sum_amount)
    city_amount_rdd = (
        completed_rdd
        .map(lambda tx: (tx.get("city", "Inconnu"), float(tx.get("amount_mad", 0.0))))
        .reduceByKey(lambda a, b: a + b)
    )

    total_by_city = city_amount_rdd.collect() # Action
    print("\n[3] Montant total encaissé par ville (reduceByKey) :")
    print(f"{'Ville':<15} | {'Montant Total (MAD)':>20}")
    print("-" * 38)
    for city, amt in sorted(total_by_city, key=lambda x: x[1], reverse=True):
        print(f"{city:<15} | {amt:>20,.2f} MAD")

    # 4. Calculer le montant moyen par transaction et par ville en un seul passage
    # Utilisation de reduceByKey avec (somme, count)
    # Transformation: map -> (city, (amount, 1))
    # Transformation: reduceByKey -> (city, (sum_amount, count))
    # Transformation: mapValues -> (city, (sum, count, avg))
    city_avg_rdd = (
        completed_rdd
        .map(lambda tx: (tx.get("city", "Inconnu"), (float(tx.get("amount_mad", 0.0)), 1)))
        .reduceByKey(lambda x, y: (x[0] + y[0], x[1] + y[1]))
        .mapValues(lambda stats: (stats[0], stats[1], round(stats[0] / stats[1], 2)))
    )

    avg_by_city = city_avg_rdd.collect() # Action
    print("\n[4] Montant total et montant moyen par ville (un seul passage) :")
    print(f"{'Ville':<15} | {'Nb Transactions':>15} | {'Total (MAD)':>18} | {'Moyenne/Tx (MAD)':>18}")
    print("-" * 72)
    for city, (total, count, avg) in sorted(avg_by_city, key=lambda x: x[1][0], reverse=True):
        print(f"{city:<15} | {count:>15,d} | {total:>15,.2f} MAD | {avg:>15,.2f} MAD")

    # 5. Afficher le top 5 des commerçants par nombre de paiements validés
    # Filtrer uniquement les paiements marchands (type == 'P2M')
    # Transformation: map -> (payee_id, 1)
    # Transformation: reduceByKey -> (payee_id, count)
    # Action: takeOrdered (descending by count)
    merchant_tx_rdd = (
        completed_rdd
        .filter(lambda tx: tx.get("type") == "P2M" and str(tx.get("payee_id", "")).startswith("M-"))
        .map(lambda tx: (tx.get("payee_id"), 1))
        .reduceByKey(lambda a, b: a + b)
    )

    top5_merchants = merchant_tx_rdd.takeOrdered(5, key=lambda x: -x[1]) # Action
    print("\n[5] Top 5 des commerçants par nombre de paiements validés :")
    print(f"{'Rang':<5} | {'Identifiant Commerçant':<25} | {'Paiements Validés':>18}")
    print("-" * 54)
    for rank, (m_id, count) in enumerate(top5_merchants, start=1):
        print(f"#{rank:<4} | {m_id:<25} | {count:>18,d}")

    # 6. Afficher le Lineage avec toDebugString()
    print("\n[6] Lineage du RDD city_avg_rdd (toDebugString()) :")
    print("-" * 70)
    lineage_str = city_avg_rdd.toDebugString().decode('utf-8')
    print(lineage_str)
    print("-" * 70)

    print("\n[ANALYSE THÉORIQUE RDD]")
    print(" • Transformations (Lazy) : textFile(), map(), filter(), reduceByKey(), mapValues()")
    print(" • Actions (Eager)        : count(), collect(), takeOrdered()")
    print(" • Shuffle                : Déclenché par reduceByKey() (Wide Dependency, échange inter-noeuds)")
    print(" • Tolérance aux pannes   : Le graphe d'ascendance (Lineage / DAG) permet de recalculer")
    print("                           uniquement les partitions perdues sans refaire tout le calcul.")
    print("="*70 + "\n")

    spark.stop()

if __name__ == "__main__":
    run_partie2()
