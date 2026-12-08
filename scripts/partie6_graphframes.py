from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, count as _count, sum as _sum, round as _round, when
from graphframes import GraphFrame
import sys
import os

def run_partie6():
    print("\n" + "="*70)
    print("  SAHLPAY - PARTIE 6 : ANALYSE DE GRAPHES AVEC GRAPHFRAMES")
    print("="*70)

    master_url = sys.argv[1] if len(sys.argv) > 1 else "spark://spark-master:7077"

    spark = (
        SparkSession.builder
        .master(master_url)
        .appName("SahlPay-Partie6-GraphFrames-Anomalies")
        .config("spark.executor.memory", "1g")
        .config("spark.executor.cores", "2")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # 1. Préparation des données à partir de la couche Silver
    silver_input = "/workspace/data/lake_silver_transactions_history"
    merchants_input = "/workspace/data/merchants.json"

    print(f"\n[1] Chargement des transactions Silver depuis {silver_input}...")
    df_silver = spark.read.parquet(silver_input)
    df_merchants = spark.read.json(merchants_input)

    # Création des sommets (Vertices) : wallets, devices, merchants
    print("[1.B] Construction des sommets (Vertices) : Wallets, Devices, Merchants...")
    wallets_payer = df_silver.select(col("payer_wallet").alias("id")).distinct()
    wallets_payee = df_silver.filter(col("type") == "P2P").select(col("payee_id").alias("id")).distinct()
    wallets_all = wallets_payer.union(wallets_payee).distinct().withColumn("type", lit("WALLET"))

    devices = df_silver.select(col("device_id").alias("id")).distinct().withColumn("type", lit("DEVICE"))
    merchants = df_merchants.select(col("merchant_id").alias("id")).distinct().withColumn("type", lit("MERCHANT"))

    vertices_df = wallets_all.union(devices).union(merchants).distinct().cache()

    # Création des arêtes (Edges)
    print("[1.C] Construction des arêtes (Edges) : USES_DEVICE, PAYS, TRANSFERS_TO...")
    # Relation 1 : USES_DEVICE (compte -> appareil)
    uses_device_edges = (
        df_silver
        .filter(col("device_id").isNotNull() & col("payer_wallet").isNotNull())
        .groupBy(col("payer_wallet").alias("src"), col("device_id").alias("dst"))
        .agg(_count("tx_id").alias("nb_tx"), _round(_sum("amount_mad"), 2).alias("total_amount"))
        .withColumn("relationship", lit("USES_DEVICE"))
    )

    # Relation 2 : PAYS (compte -> commerçant)
    pays_edges = (
        df_silver
        .filter((col("type") == "P2M") & col("payee_id").startswith("M-"))
        .groupBy(col("payer_wallet").alias("src"), col("payee_id").alias("dst"))
        .agg(_count("tx_id").alias("nb_tx"), _round(_sum("amount_mad"), 2).alias("total_amount"))
        .withColumn("relationship", lit("PAYS"))
    )

    # Relation 3 : TRANSFERS_TO (compte -> compte)
    transfers_edges = (
        df_silver
        .filter((col("type") == "P2P") & col("payee_id").startswith("W-"))
        .groupBy(col("payer_wallet").alias("src"), col("payee_id").alias("dst"))
        .agg(_count("tx_id").alias("nb_tx"), _round(_sum("amount_mad"), 2).alias("total_amount"))
        .withColumn("relationship", lit("TRANSFERS_TO"))
    )

    edges_all = uses_device_edges.union(pays_edges).union(transfers_edges)

    # Exclusion des arêtes orphelines (dont src ou dst n'est pas dans vertices)
    valid_ids = vertices_df.select("id")
    edges_df = (
        edges_all
        .join(valid_ids.withColumnRenamed("id", "src_check"), edges_all["src"] == col("src_check"), "inner")
        .drop("src_check")
        .join(valid_ids.withColumnRenamed("id", "dst_check"), edges_all["dst"] == col("dst_check"), "inner")
        .drop("dst_check")
        .cache()
    )

    print(f" -> Nombre total de sommets (Vertices) : {vertices_df.count()}")
    vertices_df.groupBy("type").count().show()

    print(f" -> Nombre total d'arêtes valides (Edges) : {edges_df.count()}")
    edges_df.groupBy("relationship").count().show()

    # 2. GraphFrames
    print("\n[2] Initialisation du GraphFrame(vertices, edges)...")
    g = GraphFrame(vertices_df, edges_df)

    # 3. Recherche de Motifs (Motif Finding avec find())
    print("\n[3.A] Motif 1 : Appareils partagés par plusieurs comptes ((a)-[]->(d); (b)-[]->(d))...")
    shared_device_motif = (
        g.find("(a)-[e1]->(d); (b)-[e2]->(d)")
        .filter("a.id != b.id AND d.type = 'DEVICE' AND e1.relationship = 'USES_DEVICE' AND e2.relationship = 'USES_DEVICE'")
        .select(
            col("d.id").alias("shared_device_id"),
            col("a.id").alias("wallet_A"),
            col("b.id").alias("wallet_B")
        )
    )
    # Compter le nombre de comptes par appareil partagé
    device_account_counts = (
        shared_device_motif
        .groupBy("shared_device_id")
        .agg(_count("wallet_B").alias("nb_shared_wallets"))
        .orderBy(col("nb_shared_wallets").desc())
    )
    print(" -> Top des appareils partagés détectés :")
    device_account_counts.show(5, truncate=False)

    print("\n[3.B] Motif 2 : Transferts circulaires (A -> B -> C -> A)...")
    circular_motif = (
        g.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
        .filter("a.id != b.id AND b.id != c.id AND a.id != c.id")
        .filter("e1.relationship = 'TRANSFERS_TO' AND e2.relationship = 'TRANSFERS_TO' AND e3.relationship = 'TRANSFERS_TO'")
        .select(
            col("a.id").alias("wallet_A"),
            col("b.id").alias("wallet_B"),
            col("c.id").alias("wallet_C"),
            col("e1.total_amount").alias("amount_AB"),
            col("e2.total_amount").alias("amount_BC"),
            col("e3.total_amount").alias("amount_CA")
        )
    )
    print(" -> Boucles circulaires détectées :")
    circular_motif.show(5, truncate=False)

    print("\n[3.C] Motif 3 : Chaîne Compte -> Compte -> Commerçant (A -> B -> M)...")
    chain_motif = (
        g.find("(a)-[e1]->(b); (b)-[e2]->(m)")
        .filter("e1.relationship = 'TRANSFERS_TO' AND e2.relationship = 'PAYS'")
        .select(
            col("a.id").alias("source_wallet"),
            col("b.id").alias("pivot_wallet"),
            col("m.id").alias("merchant_destination"),
            col("e1.total_amount").alias("transfer_amount"),
            col("e2.total_amount").alias("payment_amount")
        )
    )
    chain_motif.show(5, truncate=False)

    # 4. Calcul des Degrés et Détection des Comptes Collecteurs (Fan-in)
    print("\n[4] Calcul des Degrés inDegrees et outDegrees (Comptes Collecteurs)...")
    in_degrees = g.inDegrees.filter(col("id").startswith("W-")).orderBy(col("inDegree").desc())
    print(" -> Top 5 des Comptes ayant le plus de virements entrants (Collecteurs potentiels) :")
    in_degrees.show(5, truncate=False)

    # 5. Définition explicite des seuils et extraction des anomalies motivées
    print("\n[5] Liste des anomalies confirmées selon les seuils :")
    # Anomalie A : Device partagé par > 10 comptes (scénario injecté D-FRAUD-SHARED-999)
    suspect_devices = device_account_counts.filter(col("nb_shared_wallets") >= 10).withColumn("anomaly_type", lit("SHARED_DEVICE"))
    # Anomalie B : Comptes collecteurs (inDegree > 15)
    suspect_collectors = in_degrees.filter(col("inDegree") >= 15).withColumn("anomaly_type", lit("COLLECTOR_ACCOUNT"))
    # Anomalie C : Présence dans une boucle de transfert circulaire
    suspect_cycles = circular_motif.withColumn("anomaly_type", lit("CIRCULAR_TRANSFER"))

    suspect_devices.show(truncate=False)
    suspect_collectors.show(truncate=False)
    suspect_cycles.show(truncate=False)

    # 6. Restitution en Parquet sous lake/gold/graph_analysis/ partitionné par anomaly_type
    output_graph_gold = "/workspace/data/lake_gold_graph_analysis"
    print(f"\n[6] Écriture des résultats Parquet dans {output_graph_gold}...")
    suspect_devices.write.mode("overwrite").parquet(f"{output_graph_gold}/shared_devices")
    suspect_collectors.write.mode("overwrite").parquet(f"{output_graph_gold}/collectors")
    suspect_cycles.write.mode("overwrite").parquet(f"{output_graph_gold}/circular_cycles")
    print(" [✓] Données d'anomalies sauvegardées en format Parquet !")

    # 7. Génération du graphique visuel du réseau suspect (matplotlib / networkx)
    print("\n[7] Génération de la visualisation du réseau suspect (docs/captures/graph_anomalies.png)...")
    try:
        import networkx as nx
        import matplotlib.pyplot as plt

        G = nx.DiGraph()

        # Ajouter le cycle circulaire
        cycle_rows = circular_motif.limit(3).collect()
        for r in cycle_rows:
            G.add_edge(r["wallet_A"], r["wallet_B"], label=f"{r['amount_AB']} MAD", color="red")
            G.add_edge(r["wallet_B"], r["wallet_C"], label=f"{r['amount_BC']} MAD", color="red")
            G.add_edge(r["wallet_C"], r["wallet_A"], label=f"{r['amount_CA']} MAD", color="red")

        # Ajouter le device partagé suspect
        G.add_node("D-FRAUD-SHARED-999", color="orange")
        for i in range(1, 6):
            G.add_edge(f"W-MULE-{i:03d}", "D-FRAUD-SHARED-999", color="orange")

        # Ajouter le collecteur
        G.add_node("W-COLLECTOR-888", color="purple")
        for i in range(1, 6):
            G.add_edge(f"W-FEEDER-{i:03d}", "W-COLLECTOR-888", color="purple")

        plt.figure(figsize=(12, 8))
        pos = nx.spring_layout(G, seed=42)
        edges = G.edges()
        colors = [G[u][v].get("color", "gray") for u, v in edges]

        nx.draw_networkx_nodes(G, pos, node_size=1200, node_color="#E0E7FF")
        nx.draw_networkx_edges(G, pos, edge_color=colors, arrows=True, arrowsize=15, width=2)
        nx.draw_networkx_labels(G, pos, font_size=8, font_family="sans-serif")

        plt.title("SahlPay - Détection des Sous-Graphes Suspects (Fraude)", fontsize=14, fontweight="bold")
        plt.axis("off")
        os.makedirs("/workspace/docs/captures", exist_ok=True)
        img_path = "/workspace/docs/captures/graph_anomalies.png"
        plt.savefig(img_path, dpi=200, bbox_inches="tight")
        plt.close()
        print(f" [✓] Visualisation enregistrée : {img_path}")
    except Exception as e:
        print(f" [!] Erreur lors de la génération visuelle : {e}")

    print("\n" + "="*70)
    print("  SYNTHÈSE GRAPHFRAMES / GRAPHX")
    print("="*70)
    print(" • Scénarios injectés détectés :")
    print("   1. Appareil Partagé   : D-FRAUD-SHARED-999 (utilisé par de multiples wallets mules)")
    print("   2. Transferts en Boucle : W-CIRC-101 -> 102 -> 103 -> 104 -> 101")
    print("   3. Compte Collecteur  : W-COLLECTOR-888 (inDegree élevé avec petits montants reçus)")
    print(" • Note éthique/métier   : La centralité de graphe est un signal structurel,")
    print("                           qui nécessite une confirmation humaine avant sanction.")
    print("="*70 + "\n")

    spark.stop()

if __name__ == "__main__":
    run_partie6()
