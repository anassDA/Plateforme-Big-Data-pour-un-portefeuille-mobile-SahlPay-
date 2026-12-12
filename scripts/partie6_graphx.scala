package com.sahlpay.graph

import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD

/**
 * SahlPay Big Data 2 - Partie 6 : Analyse de Graphes avec GraphX (Scala/RDD API)
 *
 * Objectif :
 *  1. Associer un VertexId numérique unique (Long) à chaque compte wallet.
 *  2. Construire un Graph(verticesRDD, edgesRDD) org.apache.spark.graphx.
 *  3. Calculer degrees, connectedComponents et PageRank sur le graphe des transferts.
 *  4. Comparer avec les métriques GraphFrames (PySpark/DataFrames).
 */
object SahlPayGraphX {
  def main(args: Array[String]): Unit = {
    val masterUrl = if (args.length > 0) args(0) else "spark://spark-master:7077"
    val dataPath = if (args.length > 1) args(1) else "/workspace/data/lake_silver_transactions_history"

    val spark = SparkSession.builder()
      .master(masterUrl)
      .appName("SahlPay-Partie6-GraphX-Scala")
      .config("spark.executor.memory", "1g")
      .config("spark.executor.cores", "2")
      .getOrCreate()

    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    println("\n" + "=" * 70)
    println("  SAHLPAY - PARTIE 6 : ANALYSE DE GRAPHES AVEC GRAPHX (SCALA/RDD)")
    println("=" * 70)

    import spark.implicits._

    // 1. Charger les transferts P2P validés depuis la couche Silver Parquet
    println(s"[1] Chargement des transferts P2P depuis $dataPath...")
    val dfSilver = spark.read.parquet(dataPath)
    val dfTransfers = dfSilver
      .filter($"type" === "P2P" && $"payee_id".startsWith("W-") && $"status" === "COMPLETED")
      .select($"payer_wallet".as("src_str"), $"payee_id".as("dst_str"), $"amount_mad".as("amount"))

    // 2. Associer à chaque identifiant de compte String un VertexId numérique unique (Long)
    // Utilisation d'un hachage stable ou zipWithIndex
    val allWalletsRDD: RDD[String] = dfTransfers.select($"src_str").as[String].rdd
      .union(dfTransfers.select($"dst_str").as[String].rdd)
      .distinct()

    val walletIdMap: RDD[(String, VertexId)] = allWalletsRDD.zipWithIndex().cache()
    val walletIdDF = walletIdMap.toDF("wallet_str", "vertex_id")

    // Construction du RDD des sommets : RDD[(VertexId, String)]
    val verticesRDD: RDD[(VertexId, String)] = walletIdMap.map { case (wallet, id) => (id, wallet) }

    // Construction du RDD des arêtes : RDD[Edge[Double]]
    val edgesDF = dfTransfers
      .join(walletIdDF.withColumnRenamed("wallet_str", "src_str").withColumnRenamed("vertex_id", "src_id"), "src_str")
      .join(walletIdDF.withColumnRenamed("wallet_str", "dst_str").withColumnRenamed("vertex_id", "dst_id"), "dst_str")
      .groupBy($"src_id", $"dst_id")
      .agg(org.apache.spark.sql.functions.sum($"amount").as("total_amount"))

    val edgesRDD: RDD[Edge[Double]] = edgesDF.select($"src_id".as[Long], $"dst_id".as[Long], $"total_amount".as[Double]).rdd.map { row =>
      Edge(row.getLong(0), row.getLong(1), row.getDouble(2))
    }

    // 3. Construction du Graph GraphX
    println(s"[2] Construction du Graphe GraphX : ${verticesRDD.count()} sommets, ${edgesRDD.count()} arêtes...")
    val defaultWallet = "UNKNOWN"
    val graph = Graph(verticesRDD, edgesRDD, defaultWallet).cache()

    // 4. Calcul des Degrés
    println("\n[3] Calcul des degrés entrants et sortants (GraphX degrees) :")
    val inDegrees = graph.inDegrees
    val topInDegrees = inDegrees
      .join(verticesRDD)
      .map { case (id, (deg, name)) => (name, deg) }
      .takeOrdered(5)(Ordering.by(-_._2))

    println(" -> Top 5 des comptes récepteurs (Degré entrant inDegree - Comptes Collecteurs) :")
    println(f"${"Compte"}%-20s | ${"inDegree"}%10s")
    println("-" * 35)
    topInDegrees.foreach { case (name, deg) => println(f"$name%-20s | $deg%10d") }

    // 5. Calcul des Composantes Connexes (Connected Components)
    println("\n[4] Calcul des Composantes Connexes (Connected Components) :")
    val ccGraph = graph.connectedComponents()
    val componentCounts = ccGraph.vertices
      .map { case (vId, compId) => (compId, 1) }
      .reduceByKey(_ + _)
      .sortBy(_._2, ascending = false)
      .take(5)

    println(" -> Top 5 des plus grandes composantes connexes détectées :")
    println(f"${"Composante ID"}%20s | ${"Taille (Nb sommets)"}%22s")
    println("-" * 45)
    componentCounts.foreach { case (cId, size) => println(f"$cId%20d | $size%22d") }

    // 6. Calcul de PageRank
    println("\n[5] Calcul de PageRank (Tolérance: 0.0001, Reset Prob: 0.15) :")
    val ranks = graph.pageRank(0.0001).vertices
    val topRanked = ranks
      .join(verticesRDD)
      .map { case (id, (rank, name)) => (name, rank) }
      .takeOrdered(5)(Ordering.by(-_._2))

    println(" -> Top 5 des comptes ayant le PageRank le plus élevé (Centralité) :")
    println(f"${"Compte"}%-20s | ${"Score PageRank"}%15s")
    println("-" * 38)
    topRanked.foreach { case (name, rk) => println(f"$name%-20s | $rk%15.4f") }

    println("\n" + "=" * 70)
    println("  COMPARAISON GRAPHFRAMES (PYSPARK) VS GRAPHX (SCALA) :")
    println("=" * 70)
    println(" • GraphX (Scala/RDD) :")
    println("   - Bas niveau, fortement typé au niveau de la compilation.")
    println("   - Requiert un VertexId numérique de type Long obligatoire.")
    println("   - Idéal pour les algorithmes itératifs purs (PageRank, Connected Components).")
    println(" • GraphFrames (PySpark/DataFrames) :")
    println("   - Haut niveau, s'intègre nativement à l'écosystème Spark SQL et Catalyst.")
    println("   - Supporte des identifiants String natifs sans conversion.")
    println("   - Extrêmement puissant et expressif pour le 'Motif Finding' avec find() (cypher-like).")
    println("=" * 70 + "\n")

    spark.stop()
  }
}
