// graphx_analysis.scala : analyse GraphX du graphe des transferts SahlPay
// Lancement (voir README) :
//   spark-shell --master spark://spark-master:7077 --total-executor-cores 2 -i graphx_analysis.scala
//
// Entrée  : s3a://lake/gold/graph_export/{vertices,edges}   (Parquet, produit par 06_graphframes.ipynb)
// Sortie  : s3a://lake/gold/graph_export/graphx_result       (Parquet : degrés, composante, PageRank)

import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.functions._

val base = "s3a://lake/gold/graph_export"

def time[R](label: String)(block: => R): R = {
  val t0 = System.nanoTime()
  val r = block
  println(f"[TIMING] $label%-26s ${(System.nanoTime() - t0) / 1e6}%.0f ms")
  r
}

// 1. Lecture des tables exportées : sommets = comptes, arêtes = TRANSFERS_TO
val vdf = spark.read.parquet(s"$base/vertices").filter(col("type") === "WALLET").select("id")
val edf = spark.read.parquet(s"$base/edges").filter(col("relationship") === "TRANSFERS_TO")
  .select("src", "dst", "nb_tx", "total_mad")

// 2. VertexId numérique (Long) unique et stable : rang dans l'ordre alphabétique des identifiants
val vertices: RDD[(VertexId, String)] =
  vdf.orderBy("id").rdd.map(_.getString(0)).zipWithIndex().map { case (id, i) => (i, id) }
val idIndex: RDD[(String, VertexId)] = vertices.map { case (i, id) => (id, i) }

// 3. Arêtes : on remplace les identifiants texte par les VertexId
val edges: RDD[Edge[Double]] = edf.rdd
  .map(r => (r.getString(0), (r.getString(1), r.getDouble(3))))
  .join(idIndex)
  .map { case (_, ((dst, amt), srcId)) => (dst, (srcId, amt)) }
  .join(idIndex)
  .map { case (_, ((srcId, amt), dstId)) => Edge(srcId, dstId, amt) }

val graph = Graph(vertices, edges).cache()
println(s"[GRAPHX] sommets = ${graph.numVertices} | aretes = ${graph.numEdges}")

// 4. Algorithmes
val inDeg  = time("inDegrees")           { val r = graph.inDegrees.cache();  r.count(); r }
val outDeg = time("outDegrees")          { val r = graph.outDegrees.cache(); r.count(); r }
val deg    = time("degrees")             { val r = graph.degrees.cache();    r.count(); r }
val cc     = time("connectedComponents") { val r = graph.connectedComponents().vertices.cache(); r.count(); r }
val pr     = time("pageRank(tol=1e-4)")  { val r = graph.pageRank(0.0001).vertices.cache();      r.count(); r }

// 5. Assemblage et export (les sommets de degré 0 sont absents des RDD de degrés : on les remplit à 0)
import spark.implicits._
val res = vertices.toDF("vid", "id")
  .join(inDeg.map { case (v, d) => (v, d) }.toDF("vid", "in_degree"), Seq("vid"), "left")
  .join(outDeg.map { case (v, d) => (v, d) }.toDF("vid", "out_degree"), Seq("vid"), "left")
  .join(deg.map { case (v, d) => (v, d) }.toDF("vid", "degree"), Seq("vid"), "left")
  .join(cc.map { case (v, c) => (v, c) }.toDF("vid", "component"), Seq("vid"), "left")
  .join(pr.map { case (v, p) => (v, p) }.toDF("vid", "pagerank"), Seq("vid"), "left")
  .na.fill(0, Seq("in_degree", "out_degree", "degree"))
res.cache()
res.write.mode("overwrite").parquet(s"$base/graphx_result")

// 6. Résultats à capturer
println("[GRAPHX] Top 10 PageRank")
res.orderBy(desc("pagerank")).select("id", "in_degree", "out_degree", "component", "pagerank").show(10, false)
println("[GRAPHX] Taille des composantes connexes (les 10 plus petites >= 3, puis la plus grande)")
val sizes = res.groupBy("component").count()
sizes.filter(col("count") >= 3).orderBy("count").show(10, false)
sizes.orderBy(desc("count")).show(1, false)
println("[GRAPHX] Top 10 degres entrants")
res.orderBy(desc("in_degree")).select("id", "in_degree", "out_degree", "degree").show(10, false)

spark.stop()
sys.exit(0)
