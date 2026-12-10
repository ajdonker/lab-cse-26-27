package project 

import org.apache.spark.sql.SparkSession
import utils._
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.functions._
import org.apache.spark.{HashPartitioner, SparkConf}
import org.apache.spark.rdd.RDD

object Main {
    def toLong(column: String) =
        col(column).cast("decimal(38,10)").cast("long")

    def toInt(column: String) =
        col(column).cast("decimal(38,10)").cast("int")

    def loadPlayerRecords(
        spark: SparkSession,
        path: String
    ): RDD[PlayerRecord] = {

        import spark.implicits._

        val paths = Commons.resolveGlobPaths(spark.sparkContext, path)

        println(s"Found ${paths.length} files:")
        paths.foreach(println)

        val playersCSV = spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .option("escape", "\"")
            .csv(paths: _*)

        val rddPlayerRecords = playersCSV.select(
            toLong("match_id").as("matchId"),
            toLong("account_id").as("accountId"),
            toInt("team_number").as("teamNumber"),
            toInt("hero_id").as("heroId"),
            toInt("patch"),
            toInt("lane_role").as("laneRole"),
            toLong("kills"),
            toLong("deaths"),
            toLong("assists"),
            toLong("hero_damage").as("heroDamage"),
            toLong("tower_damage").as("towerDamage"),
            toLong("hero_healing").as("heroHealing"),
            toLong("total_gold").as("totalGold"),
            toLong("total_xp").as("totalXp"),
            toInt("win")
        ).as[PlayerRecord].rdd

        rddPlayerRecords
    }
    def samplePlayerRecords(
        players: RDD[PlayerRecord],
        fraction: Double,
        seed: Int
    ): RDD[PlayerRecord] = {

        require(fraction >= 0.0 && fraction <= 1.0)

        players.filter { player =>

            val hash = scala.util.hashing.MurmurHash3.stringHash(
                player.matchId.toString,
                seed
            )

            val normalizedHash =
                Math.floorMod(hash, 1000000) / 1000000.0

            normalizedHash < fraction
        }
    }
    val path_to_datasets = "/datasets/project/"
    // i want to combine all 2026 data, take sample from that 
    val path_2026 = path_to_datasets + "2026*"
    // then main dataset should be 2025/2026 players.csv + joins on the other data 
    val path_players_2026 = path_2026 + "/players.csv"
    
    val sampleFraction = 0.10 

    val sampleSeed = 42

    def main(args: Array[String]): Unit = {
        val sparkConf = new SparkConf() 
         .setAppName("Dota Analysis Project")

        val spark = SparkSession.builder.config(sparkConf).getOrCreate()
        val sqlContext = spark.sqlContext 
        import sqlContext.implicits._

        if(args.length < 2){
        println("The first parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
        println("The second parameter should indicate the job: "
            + "1 for full dataset loading, "
            + "2 for sampled dataset loading "
            )
        spark.stop()
        return
        }

        val deploymentMode = args(0)
        Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
        spark.sparkContext.setLogLevel("ERROR")
        var writeMode = deploymentMode
        if(deploymentMode == "sharedRemote") {
            writeMode = "remote"
        }

        val job = args(1)

        val resolvedPath = Commons.getDatasetPath(deploymentMode, path_players_2026)

        println(s"Resolved path: $resolvedPath")

        if(job=="1") {
            val rddPlayerRecords = loadPlayerRecords(spark, resolvedPath)
            val count = rddPlayerRecords.count()
            println(s"Total player records: $count")
            println(s"Partitions: ${rddPlayerRecords.getNumPartitions}")
            val matchCount = rddPlayerRecords
                .map(_.matchId)
                .distinct()
                .count()

            println(s"Total matches: $matchCount")

            println(s"Average players per match: ${
                count.toDouble / matchCount
            }")
        }
        else if(job == "2") {
            val rddPlayerRecords = loadPlayerRecords(spark, resolvedPath)

            val sampledPlayers = samplePlayerRecords(rddPlayerRecords, sampleFraction, sampleSeed)

            val count = sampledPlayers.count()

            println(s"Sample fraction: $sampleFraction")
            println(s"Sample seed: $sampleSeed")
            println(s"Sampled player records: $count")
            println(s"Partitions: ${sampledPlayers.getNumPartitions}")

            // check for matches with <10 
            val incompleteMatches = sampledPlayers
                .map(p => (p.matchId, 1))
                .reduceByKey(_ + _)
                .filter { case (_, count) => count != 10 }
                .count()

            println(s"Incomplete matches: $incompleteMatches")

        }
        else if(job == "3") {
            // job defined in PlayerContributionJob.scala
            val players = loadPlayerRecords(spark, resolvedPath)
            val sampledPlayers = samplePlayerRecords(players,
            sampleFraction,
            sampleSeed)

            PlayerContributionJob.run(sampledPlayers)
        }
        else {
            println("Wrong job number")
        }
    }
}