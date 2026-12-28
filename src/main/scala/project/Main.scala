package project 

import org.apache.spark.sql.SparkSession
import utils._
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.functions._
import org.apache.spark.{HashPartitioner, SparkConf}
import org.apache.spark.rdd.RDD
import org.apache.spark.storage.StorageLevel
import org.apache.spark.sql.{SaveMode, Encoders}

object Main {
    def benchmarkPlayerContribution(spark: SparkSession, players: => RDD[PlayerRecord],
    mode: String, variant: String = "baseline"): Unit = {

        val sc = spark.sparkContext

        sc.setJobGroup(
            "benchmark",
            s"Player contribution benchmark: $mode"
        )

        val startTime = System.nanoTime()
    
        val inputPlayers = players

        val results = RoleAwarePlayerContributionJob.run(
            inputPlayers,
            validate = false,
            variant = variant
        )
        
        println(s"Algorithm variant: $variant")

        val endTime = System.nanoTime()

        sc.clearJobGroup()

        val elapsed = (endTime - startTime) / 1e9

        println(s"\nApplication ID: ${sc.applicationId}")
        println(s"Benchmark mode: $mode")
        println(s"Sample fraction: $sampleFraction")
        println(s"Sample seed: $sampleSeed")
        println(s"Input partitions: ${inputPlayers.getNumPartitions}")
        println(s"Execution time: $elapsed seconds")

        RoleAwarePlayerContributionJob.printResults(results)
    }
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
            toInt("win"),
            expr("try_cast(obs_placed as double)").as("observerWards"),
            expr("try_cast(sen_placed as double)").as("sentryWards"),
            expr("try_cast(camps_stacked as double)").as("campsStacked"),
            expr("try_cast(stuns as double)").as("stuns")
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
    def loadSample(spark: SparkSession, path: String): RDD[PlayerRecord] = {
        import spark.implicits._

        spark.read
            .parquet(path)
            .as[PlayerRecord]
            .rdd
    }
    val path_to_datasets = "/datasets/project/"
    // i want to combine all 2026 data, take sample from that 
    val path_2026 = path_to_datasets + "2026*"
    // then main dataset should be 2025/2026 players.csv + joins on the other data 
    val path_players_2026 = path_2026 + "/players.csv"

    val path_players = path_to_datasets + "202[56]*/players.csv"
    
    val sampleFraction = 1.0  // set to 1.0 to try out on entire dataset for 2026  

    val sampleSeed = 42

    // val samplePath = path_to_datasets +
    //     s"samples/players_2026_seed${sampleSeed}_frac${sampleFraction}_v2.parquet"

    val samplePath = path_to_datasets + s"samples/players_2025_2026_seed${sampleSeed}_frac${sampleFraction}_v2.parquet"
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

        val resolvedPath = Commons.getDatasetPath(deploymentMode, path_players)

        println(s"Resolved path: $resolvedPath")

        println(s"Application ID: ${spark.sparkContext.applicationId}")
        // need to check it to match in collect_metrics.py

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
            val players = loadPlayerRecords(spark, resolvedPath)

            val sampledPlayers = samplePlayerRecords(
                players,
                sampleFraction,
                sampleSeed
            )

            val resolvedSamplePath = Commons.getDatasetPath(
                deploymentMode,
                samplePath
            )

            val sampledDS = spark.createDataset(sampledPlayers)(
                Encoders.product[PlayerRecord]
            )

            sampledDS.write
                .mode(SaveMode.ErrorIfExists)
                .parquet(resolvedSamplePath)

            println(s"Sample saved to: $resolvedSamplePath")

            val savedCount = spark.read
                .parquet(resolvedSamplePath)
                .count()

            println(s"Sample fraction: $sampleFraction")
            println(s"Sample seed: $sampleSeed")
            println(s"Saved player records: $savedCount")
        }
        else if (job == "3") {

            val mode =
                if (args.length >= 3) args(2)
                else "csv"
            
            val variant =
                if (args.length >= 4) args(3)
                else "baseline"

            val resolvedSamplePath = Commons.getDatasetPath(
                deploymentMode,
                samplePath
            )

            if (mode == "csv") {

                benchmarkPlayerContribution(
                    spark,
                    samplePlayerRecords(
                        loadPlayerRecords(spark, resolvedPath),
                        sampleFraction,
                        sampleSeed
                    ),
                    mode,
                    variant
                )

            }

            else if (mode == "parquet") {

                benchmarkPlayerContribution(
                    spark,
                    loadSample(spark, resolvedSamplePath),
                    mode,
                    variant
                )

            }

            else if (mode == "cached") {

                spark.sparkContext.setJobGroup(
                    "preparation",
                    "Load and materialize benchmark input"
                )

                val preparationStart = System.nanoTime()

                val players = loadSample(
                    spark,
                    resolvedSamplePath
                ).persist(StorageLevel.MEMORY_AND_DISK)

                val count = players.count()

                val preparationTime =
                    (System.nanoTime() - preparationStart) / 1e9

                spark.sparkContext.clearJobGroup()

                println(s"Materialized player records: $count")
                println(s"Preparation time: $preparationTime seconds")

                try {
                    benchmarkPlayerContribution(
                        spark,
                        players,
                        mode,
                        variant
                    )
                } finally {
                    players.unpersist()
                }

            }

            else {
                println("Unknown input mode. Use csv, parquet or cached.")
            }
        }
        else if (job == "4") {
            
        }
        else {
            println("Wrong job number")
        }
    }
}