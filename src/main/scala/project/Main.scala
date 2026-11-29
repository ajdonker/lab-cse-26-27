package project 
import org.apache.spark.sql.SparkSession
import utils._
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.functions._
import org.apache.spark.{HashPartitioner, SparkConf}

object Main {

    val path_to_datasets = "/datasets/project/"
    // i want to combine all 2026 data, take sample from that 
    val path_2026 = path_to_datasets + "2026*"
    // then main dataset should be 2025/2026 players.csv + joins on the other data 
    val path_players_2026 = path_2026 + "/players.csv"

    def main(args: Array[String]): Unit = {
        val sparkConf = new SparkConf() 
         .setAppName("Dota Analysis Project")

        val spark = SparkSession.builder.config(sparkConf).getOrCreate()

        val sqlContext = spark.sqlContext 
        import sqlContext.implicits._

        if(args.length < 2){
        println("The first parameter should indicate the deployment mode (\"local\", \"remote\", or \"sharedRemote\")")
        println("The second parameter should indicate the job: "
            + "1 for AvgRating by Movie (join-and-agg), "
            + "2 for AvgRating by Movie (agg-and-join), "
            + "3 for AvgRating by Movie (agg-and-bjoin), "
            + "4 for AvgRating by Genre (join-and-agg), "
            + "5 for AvgRating by Genre (agg-join-agg)")
        return
        }

        val deploymentMode = args(0)
        Commons.initializeSparkContext(deploymentMode, spark.sparkContext)
        var writeMode = deploymentMode
        if(deploymentMode == "sharedRemote") {
            writeMode = "remote"
        }

        val job = args(1)

        val resolvedPath = Commons.getDatasetPath(deploymentMode, path_players_2026)

        println(s"Resolved path: $resolvedPath")

        val rddPlayers = spark.sparkContext.textFile(resolvedPath)

        val firstLine = rddPlayers.first()

        firstLine.split(",", -1).zipWithIndex.foreach {
            case (column, index) => println(s"$index: $column")
        }

        if(job=="1") {
            val count = rddPlayers.count()
            println(s"Total player records: $count")
        }
        else {
            println("Wrong job number")
        }
    }
}