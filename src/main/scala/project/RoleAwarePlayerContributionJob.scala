package project

import org.apache.spark.broadcast.Broadcast
import org.apache.spark.storage.StorageLevel
import org.apache.spark.HashPartitioner
import org.apache.spark.rdd.RDD
import project.Mergeable
import RoleAwarePlayerContribution._

object RoleAwarePlayerContributionJob {

    val roleWeights = Map(
        1 -> Vector(0.25, 0.10, 0.30, 0.25, 0.00, 0.05, 0.05, 0.00),
        2 -> Vector(0.25, 0.20, 0.30, 0.15, 0.00, 0.05, 0.05, 0.00),
        3 -> Vector(0.10, 0.20, 0.20, 0.15, 0.05, 0.05, 0.20, 0.05),
        4 -> Vector(0.05, 0.25, 0.10, 0.05, 0.10, 0.20, 0.20, 0.05),
        5 -> Vector(0.05, 0.20, 0.05, 0.05, 0.10, 0.30, 0.15, 0.10)
    )

    val roleNames = Map(
        1 -> "Carry",
        2 -> "Midlaner",
        3 -> "Offlaner",
        4 -> "Soft support",
        5 -> "Hard support"
    )

    val rankingOrder =
        Ordering.by[RoleRanking, (Double, Long)](
            p => (-p.contributionScore, p.accountId)
        )

    def contributionShares(p: PlayerRecord,totals: RoleTeamTotals): Vector[Option[Double]] = {

        playerMetrics(p).zip(totals.metrics).map {

            case (Some(individual), Some(total))
                if total > 0.0 =>

                Some(individual / total)

            case _ => None
        }
    }

    def farmPriority(p: PlayerRecord, totals: RoleTeamTotals): Double = {

        val goldShare =
            p.totalGold.toDouble / totals.gold

        val xpShare =
            p.totalXp.toDouble / totals.xp

        0.7 * goldShare + 0.3 * xpShare
    }
    def classifyTeam(players: Iterable[PlayerRecord]): Vector[PositionedPlayer] = {

        val team = players.toVector

        if (team.size != 5) {
            return Vector.empty
        }

        val totals = team
            .map(RoleTeamTotals.fromPlayer)
            .reduce((a, b) => a.merge(b))

        estimatePositions(team.map(p => (p, totals)))
    }

    def estimatePositions(rows: Vector[(PlayerRecord, RoleTeamTotals)]): Vector[PositionedPlayer] = {

        if (rows.size != 5) {
            return Vector.empty
        }

        val team = rows.map(x => x._1)
        val totals = rows.head._2

        if (totals.gold <= 0 || totals.xp <= 0) {
            return Vector.empty
        }

        val safeLane = team
            .filter(p => p.laneRole.contains(1))
            .sortBy(p => (-farmPriority(p, totals), p.heroId))

        val midLane = team
            .filter(p => p.laneRole.contains(2))

        val offLane = team
            .filter(p => p.laneRole.contains(3))
            .sortBy(p => (-farmPriority(p, totals), p.heroId))

        if (
            safeLane.size != 2 ||
            midLane.size != 1 ||
            offLane.size != 2
        ) {
            return Vector.empty
        }

        val assignments = Vector(
            (1, safeLane(0)),
            (2, midLane(0)),
            (3, offLane(0)),
            (4, offLane(1)),
            (5, safeLane(1))
        )

        assignments.map {
            case (position, player) =>

                PositionedPlayer(
                    player,
                    position,
                    contributionShares(player, totals)
                )
        }
    }

    def calculatePCS(aggregate: RoleAggregate,position: Int): Double = {

        val validMetrics = aggregate.metrics
            .map(_.average)
            .zip(roleWeights(position))
            .collect {
                case (Some(value), weight) if weight > 0.0 =>
                    (value, weight)
            }

        val weightedSum =
            validMetrics.map(x => x._1 * x._2).sum

        val totalWeight =
            validMetrics.map(_._2).sum

        if (totalWeight == 0.0) Double.NaN
        else 5.0 * weightedSum / totalWeight
    }

    def run(
        players: RDD[PlayerRecord],
        validate: Boolean = false,
        variant: String = "baseline"
    ): Array[((Int, Int), Vector[RoleRanking])] = {
        require(
            Set(
            "baseline", "persistence", "partitioned", "broadcast", "no_self_join",
            "topk", "combined").contains(variant),s"Unknown optimization variant: $variant")
            
        // STEP 1: Key players by team

        
        val rawKeyedPlayers = players.map(p =>
            ((p.matchId, p.teamNumber), p)
        )
        // OPT 2: reuse partitioner
        
        val partitioner = new HashPartitioner(
            players.getNumPartitions
        )

        val keyedPlayers =
            if (variant == "partitioned")
                rawKeyedPlayers.partitionBy(partitioner)
            else
                rawKeyedPlayers

        // OPT 1: PERSIST keyed players rdd 
        if (variant == "persistence") {
            keyedPlayers.persist(StorageLevel.MEMORY_AND_DISK)
        }

        // OPT 3: broadcast small rdd 
        var broadcastHandle:
            Option[Broadcast[
                scala.collection.Map[(Long, Int), RoleTeamTotals]
            ]] = None
        try {
            // STEP 2: Calculate team totals
        val classifiedTeams = 
            if (variant == "no_self_join" || variant == "combined") {

                keyedPlayers
                    .groupByKey()
                    .filter(x => x._2.size == 5)
                    .mapValues(ps => classifyTeam(ps))

            } else {

                val partialTotals = keyedPlayers.mapValues(RoleTeamTotals.fromPlayer)

                val teamTotals = (
                    if (variant == "partitioned") {

                        partialTotals.reduceByKey(
                            partitioner,
                            (a, b) => a.merge(b)
                        )

                    } else {

                        partialTotals.reduceByKey(
                            (a, b) => a.merge(b)
                        )
                    }
                ).filter(x => x._2.playerCount == 5)

                val joinedPlayers =

                    if (variant == "partitioned") {

                        keyedPlayers.join(teamTotals, partitioner)

                    } else if (variant == "broadcast") {

                        val totalsMap = teamTotals.collectAsMap()

                        val broadcastTotals =
                            players.sparkContext.broadcast(totalsMap)

                        broadcastHandle = Some(broadcastTotals)

                        keyedPlayers.flatMap(x =>
                            broadcastTotals.value.get(x._1).map(t =>
                                (x._1, (x._2, t))
                            )
                        )

                    } else {

                        keyedPlayers.join(teamTotals)

                    }

                val groupedTeams =
                    if (variant == "partitioned")
                        joinedPlayers.groupByKey(partitioner)
                    else
                        joinedPlayers.groupByKey()

                groupedTeams.mapValues(rows =>
                    estimatePositions(rows.toVector)
                )
            }

        if (validate) {
            println(s"Players: ${keyedPlayers.partitioner}")
            println(s"Classified teams: ${classifiedTeams.partitioner}")
        }

        // Optional validation

        if (validate) {

            val classificationCounts = classifiedTeams
                .map(x => x._2.nonEmpty)
                .countByValue()

            val accepted =
                classificationCounts.getOrElse(true, 0L)

            val rejected =
                classificationCounts.getOrElse(false, 0L)

            val total = accepted + rejected

            println(s"Complete teams: $total")
            println(s"Classified teams: $accepted")
            println(s"Rejected teams: $rejected")

            if (total > 0) {
                println(
                    s"Classification coverage: ${
                        100.0 * accepted / total
                    }%"
                )
            }
        }


        val positionedPlayers = classifiedTeams
            .flatMap(x => x._2)


        // STEP 5: Aggregate by account, patch and position

        val aggregatedPlayers = positionedPlayers
            .filter(p => p.player.accountId.exists(_ > 0))
            .map(p => (
                (
                    p.player.accountId.get,
                    p.player.patch,
                    p.position
                ),
                RoleAggregate.fromPositionedPlayer(p)
            ))
            .reduceByKey((a, b) => a.merge(b))


        // STEP 6: Require at least minMatches classified matches

        val minMatches = 20 
        val eligiblePlayers = aggregatedPlayers
            .filter(x => x._2.matchCount >= minMatches)


        // STEP 7: Calculate role-specific rankings

        val playerRankings = eligiblePlayers.map {

            case ((accountId, patch, position), aggregate) =>

                RoleRanking(
                    accountId,
                    patch,
                    position,
                    aggregate.matchCount,
                    aggregate.winCount.toDouble /
                        aggregate.matchCount,
                    calculatePCS(aggregate, position)
                )
        }
        .filter(p => p.contributionScore.isFinite)


        // STEP 8: Top 10 players per patch and position

        val keyedRankings = playerRankings.map(p =>
            ((p.patch, p.position), p)
        )
        // retain 10 best locally instead of sorting total collection - only top k relevant
        val topPlayers =
            if (variant == "topk" || variant == "combined") {

                keyedRankings
                    .mapValues(p => Vector(p))
                    .reduceByKey((a, b) =>
                        (a ++ b)
                            .sorted(rankingOrder)
                            .take(10)
                    )

            } else {

                keyedRankings
                    .groupByKey()
                    .mapValues(ps =>
                        ps.toVector
                            .sorted(rankingOrder)
                            .take(10)
                    )
            }


        // Uncomment when inspecting the execution plan
        if (validate) {
            println(topPlayers.toDebugString)
        }
        topPlayers.collect()
        }
        finally {
            if(variant == "persistence") {
                keyedPlayers.unpersist()
            }
            broadcastHandle.foreach(b => b.destroy())
        }
    }
    def printResults(results: Array[((Int, Int), Vector[RoleRanking])]): Unit = {

        results.sortBy(x => x._1).foreach {

            case ((patch, position), rankings) =>

                println(
                    s"\nPatch: $patch | " +
                    s"Position $position: ${roleNames(position)}"
                )

                rankings.zipWithIndex.foreach {

                    case (p, index) =>

                        println(
                            f"${index + 1}%d. " +
                            f"Player ${p.accountId}%d | " +
                            f"Matches: ${p.matchCount}%d | " +
                            f"Win rate: ${p.winrate * 100}%.2f%% | " +
                            f"PCS: ${p.contributionScore}%.4f"
                        )
                }
        }
    }
}