package project 

import org.apache.spark.rdd.RDD

object PlayerContributionJob {
    def printResults(results: Array[((Int, Int), Vector[PlayerRanking])]): Unit = {

        results.sortBy(_._1).foreach(x => {

            val patch = x._1._1
            val role = x._1._2
            val rankings = x._2

            println(s"\nPatch: $patch, Lane role: $role")

            rankings.zipWithIndex.foreach {
                case (p, index) =>
                    println(
                        f"${index + 1}%d. " +
                        f"Player ${p.accountId}%d | " +
                        f"Matches: ${p.matchCount}%d | " +
                        f"Win rate: ${p.winRate * 100}%.2f%% | " +
                        f"PCS: ${p.contributionScore}%.4f"
                    )
            }
        })
    }
    def share(individual: Long, total: Long): Option[Double] = {
        if(total == 0) None 
        else Some(individual.toDouble / total)
    }
    val rankingOrder = Ordering.by[PlayerRanking, (Double, Long)](
        p => (-p.contributionScore, p.accountId)
    )

    def contributionScore(a: ContributionAggregate): Double = {

        val metrics = Seq(
            (a.kills.average,       0.15),
            (a.assists.average,     0.20),
            (a.heroDamage.average,  0.20),
            (a.towerDamage.average, 0.15),
            (a.heroHealing.average, 0.10),
            (a.gold.average,        0.10),
            (a.xp.average,          0.10)
        )

        val validMetrics = metrics.collect {
            case (Some(value), weight) => (value, weight)
        }

        val weightedSum =
            validMetrics.map(x => x._1 * x._2).sum

        val totalWeight =
            validMetrics.map(x => x._2).sum

        if (totalWeight == 0.0) Double.NaN
        else 5.0 * weightedSum / totalWeight
    }

   def run(players: RDD[PlayerRecord]): Array[((Int, Int), Vector[PlayerRanking])] = {

        // STEP 1: Key by team

        val keyedPlayers = players.map(p =>
            ((p.matchId, p.teamNumber), p)
        )

        // STEP 2: Aggregate team totals

        val teamTotals = keyedPlayers
            .mapValues(TeamTotals.fromPlayer)
            .reduceByKey((a, b) => a.merge(b))
            .filter(x => x._2.playerCount == 5)

        // STEP 3: Join

        val joinedPlayers = keyedPlayers.join(teamTotals)

        // STEP 4: Calculate individual contributions

        val playerContributions = joinedPlayers.map {

            case (_, (p, t)) =>

                PlayerContribution(
                    p.matchId,
                    p.accountId,
                    p.teamNumber,
                    p.heroId,
                    p.patch,
                    p.laneRole,
                    share(p.kills, t.kills),
                    share(p.deaths, t.deaths),
                    share(p.assists, t.assists),
                    share(p.heroDamage, t.heroDamage),
                    share(p.towerDamage, t.towerDamage),
                    share(p.heroHealing, t.heroHealing),
                    share(p.totalGold, t.totalGold),
                    share(p.totalXp, t.totalXp),
                    p.win
                )
        }

        // STEP 5: Aggregate contributions per player

        val aggregatedPlayers = playerContributions
            .filter(p =>
                p.accountId.exists(_ > 0) &&
                p.laneRole.exists(r => r >= 1 && r <= 4)
            )
            .map(p => (
                (p.accountId.get, p.patch, p.laneRole.get),
                ContributionAggregate.fromContribution(p)
            ))
            .reduceByKey((a, b) => a.merge(b))

        // STEP 6: Calculate rankings

        val playerRankings = aggregatedPlayers
            .filter(x => x._2.matchCount >= 5)
            .map {

                case ((accountId, patch, role), a) =>

                    PlayerRanking(
                        accountId,
                        patch,
                        role,
                        a.matchCount,
                        a.winCount.toDouble / a.matchCount,
                        contributionScore(a)
                    )
            }
            .filter(p => p.contributionScore.isFinite)

        // STEP 7: Top 10 per patch and role

        val topPlayers = playerRankings
            .map(p => ((p.patch, p.laneRole), p))
            .groupByKey()
            .mapValues(ps =>
                ps.toVector.sorted(rankingOrder).take(10)
            )

        topPlayers.collect()
    }
}