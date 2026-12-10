package project 

import org.apache.spark.rdd.RDD

object PlayerContributionJob {
    def share(individual: Long, total: Long): Option[Double] = {
        if(total == 0) None 
        else Some(individual.toDouble / total)
    }
    def average(m: MetricAggregate): Option[Double] = {
        if (m.count == 0)
            None
        else
            Some(m.sum / m.count)
    }
    def toMetric(value: Option[Double]): MetricAggregate = {
        value match {
            case Some(v) => MetricAggregate(v, 1L)
            case None    => MetricAggregate(0.0, 0L)
        }
    }

    def mergeMetrics(a: MetricAggregate, b: MetricAggregate): MetricAggregate = {
        MetricAggregate(
            a.sum + b.sum,
            a.count + b.count
        )
    }
    val rankingOrder = Ordering.by[PlayerRanking, (Double, Long)](
        p => (-p.contributionScore, p.accountId)
    )

    def contributionScore(a: ContributionAggregate): Double = {

        val metrics = Seq(
            (average(a.kills),       0.15),
            (average(a.assists),     0.20),
            (average(a.heroDamage),  0.20),
            (average(a.towerDamage), 0.15),
            (average(a.heroHealing), 0.10),
            (average(a.gold),        0.10),
            (average(a.xp),          0.10)
        )

        val validMetrics = metrics.collect {
            case (Some(value), weight) => (value, weight)
        }

        val weightedSum = validMetrics
            .map(x => x._1 * x._2)
            .sum

        val totalWeight = validMetrics
            .map(x => x._2)
            .sum

        5.0 * weightedSum / totalWeight
    }

    def run(players: RDD[PlayerRecord]): Unit = {
        val startTime = System.nanoTime()

        val keyedPlayers = players.map { p => 
            ((p.matchId,p.teamNumber),p)    
        }
        // type is RDD[((Long, Int), PlayerRecord)]

        val teamTotals = keyedPlayers.mapValues(p =>
            TeamTotals(
                1,
                p.kills,
                p.deaths,
                p.assists,
                p.heroDamage,
                p.towerDamage,
                p.heroHealing,
                p.totalGold,
                p.totalXp
            )).reduceByKey((a,b) => //combine the 5 totals per matchId and team into total stats
                TeamTotals(
                a.playerCount + b.playerCount,
                a.kills + b.kills,
                a.deaths + b.deaths,
                a.assists + b.assists,
                a.heroDamage + b.heroDamage,
                a.towerDamage + b.towerDamage,
                a.heroHealing + b.heroHealing,
                a.totalGold + b.totalGold,
                a.totalXp + b.totalXp
            ))
            
        val joinedPlayers = keyedPlayers.join(teamTotals.filter(
            (x => x._2.playerCount == 5)
        ))

        // players A,B,C,D,E stats -> teamTotals 

        val playerContributions = joinedPlayers.map(x => {
            val p = x._2._1
            val t = x._2._2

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
        })
        val keyedContributions = playerContributions
        .filter(p =>
            p.accountId.exists(_ > 0) &&
            p.laneRole.exists(r => r >= 1 && r <= 4)
        )
        .map(p => (
            (p.accountId.get, p.patch, p.laneRole.get),
            ContributionAggregate(
                1L,
                p.win.toLong,
                toMetric(p.killShare),
                toMetric(p.deathShare),
                toMetric(p.assistShare),
                toMetric(p.heroDamageShare),
                toMetric(p.towerDamageShare),
                toMetric(p.heroHealingShare),
                toMetric(p.goldShare),
                toMetric(p.xpShare)
            )
        ))
        // aggregates per accountId, patch and role merged metrics 
        val aggregatedPlayers = keyedContributions.reduceByKey((a, b) =>
            ContributionAggregate(
                a.matchCount + b.matchCount,
                a.winCount + b.winCount,
                mergeMetrics(a.kills, b.kills),
                mergeMetrics(a.deaths, b.deaths),
                mergeMetrics(a.assists, b.assists),
                mergeMetrics(a.heroDamage, b.heroDamage),
                mergeMetrics(a.towerDamage, b.towerDamage),
                mergeMetrics(a.heroHealing, b.heroHealing),
                mergeMetrics(a.gold, b.gold),
                mergeMetrics(a.xp, b.xp)
            )
        )
        val eligiblePlayers = aggregatedPlayers.filter(x =>
            x._2.matchCount >= 5
        )

        val playerRankings = eligiblePlayers.map(x => {
            val key = x._1
            val v = x._2 

            PlayerRanking(
                key._1, 
                key._2, 
                key._3, 
                v.matchCount,
                v.winCount.toDouble / v.matchCount,
                contributionScore(v)
            )
        }).filter(p => 
            java.lang.Double.isFinite(p.contributionScore))

        val topPlayers = playerRankings
            .map(p => ((p.patch, p.laneRole), p))
            .groupByKey()
            .mapValues(ps =>
                ps.toVector.sorted(rankingOrder).take(10)
        )

            val results = topPlayers.collect()

            println(topPlayers.toDebugString)
            
            val endTime = System.nanoTime()

            println(s"Execution time: ${(endTime - startTime) / 1e9} seconds")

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
}