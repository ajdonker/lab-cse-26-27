package project

import org.apache.spark.rdd.RDD

object HeroPerformanceJob {
    def printResults(results: Array[HeroPerformance]): Unit = {

        val bestPerforming = results
            .sortBy(p => (-p.overallWinRate, p.heroId))
            .take(10)

        val mostConsistent = results
            .sortBy(p => (p.winRateStdDev, p.heroId))
            .take(10)

        val mostVolatile = results
            .sortBy(p => (-p.winRateStdDev, p.heroId))
            .take(10)

        printRanking("Best performing heroes", bestPerforming)
        printRanking("Most consistent heroes", mostConsistent)
        printRanking("Most volatile heroes", mostVolatile)
    }

    def printRanking(
        title: String,
        rankings: Array[HeroPerformance]
    ): Unit = {

        println(s"\n$title")

        rankings.zipWithIndex.foreach {
            case (p, i) =>

                println(
                    f"${i + 1}%d. Hero ${p.heroId}%d | " +
                    f"Patches: ${p.patchCount}%d | " +
                    f"Appearances: ${p.appearances}%d | " +
                    f"Overall WR: ${p.overallWinRate * 100}%.2f%% | " +
                    f"Mean patch WR: ${p.meanPatchWinRate * 100}%.2f%% | " +
                    f"Range: ${p.winRateRange * 100}%.2f pp | " +
                    f"StdDev: ${p.winRateStdDev * 100}%.2f pp"
                )
        }
    }
    def run(players: RDD[PlayerRecord]): Array[HeroPerformance] = {

        // STEP 1: Key by hero and patch

        val keyedHeroes = players.map(p => (
            (p.heroId, p.patch),
            HeroTotals(
                1L,
                p.win.toLong,
                p.kills,
                p.deaths,
                p.assists,
                p.heroDamage,
                p.towerDamage,
                p.totalGold,
                p.totalXp
            )
        ))

        // STEP 2: Aggregate per hero and patch
        // SHUFFLE 1

        val heroTotals = keyedHeroes
            .reduceByKey((a, b) => a.merge(b))

        // STEP 3: Calculate per-patch statistics

        val heroPatchStats = heroTotals
            .filter(x => x._2.appearances >= 20)
            .mapValues(t =>
                HeroPatchStats(
                    t.appearances,
                    t.wins,
                    t.wins.toDouble / t.appearances,
                    t.kills.toDouble / t.appearances,
                    t.deaths.toDouble / t.appearances,
                    t.assists.toDouble / t.appearances,
                    t.heroDamage.toDouble / t.appearances,
                    t.towerDamage.toDouble / t.appearances,
                    t.totalGold.toDouble / t.appearances,
                    t.totalXp.toDouble / t.appearances
                )
            )

        // STEP 4: Change key from (heroId, patch) to heroId

        val keyedPatchStats = heroPatchStats.map {

            case ((heroId, patch), s) =>

                (
                    heroId,
                    HeroAcrossPatchesAggregate(
                        1L,
                        s.appearances,
                        s.wins,
                        s.winRate,
                        s.winRate * s.winRate,
                        s.winRate,
                        s.winRate
                    )
                )
        }

        // STEP 5: Aggregate across patches
        // SHUFFLE 2

        val acrossPatches = keyedPatchStats
            .reduceByKey((a, b) => a.merge(b))

        // STEP 6: Calculate final performance statistics

        val heroPerformance = acrossPatches
            .filter(x => x._2.patchCount >= 3)
            .map {

                case (heroId, a) =>

                    val mean = a.winRateSum / a.patchCount

                    val variance = math.max(
                        0.0,
                        a.winRateSquaredSum / a.patchCount -
                            mean * mean
                    )

                    HeroPerformance(
                        heroId,
                        a.patchCount,
                        a.appearances,
                        a.wins.toDouble / a.appearances,
                        mean,
                        a.minWinRate,
                        a.maxWinRate,
                        a.maxWinRate - a.minWinRate,
                        math.sqrt(variance)
                    )
            }

        heroPerformance.collect()
    }
}