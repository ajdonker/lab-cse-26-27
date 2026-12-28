package project

import project.Mergeable

case class HeroTotals(
    appearances: Long,
    wins: Long,
    kills: Long,
    deaths: Long,
    assists: Long,
    heroDamage: Long,
    towerDamage: Long,
    totalGold: Long,
    totalXp: Long
) extends Mergeable[HeroTotals] {
    override def merge(b: HeroTotals): HeroTotals = 
        HeroTotals(
            appearances + b.appearances,
            wins + b.wins,
            kills + b.kills,
            deaths + b.deaths,
            assists + b.assists,
            heroDamage + b.heroDamage,
            towerDamage + b.towerDamage,
            totalGold + b.totalGold,
            totalXp + b.totalXp
        )
}
// first rdd will be (hero, patch) -> herototals

case class HeroPatchStats(
    appearances: Long,
    wins: Long,
    winRate: Double,
    avgKills: Double,
    avgDeaths: Double,
    avgAssists: Double,
    avgHeroDamage: Double,
    avgTowerDamage: Double,
    avgGold: Double,
    avgXp: Double
) 

// reduce per hero id 
// hero -> aggregate 
case class HeroAcrossPatchesAggregate(
    patchCount: Long,
    appearances: Long,
    wins: Long,
    winRateSum: Double,
    winRateSquaredSum: Double,
    minWinRate: Double,
    maxWinRate: Double
) extends Mergeable[HeroAcrossPatchesAggregate] {

    override def merge(b: HeroAcrossPatchesAggregate)
        : HeroAcrossPatchesAggregate = {

        HeroAcrossPatchesAggregate(
            patchCount + b.patchCount,
            appearances + b.appearances,
            wins + b.wins,
            winRateSum + b.winRateSum,
            winRateSquaredSum + b.winRateSquaredSum,
            math.min(minWinRate, b.minWinRate),
            math.max(maxWinRate, b.maxWinRate)
        )
    }
}
case class HeroPerformance(
    heroId: Int,
    patchCount: Long,
    appearances: Long,
    overallWinRate: Double,
    meanPatchWinRate: Double,
    minWinRate: Double,
    maxWinRate: Double,
    winRateRange: Double,
    winRateStdDev: Double
)
// rank performance, consistency 