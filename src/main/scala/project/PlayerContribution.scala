package project 

import project.Mergeable

case class PlayerRecord (
    matchId: Long, 
    teamNumber: Int, 
    // these 2 will form the key-tuple to aggregate the first RDD 
    accountId: Option[Long],
    heroId: Int, 
    patch: Int, 
    laneRole: Option[Int],
    kills: Long, 
    deaths: Long, 
    assists: Long, 
    heroDamage: Long, 
    towerDamage: Long, 
    heroHealing: Long, 
    totalGold: Long, 
    totalXp: Long, 
    win: Int,
    observerWards: Option[Double] = None,
    sentryWards: Option[Double] = None,
    campsStacked: Option[Double] = None,
    stuns: Option[Double] = None
) // its values will be mapped into 
case class TeamTotals (
    playerCount: Long, // should always = 5
    kills: Long,
    deaths: Long,
    assists: Long,
    heroDamage: Long,
    towerDamage: Long,
    heroHealing: Long,
    totalGold: Long,
    totalXp: Long
)  extends Mergeable[TeamTotals] {

    override def merge(b: TeamTotals): TeamTotals =
        TeamTotals(
            playerCount + b.playerCount,
            kills + b.kills,
            deaths + b.deaths,
            assists + b.assists,
            heroDamage + b.heroDamage,
            towerDamage + b.towerDamage,
            heroHealing + b.heroHealing,
            totalGold + b.totalGold,
            totalXp + b.totalXp
        )
}


object TeamTotals {

    def fromPlayer(p: PlayerRecord): TeamTotals =
        TeamTotals(
            1L,
            p.kills,
            p.deaths,
            p.assists,
            p.heroDamage,
            p.towerDamage,
            p.heroHealing,
            p.totalGold,
            p.totalXp
        )
}

case class PlayerContribution( // player accountId's share of TeamTotals in a particular match 
    matchId: Long, 
    accountId: Option[Long],
    teamNumber: Int,
    heroId: Int,
    patch: Int,
    laneRole: Option[Int],
    killShare: Option[Double],
    deathShare: Option[Double],  // options to guard from = 0 and division with 0 
    assistShare: Option[Double],
    heroDamageShare: Option[Double],
    towerDamageShare: Option[Double],
    heroHealingShare: Option[Double],
    goldShare: Option[Double],
    xpShare: Option[Double],
    win: Int
)
case class MetricAggregate(
    sum: Double, 
    count: Long
) // map into sum / count you get average for each stat 
 extends Mergeable[MetricAggregate] {

    override def merge(b: MetricAggregate): MetricAggregate =
        MetricAggregate(
            sum + b.sum,
            count + b.count
        )

    def average: Option[Double] =
        if (count == 0) None
        else Some(sum / count)
}

object MetricAggregate {

    def fromOption(value: Option[Double]): MetricAggregate =
        value match {
            case Some(v) => MetricAggregate(v, 1L)
            case None    => MetricAggregate(0.0, 0L)
        }
}

case class ContributionAggregate(
    matchCount: Long,
    winCount: Long,
    kills: MetricAggregate,
    deaths: MetricAggregate,
    assists: MetricAggregate,
    heroDamage: MetricAggregate,
    towerDamage: MetricAggregate,
    heroHealing: MetricAggregate,
    gold: MetricAggregate,
    xp: MetricAggregate
) extends Mergeable[ContributionAggregate] {

    override def merge(b: ContributionAggregate)
        : ContributionAggregate = {

        ContributionAggregate(
            matchCount + b.matchCount,
            winCount + b.winCount,
            kills.merge(b.kills),
            deaths.merge(b.deaths),
            assists.merge(b.assists),
            heroDamage.merge(b.heroDamage),
            towerDamage.merge(b.towerDamage),
            heroHealing.merge(b.heroHealing),
            gold.merge(b.gold),
            xp.merge(b.xp)
        )
    }
}
object ContributionAggregate {

    def fromContribution(p: PlayerContribution)
        : ContributionAggregate = {

        ContributionAggregate(
            1L,
            p.win.toLong,
            MetricAggregate.fromOption(p.killShare),
            MetricAggregate.fromOption(p.deathShare),
            MetricAggregate.fromOption(p.assistShare),
            MetricAggregate.fromOption(p.heroDamageShare),
            MetricAggregate.fromOption(p.towerDamageShare),
            MetricAggregate.fromOption(p.heroHealingShare),
            MetricAggregate.fromOption(p.goldShare),
            MetricAggregate.fromOption(p.xpShare)
        )
    }
}
case class PlayerRanking(
    accountId: Long,
    patch: Int,
    laneRole: Int,
    matchCount: Long,
    winRate: Double,
    contributionScore: Double
)
// final aggregation of player contributions per accountId and patch sorted on their ContributionScore 
// heuristic metric based on ContributionAggregate values