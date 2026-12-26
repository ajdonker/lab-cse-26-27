package project 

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
)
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
)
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