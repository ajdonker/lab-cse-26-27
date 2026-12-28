package project
import project.Mergeable

object RoleAwarePlayerContribution {
    case class RoleTeamTotals (
        playerCount: Long, 
        gold: Long, 
        xp: Long, 
        metrics: Vector[Option[Double]]
    ) extends Mergeable[RoleTeamTotals] {
        override def merge(b: RoleTeamTotals): RoleTeamTotals = {

            val mergedMetrics = metrics.zip(b.metrics).map {
                case (Some(x), Some(y)) => Some(x + y)
                case _ => None
            }

            RoleTeamTotals(
                playerCount + b.playerCount,
                gold + b.gold,
                xp + b.xp,
                mergedMetrics
            )
        }
    }
    object RoleTeamTotals {

        def fromPlayer(p: PlayerRecord): RoleTeamTotals =
            RoleTeamTotals(
                1L,
                p.totalGold,
                p.totalXp,
                playerMetrics(p)
            )
    }

    case class PositionedPlayer (
        player: PlayerRecord, 
        position: Int, 
        shares: Vector[Option[Double]]
    )

    case class RoleAggregate (
        matchCount: Long, 
        winCount: Long, 
        metrics: Vector[MetricAggregate]
    ) extends Mergeable[RoleAggregate] {

    override def merge(b: RoleAggregate): RoleAggregate =
        RoleAggregate(
            matchCount + b.matchCount,
            winCount + b.winCount,
            metrics.zip(b.metrics).map {
                case (x, y) => x.merge(y)
            }
        )
    }
    object RoleAggregate {

    def fromPositionedPlayer(p: PositionedPlayer): RoleAggregate =
        RoleAggregate(
            1L,
            p.player.win.toLong,
            p.shares.map(MetricAggregate.fromOption)
        )
    }

    case class RoleRanking (
        accountId: Long, 
        patch: Int, 
        position: Int, 
        matchCount: Long, 
        winrate: Double, 
        contributionScore: Double
    )
    def validMetric(value: Option[Double]): Option[Double] = 
        value.filter(v => v.isFinite && v >= 0.0)
        
    def playerMetrics(p: PlayerRecord): Vector[Option[Double]] = {

        val vision = for {
            observers <- validMetric(p.observerWards)
            sentries <- validMetric(p.sentryWards)
        } yield observers + sentries

        Vector(
            Some(p.kills.toDouble),
            Some(p.assists.toDouble),
            Some(p.heroDamage.toDouble),
            Some(p.towerDamage.toDouble),
            Some(p.heroHealing.toDouble),
            vision,
            validMetric(p.stuns),
            validMetric(p.campsStacked)
        )
    }
}
 