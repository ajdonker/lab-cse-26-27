RDD - resilient distributed dataset, collection of elements partitioned across the nodes of the cluster that can be operated on in parallel. 

Users may also ask Spark to persist an RDD in memory, allowing it to be reused efficiently across parallel operations.

Finally, RDDs automatically recover from node failures.

In the PySpark shell, a special interpreter-aware SparkContext is already created for you, in the variable called sc.

While most Spark operations work on RDDs containing any type of objects, a few special operations are only available on RDDs of key-value pairs. The most common ones are distributed “shuffle” operations, such as grouping or aggregating the elements by a key.

Transformations 

groupByKey([numPartitions])   When called on a dataset of (K, V) pairs, returns a dataset of (K, Iterable<V>) pairs. 

reduceByKey(func, [numPartitions]) When called on a dataset of (K, V) pairs, returns a dataset of (K, V) pairs where the values for each key are aggregated using the given reduce function func, which must be of type (V,V) => V.

aggregateByKey(zeroValue)(seqOp, combOp, [numPartitions]) When called on a dataset of (K, V) pairs, returns a dataset of (K, U) pairs where the values for each key are aggregated using the given combine functions and a neutral "zero" value. 

join(otherDataset, [numPartitions]) When called on datasets of type (K, V) and (K, W), returns a dataset of (K, (V, W)) pairs with all pairs of elements for each key. 

coalesce(numPartitions)  Decrease the number of partitions in the RDD to numPartitions.

repartition(numPartitions)   Reshuffle the data in the RDD randomly to create either more or fewer partitions and balance it across them. This always shuffles all data over the network. 

Actions (terminal)

 collect() Return all the elements of the dataset as an array at the driver program. 

 reduce(func) Aggregate the elements of the dataset using a function func (which takes two arguments and returns one).


Certain operations within Spark trigger an event known as the shuffle. The shuffle is Spark’s mechanism for re-distributing data so that it’s grouped differently across partitions. This typically involves copying data across executors and machines, making the shuffle a complex and costly operation.

To understand what happens during the shuffle, we can consider the example of the reduceByKey operation. The reduceByKey operation generates a new RDD where all values for a single key are combined into a tuple - the key and the result of executing a reduce function against all values associated with that key. The challenge is that not all values for a single key necessarily reside on the same partition, or even the same machine, but they must be co-located to compute the result.

In Spark, data is generally not distributed across partitions to be in the necessary place for a specific operation. During computations, a single task will operate on a single partition - thus, to organize all the data for a single reduceByKey reduce task to execute, Spark needs to perform an all-to-all operation. It must read from all partitions to find all the values for all keys, and then bring together values across partitions to compute the final result for each key - this is called the shuffle.

Although the set of elements in each partition of newly shuffled data will be deterministic, and so is the ordering of partitions themselves, the ordering of these elements is not. If one desires predictably ordered data following shuffle then it’s possible to use:

mapPartitions to sort each partition using, for example, .sorted
repartitionAndSortWithinPartitions to efficiently sort partitions while simultaneously repartitioning
sortBy to make a globally ordered RDD

Operations which can cause a shuffle include repartition operations like repartition and coalesce, ‘ByKey operations (except for counting) like groupByKey and reduceByKey, and join operations like cogroup and join.

The Shuffle is an expensive operation since it involves disk I/O, data serialization, and network I/O. To organize data for the shuffle, Spark generates sets of tasks - map tasks to organize the data, and a set of reduce tasks to aggregate it. This nomenclature comes from MapReduce and does not directly relate to Spark’s map and reduce operations.

One of the most important capabilities in Spark is persisting (or caching) a dataset in memory across operations. When you persist an RDD, each node stores any partitions of it that it computes in memory and reuses them in other actions on that dataset (or datasets derived from it). This allows future actions to be much faster (often by more than 10x). Caching is a key tool for iterative algorithms and fast interactive use.



Project idea	Job pattern	Potential shuffles	Difficulty	Originality
Hero performance across patches	Join + double aggregation	2–4	Medium	Medium
Player contribution relative to teammates	Aggregation + self-join + aggregation	3–4	Medium	High
Vision control and winning	Aggregation + join + aggregation	2–4	Medium	High
Teamfight-to-objective conversion	Temporal join + double aggregation	3–5	High	Very high
Draft priority versus actual hero performance	Join + multiple aggregations	3–5	Medium–high	High
Gold and XP advantages as predictors of victory	Time-series transformation + aggregation	3–4	High	High
Professional team drafting strategies	Join + double aggregation	2–4	Medium	High
Comeback potential across teams and patches	Join + multiple aggregations	3–5	High	Very high
Player adaptability across patches	Double aggregation + self-join	3–4	Medium–high	Very high
Item purchase timing and effectiveness	Explode + join + aggregation	3–4	High	High

2. Detailed project ideas
Idea 1 — Measuring player contribution relative to teammates
Recommended main job
Research question: Which professional players contribute the most to their team's performance relative to their teammates, and how does this change depending on the hero, patch and match outcome?

The advantage of this approach is that absolute statistics can be misleading. A player dealing 30,000 damage in one match may have contributed less to their team than a player dealing 20,000 damage in another match.

Files: players.csv, optionally main_metadata.csv.

Relevant attributes:
- match_id, account_id, isRadiant, hero_id, patch, lane_role
- hero_damage, tower_damage, hero_healing, stuns
- kills, assists, deaths, total_gold, total_xp
- obs_placed, sen_placed, win

The shuffle counts are estimates of potential physical execution plans, not guarantees. Spark can eliminate or combine some exchanges, so you will need to verify the actual plans.
2. Detailed project ideas
Idea 1 — Measuring player contribution relative to teammates
Recommended main job
Research question: Which professional players contribute the most to their team's performance relative to their teammates, and how does this change depending on the hero, patch and match outcome?

The advantage of this approach is that absolute statistics can be misleading. A player dealing 30,000 damage in one match may have contributed less to their team than a player dealing 20,000 damage in another match.

Files: players.csv, optionally main_metadata.csv.

Relevant attributes:
- match_id, account_id, isRadiant, hero_id, patch, lane_role
- hero_damage, tower_damage, hero_healing, stuns
- kills, assists, deaths, total_gold, total_xp
- obs_placed, sen_placed, win
Step 1 — Calculate team-level statistics
Group by:
(match_id, isRadiant)


Calculate the total damage, gold, XP, kills, healing, stuns, wards placed and other relevant metrics for each team.

This requires the first shuffle.
Step 2 — Join with the original players dataset
Join on:
(match_id, isRadiant)


Calculate relative performance metrics for every player.

For example:
\[
\text{DamageContribution}_i =
\frac{\text{HeroDamage}_i}
{\sum_{j\in Team_i}\text{HeroDamage}_j}
\]

\[
\text{GoldShare}_i =
\frac{\text{TotalGold}_i}
{\sum_{j\in Team_i}\text{TotalGold}_j}
\]

You could also introduce a damage-to-resource efficiency metric:
\[
\text{DamageEfficiency}_i =
\frac{\text{DamageContribution}_i}
{\text{GoldShare}_i}
\]

A value above 1 indicates that the player contributes a greater proportion of their team's damage than the proportion of team gold they receive.

Similarly, kill participation can be calculated as:
\[
\text{KillParticipation}_i =
\frac{\text{Kills}_i+\text{Assists}_i}
{\text{TeamKills}_i}
\]

Step 3 — Aggregate the relative contributions
Group by:
(account_id, patch, lane_role, win)


Calculate average relative contributions, efficiency and number of matches.

Optimization opportunities
Non-optimized	Optimized
Separate team aggregation and self-join	Window functions partitioned by match and team
Repeated aggregations	Multiple metrics within one aggregation
Repeated reading of players	Reuse projected data
Default shuffle partitioning	Tuned partitioning and AQE

Replacing the self-join with window functions is a particularly interesting optimization because you change the execution strategy without changing the mathematical result.

You would still normally have two distinct shuffle requirements: partitioning by match/team and aggregating by player/patch/role/outcome.

This is probably the best balance between technical complexity, feasibility and optimization potential. Keep in mind that lane_role describes lane assignment and is not necessarily equivalent to a player's farm-priority position.


Idea 2 — Vision control and its relationship with winning
Research question: How does a team's vision investment and vision control relate to its probability of winning, and does this relationship change across patches and match stages?

Files: players.csv, main_metadata.csv, optionally radiant_gold_adv.

Relevant columns:
obs_placed
sen_placed
observer_kills
sentry_kills
purchase_ward_observer
purchase_ward_sentry
obs_log
sen_log
obs_left_log
sen_left_log
duration
patch
win


Step 1 — Aggregate vision statistics for each team
Group by (match_id, isRadiant) and calculate metrics including:
- Total observer and sentry wards placed.
- Total enemy wards destroyed.
- Wards placed per minute.
- Enemy wards destroyed per minute.
- Number of wards placed during early, middle and late game.
Step 2 — Join each team's statistics with its opponent
Instead of only looking at absolute vision statistics, calculate the difference between the two teams.
\[
\Delta V=V_{\text{team}}-V_{\text{opponent}}
\]

For example, you could define:
\[
\Delta O=Observers_{\text{team}}-Observers_{\text{opponent}}
\]

\[
\Delta D=Dewards_{\text{team}}-Dewards_{\text{opponent}}
\]

Step 3 — Classify teams according to their vision advantage
Group the observations into intervals.

Step 4 — Final aggregation
Group by:
(patch, vision_advantage_category, game_stage)

Team aggregation
    → Opponent self-join
    → Metadata / gold advantage join
    → Final aggregation

hat would make this project considerably more interesting is using the actual obs_log and sen_log columns to investigate when vision matters most.

For example, does the team that establishes better vision during the first 15 minutes win more frequently? Using a fixed early-game window also reduces the confounding effect of match duration.

Wards placed are a proxy for vision investment, not an exact measure of map coverage. This project would establish associations rather than prove that additional wards cause victories.

Idea 3 — Hero performance and adaptability across patches
Research question: Which heroes remain consistently effective across patches, and which heroes are highly dependent on the current game balance?

Files: players.csv, picks_bans.csv, optionally main_metadata.csv.
Step 1 — Hero performance per patch
Group by:
(hero_id, patch, lane_role)


Calculate:
Metric	Calculation
Win rate	Wins / picks
Average KDA	Mean individual KDA
Average GPM	Average gold per minute
Average XPM	Average XP per minute
Damage efficiency	Damage relative to gold
Pick frequency	Picks / eligible matches
Ban frequency	Bans / eligible matches

Step 2 — Aggregate draft statistics
From picks_bans.csv, calculate the number of picks and bans for each (hero_id, patch), obtaining patch information from metadata if needed.

Join the results with the hero performance dataset.
Step 3 — Classify hero performance
For example:
Category	Definition
Dominant	Win rate above 55%
Balanced	Win rate between 45% and 55%, inclusive
Underperforming	Win rate below 45%
Insufficient data	Fewer than a specified number of matches

These thresholds are proposed analytical choices rather than official Dota 2 classifications.
Step 4 — Aggregate across patches
Group by (hero_id, lane_role) and calculate:
- Mean win rate across patches.
- Standard deviation of patch win rates.
- Number of dominant patches.
- Number of underperforming patches.
- Difference between maximum and minimum win rate.

A possible originality improvement would be defining a Hero Stability Index:
\[
HSI_h=1-\sigma(WR_{h,p})
\]

where the win rate is expressed between 0 and 1 and the standard deviation is calculated across eligible patches.

Report the mean win rate alongside this index, because a consistently weak hero can also be stable.

You should additionally distinguish between the overall win rate weighted by the number of matches and the unweighted average of patch win rates. They represent different quantities.

Idea 4 — Teamfight-to-objective conversion efficiency
Most original idea
Research question: Which professional teams are most effective at converting successful teamfights into meaningful objectives and ultimately winning the game?

Winning teamfights is important, but what teams do immediately afterward may be equally important.

Files: teamfights.csv, objectives.csv, main_metadata.csv, players.csv.
Step 1 — Determine teamfight winners
Using the available teamfight statistics, calculate for each side:
- Net gold change.
- Net XP change.
- Number of deaths.
- Damage dealt.
Define a consistent rule for determining which team won a teamfight, such as the relative net gold change.
Step 2 — Join teamfights with objectives
Join on match_id, the team credited with the objective and the temporal condition:
\[
0<t_{\text{objective}}-t_{\text{fight end}}\leq T
\]

For example, set \(T=120\) seconds.When multiple teamfight windows overlap, assign an objective to the most recent eligible teamfight to avoid double counting.
Step 3 — Calculate teamfight conversion metrics
\[
CR=
\frac{\text{Won fights followed by an objective}}
{\text{Total won fights}}
\]

\[
\overline{T}_{conversion}
=\frac{1}{N}\sum_{i=1}^{N}
(t_{objective,i}-t_{fight,i})
\]

You can also define a weighted objective value:
Objective	Proposed weight
Tower	1
Roshan	3
Barracks	3
Ancient	5

These are illustrative strategic weights, not actual in-game gold or XP rewards. You could instead use observed subsequent gold and XP changes from your advantage files.
Step 4 — Aggregate by professional team
Group by:
(team_id, patch, leagueid)


Calculate conversion rate, average conversion time, average objective value and match win rate.

Optimization potential: temporal bucketing to reduce join candidates, broadcasting genuinely small tables, filtering irrelevant objectives before joining and pre-aggregating fight statistics.

This idea is especially attractive because it involves a temporal join rather than just conventional equality joins. However, I would first inspect the structure of teamfights.csv, because you haven't provided its columns yet.

Idea 5 — Draft priority versus actual hero effectiveness
Research question: Are the most contested heroes actually the most effective heroes in professional Dota 2?

Files: picks_bans.csv, players.csv, main_metadata.csv.

Define three metrics:
\[
PickRate_h=\frac{Picks_h}{Matches}
\]

\[
BanRate_h=\frac{Bans_h}{Matches}
\]

\[
DraftPriority_h=\frac{Picks_h+Bans_h}{Matches}
\]

Then join these statistics with observed hero performance.

Potential investigations include whether teams overvalue certain heroes, whether frequently banned heroes maintain their performance across patches, and which professional teams are most successful when playing highly contested heroes.

Execution plan:
Picks and bans + Metadata
    → Aggregate draft priorities by hero and patch
    → Join with player performance
    → Classify heroes
    → Aggregate by team, patch and hero class


An additional extension is estimating the observed expected win rate when picking a hero from the ten most banned heroes in a given patch.

For a genuinely predictive interpretation, determine the top ten using earlier matches and evaluate them on later matches, rather than using the same games for both.

Idea 6 — Comeback potential of professional teams
Research question: Which teams have the greatest ability to recover from significant gold and experience disadvantages?

Files: radiant_gold_adv, radiant_exp_adv, main_metadata.csv, optionally players.csv.

Transform the time-series data into a match-level dataset containing the largest deficit faced by each team, time of largest deficit, time spent behind, lead changes and match outcome.


How to demonstrate meaningful Spark optimizations
This is arguably the most important part of the project from the course's perspective.
Optimization	Expected benefit
Window functions replacing self-joins	Reduced join and shuffle overhead
Broadcast hash joins	Avoid repartitioning large datasets for eligible small-table joins
Early projection	Reduce the amount of data processed downstream
Early filtering	Reduce intermediate dataset size
Pre-aggregation	Reduce join input cardinality
Built-in Spark functions instead of UDFs	Better opportunities for query optimization
Parquet instead of CSV	Improved storage and column-pruning efficiency
Caching reused datasets	Avoid repeated computations
Adaptive Query Execution	Runtime optimization of joins and shuffle partitions
Partition tuning	Reduce task overhead and excessively large partitions

Non-optimized
Read players

Group by team

Shuffle


Self-join

Potential shuffles


Calculate metrics

Final aggregation

Shuffle



Optimized
Read required columns

Window functions

Shuffle


 Self-join eliminated
Equivalent team totals

Calculate metrics

Final aggregation

Shuffle


Performance evaluation
You should collect substantially more than just the execution time.
Metric	Non-optimized	Optimized
Execution time	—	—
Number of shuffle exchanges	—	—
Shuffle read size	—	—
Shuffle write size	—	—
Number of stages	—	—
Number of tasks	—	—
Peak execution memory	—	—
Disk spill	—	—
Memory spill	—	—
Executor CPU time	—	—
Garbage collection time	—	—