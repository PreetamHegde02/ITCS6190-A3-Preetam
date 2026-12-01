# Assignment #3: Report

**Name:*Preetam Manjunath Hegde*
**Student ID:*801496859*
**Email:*phegde4@charlotte.edu*

---

## Seed and commands

Seed used for `datagen.py`:801496859

The commands you ran, in order:

```bash
python3 datagen.py 801496859

docker compose -f docker-compose.codespaces.yml up -d

docker cp main.py spark-master:/opt/spark/work-dir/

docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  /opt/spark/work-dir/main.py \
  /opt/spark/work-dir/shared/input \
  /opt/spark/work-dir/shared/output

docker compose -f docker-compose.codespaces.yml down
```
---

## Part 1: load and clean

How you implemented rule 1 (dropoff after pickup) and rule 2 (fare present and numeric):

1) I flagged a trip as bad if dropoff_ts <= pickup_ts, so equal times are also invalid.
2) I converted fare using try_cast(fare AS DOUBLE). Empty or non-numeric values become null, and I flagged those rows.

I counted both flags and kept only rows that passed both rules. I then added day and duration_min and saved the clean trips as Parquet.

Why `fare` is read as a string, and what would have happened with a `DOUBLE` column:

Reading fare as a string keeps the original text, so bad values can be seen and counted. With a DOUBLE column, the CSV reader would silently turn bad text into null. We could still count nulls, but could no longer see whether a value was empty, N/A, unknown or 12,40.


The five counts:

| rows_total | bad_time | bad_fare | removed | rows_kept |
| ---------- | -------- | -------- | ------- | --------- |
|  100000    |  1497    |  1478    |   2975  |  97025    |

Two or three bad rows, as they appear in `trips.csv`:

```
trip_id,driver_id,pickup_zone,dropoff_zone,pickup_ts,dropoff_ts,distance_km,fare,payment_type
T000042,D082,15,5,2026-09-01 19:39:49,2026-09-01 19:21:44,4.87,18.47,cash
T000127,D116,6,8,2026-09-01 17:59:56,2026-09-01 18:49:10,12.54,,card
T001143,D023,2,4,2026-09-01 09:54:29,2026-09-01 10:04:18,2.96,"12,40",card
```

---

## Part 2a: trips and revenue per zone per day

First ten rows, and one sentence on what they show:

```
day,zone_id,zone_name,trips,revenue
2026-09-01,1,Uptown Center,355,7077.71
2026-09-01,2,First Ward,222,4596.35
2026-09-01,3,Fourth Ward,213,3930.62
2026-09-01,4,South End,329,6813.97
2026-09-01,5,Dilworth,142,2721.48
2026-09-01,6,Plaza Midwood,152,2955.57
2026-09-01,7,NoDa,159,3073.32
2026-09-01,8,University City,196,3933.98
2026-09-01,9,Ballantyne,119,2503.42
2026-09-01,10,SouthPark,142,3182.68
```

## Part 2b: each driver's busiest day

First ten rows, and one sentence on what they show:

```
driver_id,day,trips
D001,2026-09-13,21
D002,2026-09-13,20
D003,2026-09-19,22
D004,2026-09-25,19
D005,2026-09-18,20
D006,2026-09-28,21
D007,2026-09-22,20
D008,2026-09-22,20
D009,2026-09-20,22
D010,2026-09-09,21
```

## Part 3: activity per borough (Spark SQL)

Your SQL query and its result:

```sql

```
WITH joined AS (
    SELECT borough, fare, distance_km
    FROM zones
    INNER JOIN trips
        ON zone_id = pickup_zone
)
SELECT
    borough,
    COUNT(*) AS trips,
    ROUND(SUM(fare), 2) AS revenue,
    ROUND(AVG(distance_km), 2) AS avg_distance_km
FROM joined
GROUP BY borough
ORDER BY revenue DESC
```
borough,trips,revenue,avg_distance_km
Central,39775,789523.04,5.38
South,16271,322105.61,5.36
North,14667,290890.48,5.37
East,13223,263267.38,5.41
West,13089,260926.55,5.41
```
Central led with 39775 trips (about 41% of clean trips) and the most revenue, while average distance was similar in all boroughs (5.36 to 5.41 km).
---

## The two plans

`explain()` output of part 2a (DataFrame API):

```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- Sort [day#25 ASC NULLS FIRST, zone_id#9 ASC NULLS FIRST], true, 0
   +- Exchange rangepartitioning(day#25 ASC NULLS FIRST, zone_id#9 ASC NULLS FIRST, 200), ENSURE_REQUIREMENTS, [plan_id=1485]
      +- HashAggregate(keys=[day#25, zone_id#9, zone_name#10], functions=[count(1), sum(fare#13)])
         +- Exchange hashpartitioning(day#25, zone_id#9, zone_name#10, 200), ENSURE_REQUIREMENTS, [plan_id=1482]
            +- HashAggregate(keys=[day#25, zone_id#9, zone_name#10], functions=[partial_count(1), partial_sum(fare#13)])
               +- Project [fare#13, day#25, zone_id#9, zone_name#10]
                  +- BroadcastHashJoin [pickup_zone#2], [zone_id#9], Inner, BuildRight, false, false
                     :- Project [pickup_zone#2, try_cast(fare#7 as double) AS fare#13, cast(pickup_ts#4 as date) AS day#25]
                     :  +- Filter (((((isnotnull(dropoff_ts#5) AND isnotnull(pickup_ts#4)) AND isnotnull(fare#7)) AND (dropoff_ts#5 > pickup_ts#4)) AND isnotnull(try_cast(fare#7 as double))) AND isnotnull(pickup_zone#2))
                     :     +- FileScan csv [pickup_zone#2,pickup_ts#4,dropoff_ts#5,fare#7] Batched: false, DataFilters: [isnotnull(dropoff_ts#5), isnotnull(pickup_ts#4), isnotnull(fare#7), (dropoff_ts#5 > pickup_ts#4)..., Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/claude/work/a3/run/shared/input/trips.csv], PartitionFilters: [], PushedFilters: [IsNotNull(dropoff_ts), IsNotNull(pickup_ts), IsNotNull(fare), IsNotNull(pickup_zone)], ReadSchema: struct<pickup_zone:int,pickup_ts:timestamp,dropoff_ts:timestamp,fare:string>
                     +- BroadcastExchange HashedRelationBroadcastMode(List(cast(input[0, int, false] as bigint)),false), [plan_id=1477]
                        +- Filter isnotnull(zone_id#9)
                           +- FileScan csv [zone_id#9,zone_name#10] Batched: false, DataFilters: [isnotnull(zone_id#9)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/claude/work/a3/run/shared/input/zones.csv], PartitionFilters: [], PushedFilters: [IsNotNull(zone_id)], ReadSchema: struct<zone_id:int,zone_name:string>
```

`explain()` output of part 3 (Spark SQL):

```
== Physical Plan ==
AdaptiveSparkPlan isFinalPlan=false
+- Sort [revenue#201 DESC NULLS LAST], true, 0
   +- Exchange rangepartitioning(revenue#201 DESC NULLS LAST, 200), ENSURE_REQUIREMENTS, [plan_id=1535]
      +- HashAggregate(keys=[borough#11], functions=[count(1), sum(fare#13), avg(distance_km#6)])
         +- Exchange hashpartitioning(borough#11, 200), ENSURE_REQUIREMENTS, [plan_id=1532]
            +- HashAggregate(keys=[borough#11], functions=[partial_count(1), partial_sum(fare#13), partial_avg(distance_km#6)])
               +- Project [borough#11, fare#13, distance_km#6]
                  +- BroadcastHashJoin [zone_id#9], [pickup_zone#2], Inner, BuildLeft, false, false
                     :- BroadcastExchange HashedRelationBroadcastMode(List(cast(input[0, int, false] as bigint)),false), [plan_id=1527]
                     :  +- Filter isnotnull(zone_id#9)
                     :     +- FileScan csv [zone_id#9,borough#11] Batched: false, DataFilters: [isnotnull(zone_id#9)], Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/claude/work/a3/run/shared/input/zones.csv], PartitionFilters: [], PushedFilters: [IsNotNull(zone_id)], ReadSchema: struct<zone_id:int,borough:string>
                     +- Project [pickup_zone#2, distance_km#6, try_cast(fare#7 as double) AS fare#13]
                        +- Filter (((((isnotnull(dropoff_ts#5) AND isnotnull(pickup_ts#4)) AND isnotnull(fare#7)) AND (dropoff_ts#5 > pickup_ts#4)) AND isnotnull(try_cast(fare#7 as double))) AND isnotnull(pickup_zone#2))
                           +- FileScan csv [pickup_zone#2,pickup_ts#4,dropoff_ts#5,distance_km#6,fare#7] Batched: false, DataFilters: [isnotnull(dropoff_ts#5), isnotnull(pickup_ts#4), isnotnull(fare#7), (dropoff_ts#5 > pickup_ts#4)..., Format: CSV, Location: InMemoryFileIndex(1 paths)[file:/home/claude/work/a3/run/shared/input/trips.csv], PartitionFilters: [], PushedFilters: [IsNotNull(dropoff_ts), IsNotNull(pickup_ts), IsNotNull(fare), IsNotNull(pickup_zone)], ReadSchema: struct<pickup_zone:int,pickup_ts:timestamp,dropoff_ts:timestamp,distance_km:double,fare:string>
```

Your comparison: where the file scans are, which operator is the join and of which kind,
where the exchanges are and why, and what the two plans have in common although they were
written in different languages.

1) Scans: Each plan has two FileScan csv steps at the bottom, for trips.csv and zones.csv. Spark reads only the columns it needs. The cleaning filters appear just above the trips scan.
2) Join: Both use an inner BroadcastHashJoin. The small zones table is broadcast, so the large trips table does not need to be shuffled for the join. It is on the right in part 2a (BuildRight) and on the left in part 3 (BuildLeft), following the order I wrote.
3) Exchanges: Both have three. BroadcastExchange sends zones to the executors. hashpartitioning brings rows with the same group together for the final totals: day and zone in 2a, borough in 3. rangepartitioning prepares the result for a full sort.
4) In common: Both follow the same flow: scan, filter, broadcast join, partial aggregation, shuffle, final aggregation and sort. The grouping, calculations and sort columns differ because the questions differ. DataFrame code and SQL both go through Spark's optimizer.


---

## At scale

With 200 million trips instead of 100,000: what would you keep as it is, and what would you
change first? One paragraph.

I would keep the schema, safe fare conversion, cleaning rules and Spark DataFrame/SQL operations. I would also keep broadcasting the zones table if it stays small. My first change would be to reuse the cleaned data: the program saves clean_trips, but later steps still use the plan that reads and cleans the original CSV. I would read the saved Parquet back and use it for parts 2 and 3, so Spark can scan only the needed columns without repeating the cleaning. The counts would still need to read the original data. After that, I would check the Spark UI for slow stages or uneven partitions, then adjust partitions and cluster resources. I would also remove coalesce(1) for large outputs if a single file is no longer required.

---

## Problems and fixes

What went wrong and how you fixed it, with the actual error messages. If nothing went wrong,
say so.

Nothing went wrong. Everything was perfect from the get go.
