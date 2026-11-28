from pyflink.table import EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import col, lit
from pyflink.table.window import Tumble, Session
import os
from pyflink.table import DataTypes


# ✅ 1. Set up Flink Table Environment
settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
t_env = TableEnvironment.create(environment_settings=settings)
t_env.get_config().set_local_timezone("America/New_York")
t_env.get_config().get_configuration().set_string("table.exec.source.idle-timeout", "10000")


# ✅ 2. Define GTFS-Realtime Source (Kafka)
t_env.execute_sql("""
        CREATE TABLE gtfs_realtime (
            id STRING,
            route_id STRING,
            stop_id STRING,
            trip_id STRING,
            latitude FLOAT,
            longitude FLOAT,
            speed FLOAT,
            `timestamp` BIGINT,
            ts AS TO_TIMESTAMP_LTZ(`timestamp` * 1000, 3),
            WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'raw.transit.vehicle_positions',
            'properties.bootstrap.servers' = 'PLAINTEXT://kafka:9092',
            'properties.group.id' = 'gtfs_consumer_group',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true',
            'format' = 'json',
            'scan.startup.mode' = 'earliest-offset'
        );
"""
)

# ✅ 3. Define static data source (csv)
t_env.execute_sql("""
    CREATE TABLE stop_times (
        trip_id STRING,
        stop_id STRING,
        stop_sequence STRING,
        arrival_time STRING,
        departure_time STRING
    ) PARTITIONED BY (stop_id)
    WITH (
        'connector' = 'filesystem',
        'path' = '/opt/flink/static-data/partitioned',
        'format' = 'parquet'
    )
""")


# ✅ 4. Create output sink

t_env.execute_sql("""
    CREATE TABLE sink_table (
        id STRING,
        stop_id STRING,
        num_msgs BIGINT,
        time_window TIMESTAMP(3)
    ) WITH (
        'connector' = 'print'
    )
""")

t_env.execute_sql("""
    CREATE TABLE schedule_adherence (
        trip_id STRING,
        route_id STRING,
        stop_id STRING,
        scheduled_time STRING,
        normalized_scheduled_time TIMESTAMP(3),
        actual_time TIMESTAMP(3),
        delay_seconds BIGINT
    ) WITH (
        'connector' = 'print'
    )
""")

# ✅ 5. Get table references
gtfs = t_env.from_path("gtfs_realtime")
stop_times = t_env.from_path("stop_times")


# ✅ 6. Calculate first arrivals
first_arrivals = gtfs \
    .filter(col('stop_id').is_not_null) \
    .window(Session.with_gap(lit(2).minutes).on(col('ts')).alias("w")) \
    .group_by(col('w'), col('trip_id'), col('route_id'), col('stop_id')) \
    .select(
        col('trip_id'),
        col('route_id'),
        col('stop_id'),
        col('ts').min.cast(DataTypes.TIMESTAMP_LTZ(3)).alias('arrival_time')
    )



t_env.create_temporary_view('first_arrivals', first_arrivals)

testsql =( """
SELECT 
        f.trip_id,
        f.route_id,
        f.stop_id,
        s.arrival_time AS scheduled_time,
        f.arrival_time AS actual_time,

        -- ✅ Convert `scheduled_time` into a valid timestamp (handling 24:XX:XX properly)
        TIMESTAMPADD(
            HOUR, 
            MOD(CAST(SUBSTR(s.arrival_time, 1, 2) AS INT), 24),  -- ✅ Normalize hours > 24 to 0-23
            CAST(
                CONCAT(
                    CAST(CAST(f.arrival_time AS DATE) AS STRING), ' ',  -- ✅ Use actual_time's date as the base
                    '00',
                    SUBSTR(s.arrival_time, 3)
                ) AS TIMESTAMP_LTZ(3)
            )
        ) AS base_scheduled_time

    FROM first_arrivals f
    JOIN stop_times s 
    ON f.trip_id = s.trip_id AND f.stop_id = s.stop_id
    ORDER BY actual_time desc
    limit 50
""")

#t_env.execute_sql(testsql).print()

#t_env.execute_sql("SELECT ts FROM gtfs_realtime ORDER BY ts DESC LIMIT 10").print()
# Join with scheduled times and calculate delay

query = ("""
WITH base_times AS (
    -- 🛠  Compute `base_scheduled_time` first (convert scheduled time correctly)
    SELECT 
        f.trip_id,
        f.route_id,
        f.stop_id,
        s.arrival_time AS scheduled_time,
        f.arrival_time AS actual_time,  -- Declare this is EST

        -- ✅ Convert `scheduled_time` into a valid timestamp (handling 24:XX:XX properly)
        TIMESTAMPADD(
            HOUR, 
            MOD(CAST(SUBSTR(s.arrival_time, 1, 2) AS INT), 24),  -- ✅ Normalize hours > 24 to 0-23
            CAST(
                CONCAT(
                    CAST(CAST(f.arrival_time AS DATE) AS STRING), ' ',  -- ✅ Use actual_time's date as the base
                    '00',
                    SUBSTR(s.arrival_time, 3)
                ) AS TIMESTAMP_LTZ(3)
            )
        ) AS base_scheduled_time

    FROM first_arrivals f
    JOIN stop_times s 
    ON f.trip_id = s.trip_id AND f.stop_id = s.stop_id
)
SELECT 
    t.trip_id,
    t.route_id,
    t.stop_id,
    t.scheduled_time,

    -- ✅ Apply the correct day adjustment based on the actual & scheduled time
    TIMESTAMPADD(
        DAY, 
        CASE 
            -- ✅ Case 1: Both scheduled and actual times are "after midnight" (use actual day)
            WHEN CAST(SUBSTR(t.scheduled_time, 1, 2) AS INT) >= 24  
                 AND EXTRACT(HOUR FROM t.actual_time) BETWEEN 0 AND 2  
            THEN 0  -- ✅ No shift needed

            -- ✅ Case 2: Scheduled before midnight, but actual time is early morning (bus is late, shift scheduled date -1)
            WHEN EXTRACT(HOUR FROM t.base_scheduled_time) < 24  
                 AND EXTRACT(HOUR FROM t.actual_time) BETWEEN 0 AND 2  
            THEN -1  

            -- ✅ Case 3: Scheduled after midnight, but actual time is before midnight (bus is early, shift scheduled date +1)
            WHEN 
                (-- Scheduled time is either:
                    CAST(SUBSTR(t.scheduled_time, 1, 2) AS INT) >= 24  -- After midnight in 24+ notation (like 25:00)
                    OR
                    CAST(SUBSTR(t.scheduled_time, 1, 2) AS INT) < 4    -- Early morning in regular notation (like 02:00)
                )
                AND 
                EXTRACT(HOUR FROM t.actual_time) >= 3  -- And the actual time is 3AM or later
            THEN 1  -- Then push scheduled time forward a day

            -- ✅ Default: No shift needed
            ELSE 0  
        END,
        t.base_scheduled_time
    ) AS normalized_scheduled_time,

    -- ✅ Keep `actual_time` unchanged
    t.actual_time,
                       
    -- ✅ Compute delay in seconds with correct date alignment
    TIMESTAMPDIFF(
        SECOND,
        TIMESTAMPADD(
            DAY, 
            CASE 
                WHEN CAST(SUBSTR(t.scheduled_time, 1, 2) AS INT) >= 24  
                     AND EXTRACT(HOUR FROM t.actual_time) BETWEEN 0 AND 2  
                THEN 0  -- ✅ No additional shift needed

                WHEN EXTRACT(HOUR FROM t.base_scheduled_time) < 24  
                     AND EXTRACT(HOUR FROM t.actual_time) BETWEEN 0 AND 2  
                THEN -1  
                WHEN 
                    (-- Scheduled time is either:
                        CAST(SUBSTR(t.scheduled_time, 1, 2) AS INT) >= 24  -- After midnight in 24+ notation (like 25:00)
                        OR
                        CAST(SUBSTR(t.scheduled_time, 1, 2) AS INT) < 4    -- Early morning in regular notation (like 02:00)
                    )
                    AND 
                    EXTRACT(HOUR FROM t.actual_time) >= 3  -- And the actual time is 3AM or later
                THEN 1  -- Then push scheduled time forward a day

                ELSE 0  
            END,
            t.base_scheduled_time
        ),
        t.actual_time
    ) AS delay_seconds  
FROM base_times t;
""")


t_env.execute_sql(query).print()


# ✅ 6. Execute Query (correct method)
#istatement_set = t_env.create_statement_set()
#statement_set.add_insert("schedule_adherence", result)

# ✅ 7. Print
#statement_set.execute().print()

