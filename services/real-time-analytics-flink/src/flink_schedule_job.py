from pyflink.table import EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import col, lit
from pyflink.table.window import Tumble, Session
from pyflink.table import DataTypes

# ✅ 1. Set up Flink Table Environment
settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
t_env = TableEnvironment.create(environment_settings=settings)
t_env.get_config().set_local_timezone("America/New_York")
t_env.get_config().get_configuration().set_string("table.exec.source.idle-timeout", "60000")
t_env.get_config().get_configuration().set_string("kafka.request.timeout.ms", "60000")
t_env.get_config().get_configuration().set_string("kafka.max.block.ms", "60000")
t_env.get_config().get_configuration().set_string("heartbeat.timeout", "300000")  # 5 minutes


# Enable mini-batching
t_env.get_config().get_configuration().set_string("table.exec.mini-batch.enabled", "true")
t_env.get_config().get_configuration().set_string("table.exec.mini-batch.allow-latency", "1000")  # delay
t_env.get_config().get_configuration().set_string("table.exec.mini-batch.size", "5000")  # Batch size of 1000 records
t_env.get_config().get_configuration().set_string("rest.profiling.enabled", "true")
t_env.get_config().get_configuration().set_string("rootLogger.level", "DEBUG")
t_env.get_config().get_configuration().set_string("logger.taskmanager.level", "DEBUG")

t_env.get_config().get_configuration().set_string("heartbeat.interval", "10000")


# Recovery and checkpointing
t_env.get_config().get_configuration().set_string("state.backend", "rocksdb")
t_env.get_config().get_configuration().set_string("state.checkpoints.dir", "file:///opt/flink/checkpoints")
t_env.get_config().get_configuration().set_string("state.backend.incremental", "true")
t_env.get_config().get_configuration().set_string("state.backend.rocksdb.compaction_style", "level")

t_env.get_config().get_configuration().set_string("execution.checkpointing.interval", "60000")
t_env.get_config().get_configuration().set_string("execution.checkpointing.mode", "EXACTLY_ONCE")
t_env.get_config().get_configuration().set_string("restart-strategy", "fixed-delay")
t_env.get_config().get_configuration().set_string("restart-strategy.fixed-delay.attempts", "3")
t_env.get_config().get_configuration().set_string("restart-strategy.fixed-delay.delay", "10s")

#metrics reporting
t_env.get_config().get_configuration().set_string("metrics.reporter.prom.class", "org.apache.flink.metrics.prometheus.PrometheusReporter")
t_env.get_config().get_configuration().set_string("metrics.reporter.prom.port", "9249")  # Expose metrics on port 9249
t_env.get_config().get_configuration().set_string("metrics.reporter.prom.interval", "10 SECONDS")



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
            'scan.startup.mode' = 'latest-offset'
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
    CREATE TABLE schedule_adherence (
        trip_id STRING,
        route_id STRING,
        stop_id STRING,
        scheduled_time STRING,
        normalized_scheduled_time TIMESTAMP(3),
        actual_time TIMESTAMP(3),
        delay_seconds BIGINT
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'raw.transit.schedule_adherence',
        'properties.bootstrap.servers' = 'PLAINTEXT://kafka:9092',
        'format' = 'json'
    )
""")

# ✅ 5. Get table references
gtfs = t_env.from_path("gtfs_realtime")

# ✅ 6. Calculate first arrivals
first_arrivals = gtfs \
    .filter(col('stop_id').is_not_null) \
    .window(Tumble.over(lit(5).minutes).on(col('ts')).alias("w")) \
    .group_by(col('w'), col('trip_id'), col('route_id'), col('stop_id')) \
    .select(
        col('trip_id'),
        col('route_id'),
        col('stop_id'),
        col('ts').min.cast(DataTypes.TIMESTAMP_LTZ(3)).alias('arrival_time')
    )

t_env.create_temporary_view('first_arrivals', first_arrivals)

# Join with scheduled times and calculate delay
data = t_env.sql_query("""
WITH base_times AS (
    -- 🛠   Compute `base_scheduled_time` first (convert scheduled time correctly)
    -- STATE_TTL: a regular join keeps both inputs in state forever. Arrivals (f)
    -- match the already-loaded schedule immediately, so they only need to be kept
    -- briefly; without a TTL this state grew without bound and, with incremental
    -- checkpoints, filled the disk. The schedule side (s) is loaded once at
    -- startup and must NOT expire, so it gets no TTL (and no global TTL is set).
    SELECT /*+ STATE_TTL('f' = '1h') */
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

# ✅ 7. Execute the insert
data.execute_insert('schedule_adherence').wait()
# Keeps the job running

