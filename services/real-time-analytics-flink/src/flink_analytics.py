from pyflink.table import EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import col, lit
from pyflink.table.window import Tumble



# ✅ 1. Set up Flink Table Environment
settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
t_env = TableEnvironment.create(environment_settings=settings)
t_env.get_config().set_local_timezone("America/New_York")
t_env.get_config().get_configuration().set_string("table.exec.source.idle-timeout", "10000")

t_env.get_config().get_configuration().set_string("rest.profiling.enabled", "true")
t_env.get_config().get_configuration().set_string("state.backend", "rocksdb")
t_env.get_config().get_configuration().set_string("state.checkpoints.dir", "file:///opt/flink/checkpoints")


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

# ✅ 3. Define Kafka Sink for Processed Metrics

t_env.execute_sql("""
    CREATE TABLE processed_metrics (
        id STRING,
        route_id STRING,
        avg_speed DOUBLE,
        time_window TIMESTAMP(3) NOT NULL
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'raw.transit.vehicle_metrics',
        'properties.bootstrap.servers' = 'PLAINTEXT://kafka:9092',
        'format' = 'json'
    );
""")

# 4. Create a view with the movement calculations
t_env.execute_sql("""
    CREATE VIEW movement AS
    SELECT
        id,
        route_id,
        ts,
        CASE 
            WHEN LAG(`timestamp`) OVER (PARTITION BY id ORDER BY ts) IS NULL  -- Filter first rows
                THEN NULL
            WHEN latitude = LAG(latitude) OVER (PARTITION BY id ORDER BY ts) 
                AND longitude = LAG(longitude) OVER (PARTITION BY id ORDER BY ts)  -- Return 0 for identical coordinates
                THEN 0
            ELSE 
                6371 * 2 * ASIN(SQRT(
                    POWER(SIN(RADIANS(CAST(latitude AS DOUBLE) - LAG(CAST(latitude AS DOUBLE)) OVER (PARTITION BY id ORDER BY ts)) / 2), 2) +
                    COS(RADIANS(LAG(CAST(latitude AS DOUBLE)) OVER (PARTITION BY id ORDER BY ts))) *
                    COS(RADIANS(CAST(latitude AS DOUBLE))) *
                    POWER(SIN(RADIANS(CAST(longitude AS DOUBLE) - LAG(CAST(longitude AS DOUBLE)) OVER (PARTITION BY id ORDER BY ts)) / 2), 2)
                ))
        END AS distance_km,
        CASE 
            WHEN LAG(`timestamp`) OVER (PARTITION BY id ORDER BY ts) IS NULL
                OR `timestamp` - LAG(`timestamp`) OVER (PARTITION BY id ORDER BY ts) <= 0 
                THEN NULL
            ELSE `timestamp` - LAG(`timestamp`) OVER (PARTITION BY id ORDER BY ts)
        END AS time_diff
    FROM gtfs_realtime
    WHERE latitude IS NOT NULL 
        AND longitude IS NOT NULL 
        AND `timestamp` IS NOT NULL
""")

# 5. Get table references
movement = t_env.from_path("movement")

# ✅ 6. Calculate final metrics with tumbling window
data = movement \
    .filter(col('distance_km').is_not_null) \
    .filter(col('time_diff').is_not_null) \
    .window(Tumble.over(lit(5).minutes).on(col('ts')).alias("w")) \
    .group_by(col('w'), col('id'), col('route_id')) \
    .select(
        col('id'),
        col('route_id'),
        (col('distance_km').sum / col('time_diff').sum * 3600).alias('avg_speed'),
        col('w').end.alias('time_window')
    )


# ✅ 7. Execute the insert
data.execute_insert('processed_metrics').wait()
# Keeps the job running

