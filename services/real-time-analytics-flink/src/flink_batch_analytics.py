import os
from pyflink.table import EnvironmentSettings, TableEnvironment
from pyflink.table.expressions import col, lit
from pyflink.table.window import Tumble
from pyflink.table import DataTypes

# ✅ 1. Set up Flink Table Environment
settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
t_env = TableEnvironment.create(environment_settings=settings)
t_env.get_config().set_local_timezone("America/New_York")
t_env.get_config().get_configuration().set_string("table.exec.source.idle-timeout", "10000")


# Enable mini-batching
t_env.get_config().get_configuration().set_string("table.exec.mini-batch.enabled", "true")
t_env.get_config().get_configuration().set_string("table.exec.mini-batch.allow-latency", "1000")  # 500ms delay
t_env.get_config().get_configuration().set_string("table.exec.mini-batch.size", "5000")  # Batch size of 1000 records


t_env.get_config().get_configuration().set_string("rest.profiling.enabled", "true")
t_env.get_config().get_configuration().set_string("rootLogger.level", "DEBUG")
t_env.get_config().get_configuration().set_string("logger.taskmanager.level", "DEBUG")


t_env.get_config().get_configuration().set_string("table.exec.source.idle-timeout", "60000")
t_env.get_config().get_configuration().set_string("kafka.request.timeout.ms", "60000")
t_env.get_config().get_configuration().set_string("kafka.max.block.ms", "60000")
t_env.get_config().get_configuration().set_string("heartbeat.timeout", "300000")  # 5 minutes

t_env.get_config().get_configuration().set_string("heartbeat.interval", "10000")

# Recovery and checkpointing
t_env.get_config().get_configuration().set_string("state.backend", "rocksdb")
t_env.get_config().get_configuration().set_string("state.backend.incremental", "true")
t_env.get_config().get_configuration().set_string("state.backend.rocksdb.compaction_style", "level")

t_env.get_config().get_configuration().set_string("state.checkpoints.dir", "file:///opt/flink/checkpoints")
t_env.get_config().get_configuration().set_string("execution.checkpointing.interval", "60000")
t_env.get_config().get_configuration().set_string("execution.checkpointing.mode", "EXACTLY_ONCE")
t_env.get_config().get_configuration().set_string("restart-strategy", "fixed-delay")
t_env.get_config().get_configuration().set_string("restart-strategy.fixed-delay.attempts", "3")
t_env.get_config().get_configuration().set_string("restart-strategy.fixed-delay.delay", "10s")


# ✅ 2. Define Avg Speed Source (Kafka)
t_env.execute_sql("""
        CREATE TABLE avg_speed (
            id STRING,
            route_id STRING NOT NULL,
            avg_speed DOUBLE,
            time_window STRING NOT NULL,
            ts AS TO_TIMESTAMP(time_window, 'yyyy-MM-dd HH:mm:ss'),
            WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'raw.transit.vehicle_metrics',
            'properties.bootstrap.servers' = 'PLAINTEXT://kafka:9092',
            'properties.group.id' = 'aggregator_group',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true',
            'format' = 'json',
            'scan.startup.mode' = 'latest-offset'
        );
"""
)



# ✅ 3. Define Schedule Adherence Source (Kafka)
t_env.execute_sql("""
        CREATE TABLE schedule_adherence (
            trip_id STRING,
            route_id STRING NOT NULL,
            stop_id STRING,
            scheduled_time STRING,
            normalized_scheduled_time STRING,
            actual_time STRING NOT NULL,
            ts AS TO_TIMESTAMP(actual_time, 'yyyy-MM-dd HH:mm:ss'),
            delay_seconds BIGINT,
            WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
        ) WITH (
            'connector' = 'kafka',
            'topic' = 'raw.transit.schedule_adherence',
            'properties.bootstrap.servers' = 'PLAINTEXT://kafka:9092',
            'properties.group.id' = 'aggregator_group',
            'json.fail-on-missing-field' = 'false',
            'json.ignore-parse-errors' = 'true',
            'format' = 'json',
            'scan.startup.mode' = 'latest-offset'
        );
"""
)



# ✅ 4. Define JDBC Sink for Processed Metrics

t_env.execute_sql("""
    CREATE TABLE agg_metrics (
        `hour` TIMESTAMP(3),
        route_id STRING,
        avg_speed DOUBLE,
        avg_schedule_adherence DOUBLE,
        PRIMARY KEY (`hour`, route_id) NOT ENFORCED
    ) WITH (
        'connector' = 'jdbc',
        'url' = 'jdbc:postgresql://db:5432/postgres',
        'username' = 'postgres',
        'password' = '{POSTGRES_PASSWORD}',
        'table-name' = 'agg_metrics'
    )
""".replace("{POSTGRES_PASSWORD}", os.environ["POSTGRES_PASSWORD"]))

#t_env.execute_sql("""
#    CREATE TABLE agg_metrics (
#        `hour` TIMESTAMP_LTZ(3),
#        route_id STRING,
#        avg_speed DOUBLE,
#        avg_schedule_adherence DOUBLE,
#        PRIMARY KEY (`hour`, route_id) NOT ENFORCED
#    ) WITH (
#        'connector' = 'print'
#    )
#""")


# ✅ 4. Get table references
avg_speed = t_env.from_path("avg_speed")
schedule_adherence = t_env.from_path("schedule_adherence")


# ✅ 5. Calculate avg speed and avg lateness per route per hour

avg_speed_agg = avg_speed \
    .filter(col('avg_speed').is_not_null) \
    .window(Tumble.over(lit(60).minutes).on(col('ts')).alias("w")) \
    .group_by(col('w'), col('route_id')) \
    .select(
        col('route_id').alias('speed_route'),
        col('w').start.cast(DataTypes.TIMESTAMP(3)).alias('speed_hr'),
        (col('avg_speed').sum / col('avg_speed').count).alias('avg_speed')
    )

schedule_adherence_agg = schedule_adherence \
    .filter(col('delay_seconds').is_not_null) \
    .window(Tumble.over(lit(60).minutes).on(col('ts')).alias("w")) \
    .group_by(col('w'), col('route_id')) \
    .select(
        col('route_id').alias('sched_route'),
        col('w').start.cast(DataTypes.TIMESTAMP(3)).alias('sched_hr'),
        (col('delay_seconds').sum / col('delay_seconds').count).alias('avg_schedule_adherence')
    )


t_env.create_temporary_view("avg_speed_agg", avg_speed_agg)
t_env.create_temporary_view("schedule_adherence_agg", schedule_adherence_agg)

data = t_env.sql_query("""
    SELECT 
        a.speed_hr AS `hour`, 
        a.speed_route AS route_id, 
        a.avg_speed, 
        s.avg_schedule_adherence
    FROM avg_speed_agg AS a
    JOIN schedule_adherence_agg AS s  -- Regular join instead of temporal join
    ON a.speed_route = s.sched_route 
    AND a.speed_hr = s.sched_hr
""")


# ✅ 6. Execute the insert
data.execute_insert('agg_metrics').wait()
# Keeps the job running

