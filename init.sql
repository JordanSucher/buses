-- NOTE: replace CHANGE_ME with GRAFANA_DB_PASSWORD / METABASE_DB_PASSWORD from .env before first start.
-- Ensure the Grafana database exists (this runs outside a transaction)
SELECT 'CREATE DATABASE grafana'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'grafana')\gexec

-- Ensure the Grafana database exists (this runs outside a transaction)
SELECT 'CREATE DATABASE metabase'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'metabase')\gexec


-- Switch to the `postgres` database before creating `agg_metrics`
\c postgres


CREATE TABLE IF NOT EXISTS agg_metrics (
    hour TIMESTAMP WITH TIME ZONE,
    route_id TEXT,
    avg_speed DOUBLE PRECISION,
    avg_schedule_adherence DOUBLE PRECISION,
    PRIMARY KEY (hour, route_id)
);



DO $$
BEGIN
    -- Create user if it doesn't exist
    IF NOT EXISTS (SELECT FROM pg_user WHERE usename = 'grafana_user') THEN
        CREATE USER grafana_user WITH PASSWORD 'CHANGE_ME';
    END IF;

    -- Grant permissions
    GRANT CONNECT ON DATABASE postgres TO grafana_user;
    GRANT USAGE ON SCHEMA public TO grafana_user;
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_user;

    GRANT CONNECT ON DATABASE grafana TO grafana_user;
    GRANT USAGE ON SCHEMA public TO grafana_user;
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO grafana_user;
    ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO grafana_user;


    ALTER DATABASE grafana OWNER TO grafana_user;
    GRANT ALL PRIVILEGES ON DATABASE grafana TO grafana_user;

END
$$;

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_user WHERE usename = 'metabase_user') THEN
        CREATE USER metabase_user WITH PASSWORD 'CHANGE_ME';
    END IF;

    -- Grant permissions
    GRANT CONNECT ON DATABASE postgres TO metabase_user;
    GRANT USAGE ON SCHEMA public TO metabase_user;
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO metabase_user;

    -- Grant permissions on metabase database
    GRANT CONNECT ON DATABASE metabase TO metabase_user;
    GRANT USAGE ON SCHEMA public TO metabase_user;
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO metabase_user;
    ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO metabase_user;

    ALTER DATABASE metabase OWNER TO metabase_user;
    GRANT ALL PRIVILEGES ON DATABASE metabase TO metabase_user;
END
$$;

