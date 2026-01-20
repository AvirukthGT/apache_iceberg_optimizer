-- Creating the Schema
CREATE SCHEMA IF NOT EXISTS icehouse.bronze;

-- Creating the Complex Iceberg Table
CREATE TABLE icehouse.bronze.github_events (
    id VARCHAR,
    type VARCHAR,
    actor ROW(id BIGINT, login VARCHAR, avatar_url VARCHAR),
    repo ROW(id BIGINT, name VARCHAR, url VARCHAR),
    payload ROW(
        push_id BIGINT, 
        size INT, 
        distinct_size INT, 
        ref VARCHAR, 
        head VARCHAR, 
        before VARCHAR, 
        commits ARRAY(ROW(sha VARCHAR, author ROW(email VARCHAR, name VARCHAR), message VARCHAR, is_distinct BOOLEAN))
    ),
    public BOOLEAN,
    created_at TIMESTAMP(6) WITH TIME ZONE
)
WITH (
    format = 'PARQUET',
    partitioning = ARRAY['day(created_at)']
);