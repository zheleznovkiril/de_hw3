CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS dm;

CREATE TABLE IF NOT EXISTS stg.post_batches (
    batch_id BIGSERIAL PRIMARY KEY,
    dag_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    observed_at TIMESTAMP NOT NULL UNIQUE,
    loaded_at TIMESTAMP NOT NULL DEFAULT NOW(),
    applied_at TIMESTAMP,
    UNIQUE (dag_id, run_id)
);

CREATE TABLE IF NOT EXISTS stg.posts (
    batch_id BIGINT NOT NULL REFERENCES stg.post_batches (batch_id),
    post_id INTEGER NOT NULL,
    user_id INTEGER NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    PRIMARY KEY (batch_id, post_id)
);

CREATE INDEX IF NOT EXISTS posts_latest_version ON stg.posts (post_id, batch_id DESC);

CREATE TABLE IF NOT EXISTS ods.posts (
    post_id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL,
    valid_from TIMESTAMP NOT NULL
);

