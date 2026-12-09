-- Cassandra schema v2 (Plan 2 section 3.4, P4-T1, D-25).
-- Two keyspaces with the same tables: `ecommerce` holds the lake serving data (P3 seed), `ecommerce_fixture` holds the
-- fixture path (e2e-fixture, fixture seed, fixture API tests, chosen through CASSANDRA_KEYSPACE).
-- Additive only: CREATE ... IF NOT EXISTS and ALTER ... ADD IF NOT EXISTS, nothing is dropped or truncated.
-- Every statement names its keyspace (no USE), so the file can also be executed statement by statement.
-- user_brand_affinity keeps the P3 primary key ((user_id), brand_rank) instead of the section 3.4 sketch
-- ((user_id), brand): changing a primary key needs DROP, which the additive rule forbids, reads select brand + share.
-- The legacy session_intent table was dropped in P5-T9 (D-26 / owner decision, the only DROP allowed): session_intent_v2 is written by the stream job only (D-08).

CREATE KEYSPACE IF NOT EXISTS ecommerce
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Precomputed ALS candidates (Top-50 per user) from the October batch path.
CREATE TABLE IF NOT EXISTS ecommerce.recommendation_candidates (
  user_id text,
  rank int,
  product_id bigint,
  als_score double,
  model_run_id text,
  updated_at timestamp,
  PRIMARY KEY ((user_id), rank)
);

CREATE TABLE IF NOT EXISTS ecommerce.product_stats (
  product_id bigint PRIMARY KEY,
  category_id bigint,
  category_code text,
  category_key text,
  brand text,
  event_count bigint,
  unique_users bigint,
  average_price double,
  popularity_score double,
  updated_at timestamp
);

CREATE TABLE IF NOT EXISTS ecommerce.category_popularity (
  category_key text,
  rank int,
  product_id bigint,
  weighted_count double,
  popularity_score double,
  updated_at timestamp,
  PRIMARY KEY ((category_key), rank)
);

CREATE TABLE IF NOT EXISTS ecommerce.user_brand_affinity (
  user_id text,
  brand_rank int,
  brand text,
  weighted double,
  share double,
  updated_at timestamp,
  PRIMARY KEY ((user_id), brand_rank)
);

-- Windowed session intent written by the stream job (P5), rows expire after 48 h.
CREATE TABLE IF NOT EXISTS ecommerce.session_intent_v2 (
  user_key text,
  user_session text,
  category_key text,
  window_start timestamp,
  raw_score double,
  event_count int,
  last_event_time timestamp,
  max_ingest_time timestamp,
  processed_time timestamp,
  PRIMARY KEY ((user_key, user_session), category_key, window_start)
) WITH default_time_to_live = 172800;

-- Legacy table still in use by the fixture path.
CREATE TABLE IF NOT EXISTS ecommerce.live_recommendations (
  user_id text,
  rank int,
  product_id bigint,
  final_score double,
  reason text,
  updated_at timestamp,
  PRIMARY KEY ((user_id), rank)
);

-- Columns that older keyspaces (created before schema v2) lack.
ALTER TABLE ecommerce.recommendation_candidates ADD IF NOT EXISTS model_run_id text;
ALTER TABLE ecommerce.product_stats ADD IF NOT EXISTS category_id bigint;
ALTER TABLE ecommerce.product_stats ADD IF NOT EXISTS category_key text;

CREATE KEYSPACE IF NOT EXISTS ecommerce_fixture
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Precomputed ALS candidates (Top-50 per user) from the October batch path.
CREATE TABLE IF NOT EXISTS ecommerce_fixture.recommendation_candidates (
  user_id text,
  rank int,
  product_id bigint,
  als_score double,
  model_run_id text,
  updated_at timestamp,
  PRIMARY KEY ((user_id), rank)
);

CREATE TABLE IF NOT EXISTS ecommerce_fixture.product_stats (
  product_id bigint PRIMARY KEY,
  category_id bigint,
  category_code text,
  category_key text,
  brand text,
  event_count bigint,
  unique_users bigint,
  average_price double,
  popularity_score double,
  updated_at timestamp
);

CREATE TABLE IF NOT EXISTS ecommerce_fixture.category_popularity (
  category_key text,
  rank int,
  product_id bigint,
  weighted_count double,
  popularity_score double,
  updated_at timestamp,
  PRIMARY KEY ((category_key), rank)
);

CREATE TABLE IF NOT EXISTS ecommerce_fixture.user_brand_affinity (
  user_id text,
  brand_rank int,
  brand text,
  weighted double,
  share double,
  updated_at timestamp,
  PRIMARY KEY ((user_id), brand_rank)
);

-- Windowed session intent written by the stream job (P5), rows expire after 48 h.
CREATE TABLE IF NOT EXISTS ecommerce_fixture.session_intent_v2 (
  user_key text,
  user_session text,
  category_key text,
  window_start timestamp,
  raw_score double,
  event_count int,
  last_event_time timestamp,
  max_ingest_time timestamp,
  processed_time timestamp,
  PRIMARY KEY ((user_key, user_session), category_key, window_start)
) WITH default_time_to_live = 172800;

-- Legacy table still in use by the fixture path.
CREATE TABLE IF NOT EXISTS ecommerce_fixture.live_recommendations (
  user_id text,
  rank int,
  product_id bigint,
  final_score double,
  reason text,
  updated_at timestamp,
  PRIMARY KEY ((user_id), rank)
);

-- Columns that older keyspaces (created before schema v2) lack.
ALTER TABLE ecommerce_fixture.recommendation_candidates ADD IF NOT EXISTS model_run_id text;
ALTER TABLE ecommerce_fixture.product_stats ADD IF NOT EXISTS category_id bigint;
ALTER TABLE ecommerce_fixture.product_stats ADD IF NOT EXISTS category_key text;
