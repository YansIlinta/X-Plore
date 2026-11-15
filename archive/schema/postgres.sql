CREATE TABLE IF NOT EXISTS archive_events (
  room BYTEA NOT NULL,
  seq NUMERIC(20,0) NOT NULL,
  prev_seq NUMERIC(20,0) NOT NULL,
  group_id BYTEA NOT NULL,
  accepted_index NUMERIC(20,0) NOT NULL,
  owner_epoch NUMERIC(20,0) NOT NULL,
  accept_view_epoch NUMERIC(20,0) NOT NULL,
  key_uid BYTEA NOT NULL,
  key_scope BYTEA NOT NULL,
  key_client_msg_id BYTEA NOT NULL,
  original_hash BYTEA NOT NULL,
  payload_hash BYTEA NOT NULL,
  body BYTEA NULL,
  accepted_at BIGINT NOT NULL,
  chain_visible BOOLEAN NOT NULL DEFAULT FALSE,
  PRIMARY KEY (room, seq),
  UNIQUE (room, key_uid, key_scope, key_client_msg_id),
  UNIQUE (room, prev_seq)
);

CREATE TABLE IF NOT EXISTS archive_visible (
  room BYTEA PRIMARY KEY,
  seq NUMERIC(20,0) NOT NULL
);

CREATE TABLE IF NOT EXISTS archive_checkpoints (
  consumer BYTEA NOT NULL,
  engine BYTEA NOT NULL,
  stream BYTEA NOT NULL,
  shard BYTEA NOT NULL,
  token BYTEA NOT NULL,
  generation NUMERIC(20,0) NOT NULL,
  PRIMARY KEY (consumer, engine, stream, shard)
);
