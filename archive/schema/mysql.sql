CREATE TABLE IF NOT EXISTS archive_events (
  room VARBINARY(255) NOT NULL,
  seq BIGINT UNSIGNED NOT NULL,
  prev_seq BIGINT UNSIGNED NOT NULL,
  group_id VARBINARY(255) NOT NULL,
  accepted_index BIGINT UNSIGNED NOT NULL,
  owner_epoch BIGINT UNSIGNED NOT NULL,
  accept_view_epoch BIGINT UNSIGNED NOT NULL,
  key_uid VARBINARY(255) NOT NULL,
  key_scope VARBINARY(255) NOT NULL,
  key_client_msg_id VARBINARY(255) NOT NULL,
  original_hash VARBINARY(255) NOT NULL,
  payload_hash VARBINARY(255) NOT NULL,
  body LONGBLOB NULL,
  accepted_at BIGINT NOT NULL,
  chain_visible BOOLEAN NOT NULL DEFAULT FALSE,
  PRIMARY KEY (room, seq),
  UNIQUE KEY archive_events_business (room, key_uid, key_scope, key_client_msg_id),
  UNIQUE KEY archive_events_successor (room, prev_seq)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS archive_visible (
  room VARBINARY(255) PRIMARY KEY,
  seq BIGINT UNSIGNED NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS archive_checkpoints (
  consumer VARBINARY(255) NOT NULL,
  engine VARBINARY(255) NOT NULL,
  stream VARBINARY(255) NOT NULL,
  shard VARBINARY(255) NOT NULL,
  token VARBINARY(1024) NOT NULL,
  generation BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (consumer, engine, stream, shard)
) ENGINE=InnoDB;
