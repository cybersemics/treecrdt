-- Shared by native initialization and the wa-sqlite adapter.

CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ops (
  replica BLOB NOT NULL,
  counter INTEGER NOT NULL,
  lamport INTEGER NOT NULL,
  kind TEXT NOT NULL,
  parent BLOB,
  node BLOB NOT NULL,
  new_parent BLOB,
  order_key BLOB,
  op_ref BLOB,
  known_state BLOB,
  payload BLOB,
  PRIMARY KEY (replica, counter)
);

CREATE TABLE IF NOT EXISTS tree_meta (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  head_lamport INTEGER NOT NULL DEFAULT 0,
  head_replica BLOB NOT NULL DEFAULT X'',
  head_counter INTEGER NOT NULL DEFAULT 0,
  head_seq INTEGER NOT NULL DEFAULT 0,
  replay_lamport INTEGER,
  replay_replica BLOB,
  replay_counter INTEGER
);
INSERT OR IGNORE INTO tree_meta(id) VALUES (1);

CREATE TABLE IF NOT EXISTS tree_nodes (
  node BLOB PRIMARY KEY,
  parent BLOB,
  order_key BLOB,
  tombstone INTEGER NOT NULL DEFAULT 0,
  rooted INTEGER NOT NULL DEFAULT 0,
  last_change BLOB,
  deleted_at BLOB
);

CREATE TABLE IF NOT EXISTS oprefs_children (
  parent BLOB NOT NULL,
  op_ref BLOB NOT NULL,
  seq INTEGER NOT NULL,
  PRIMARY KEY (parent, op_ref)
);

CREATE TABLE IF NOT EXISTS tree_payload (
  node BLOB PRIMARY KEY,
  payload BLOB,
  last_lamport INTEGER NOT NULL,
  last_replica BLOB NOT NULL,
  last_counter INTEGER NOT NULL
);

-- Materialization seq of each node's last visible change. Kept apart from tree_nodes, whose rows
-- carry version vectors, so a catch-up read scans only node ids and seqs. There is no index on seq,
-- so recording a change writes one page and a catch-up read scans the table once.
CREATE TABLE IF NOT EXISTS tree_changes (
  node BLOB PRIMARY KEY,
  seq INTEGER NOT NULL
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_ops_lamport ON ops(lamport, replica, counter);
CREATE INDEX IF NOT EXISTS idx_ops_op_ref ON ops(op_ref);
CREATE INDEX IF NOT EXISTS idx_ops_node_kind_order ON ops(node, kind, lamport, replica, counter);
CREATE INDEX IF NOT EXISTS idx_tree_nodes_parent_order_key_node ON tree_nodes(parent, order_key, node);
CREATE INDEX IF NOT EXISTS idx_tree_nodes_parent_tombstone_order_key_node ON tree_nodes(parent, tombstone, order_key, node);
CREATE INDEX IF NOT EXISTS idx_oprefs_children_parent_seq ON oprefs_children(parent, seq);

-- Exactly one application projection can own the extra columns of a database.
-- Its executable SQL is supplied by the application on each connection.
CREATE TABLE IF NOT EXISTS tree_app_schema (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  schema_id TEXT NOT NULL,
  version INTEGER NOT NULL
);
CREATE TEMP TABLE IF NOT EXISTS tree_payload_projection (
  singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
  statement TEXT NOT NULL
);

-- Only a change across the reachable boundary can affect descendants. Stop at
-- tombstones, whose children are already detached regardless of this change.
CREATE TRIGGER IF NOT EXISTS tree_nodes_reachability AFTER UPDATE OF parent, tombstone ON tree_nodes
WHEN (NEW.parent IS NOT OLD.parent OR NEW.tombstone != OLD.tombstone)
 AND OLD.rooted != (NEW.tombstone = 0 AND
   (NEW.node = zeroblob(16) OR EXISTS (SELECT 1 FROM tree_nodes WHERE node = NEW.parent AND rooted = 1)))
BEGIN
  UPDATE tree_nodes SET rooted = 1 - OLD.rooted WHERE node IN (
    WITH RECURSIVE branch(node) AS (
      SELECT NEW.node
      UNION ALL
      SELECT child.node FROM branch JOIN tree_nodes AS child ON child.parent = branch.node
      WHERE child.tombstone = 0 AND child.rooted = OLD.rooted
    ) SELECT node FROM branch
  );
END;

-- Seed the root only for an empty operation log; preserve existing materialized state.
INSERT OR IGNORE INTO tree_nodes(node, parent, order_key, tombstone, rooted)
SELECT X'00000000000000000000000000000000', NULL, X'', 0, 1
WHERE NOT EXISTS (SELECT 1 FROM ops);
