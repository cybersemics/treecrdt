use std::cell::RefCell;
use std::rc::Rc;
use std::sync::OnceLock;

use postgres::{Client, NoTls};
use uuid::Uuid;

use treecrdt_core::{MaterializationOutcome, NodeId, Operation, ReplicaId, VersionVector};
use treecrdt_postgres::{
    append_ops, append_ops_with_materialization_outcome, ensure_materialized, ensure_schema,
    get_ops_by_op_refs, list_op_refs_all, list_op_refs_children, local_delete, local_insert,
    local_move, local_payload, max_lamport, prepare_local_delete_tx, prepare_local_insert_tx,
    prepare_local_move_tx, prepare_local_payload_tx, replica_max_counter, reset_doc_for_tests,
    tree_children, tree_payload, LocalOpCommit, PreparedLocalOpTx,
};
use treecrdt_test_support::{
    self as materialization_conformance, node, order_key_from_position,
    MaterializationConformanceHarness,
};

fn connect() -> Option<Rc<RefCell<Client>>> {
    let url = std::env::var("TREECRDT_POSTGRES_URL").ok()?;
    let client = Client::connect(&url, NoTls).ok()?;
    Some(Rc::new(RefCell::new(client)))
}

fn ensure_schema_once(client: &Rc<RefCell<Client>>) {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| {
        let mut c = client.borrow_mut();
        ensure_schema(&mut c).unwrap();
    });
}

fn op_count(client: &Rc<RefCell<Client>>, doc_id: &str) -> u64 {
    let mut c = client.borrow_mut();
    let row = c
        .query_one(
            "SELECT COUNT(*) FROM treecrdt_ops WHERE doc_id = $1",
            &[&doc_id],
        )
        .unwrap();
    row.get::<_, i64>(0).max(0) as u64
}

struct PgConformanceHarness {
    client: Rc<RefCell<Client>>,
    doc_id: String,
}

impl MaterializationConformanceHarness for PgConformanceHarness {
    fn append_ops(&self, ops: &[Operation]) {
        append_ops(&self.client, &self.doc_id, ops).unwrap();
    }

    fn append_ops_with_materialization_outcome(&self, ops: &[Operation]) -> MaterializationOutcome {
        append_ops_with_materialization_outcome(&self.client, &self.doc_id, ops).unwrap()
    }

    fn visible_children(&self, parent: NodeId) -> Vec<NodeId> {
        tree_children(&self.client, &self.doc_id, parent, None, None).unwrap()
    }

    fn payload(&self, node: NodeId) -> Option<Vec<u8>> {
        tree_payload(&self.client, &self.doc_id, node).unwrap()
    }

    fn op_count(&self) -> u64 {
        op_count(&self.client, &self.doc_id)
    }

    fn replay_frontier(&self) -> Option<treecrdt_core::MaterializationFrontier> {
        let mut c = self.client.borrow_mut();
        let row = c
            .query_one(
                "SELECT replay_lamport, replay_replica, replay_counter \
                 FROM treecrdt_meta WHERE doc_id = $1",
                &[&self.doc_id],
            )
            .unwrap();
        match (
            row.get::<_, Option<i64>>(0).map(|v| v.max(0) as u64),
            row.get::<_, Option<Vec<u8>>>(1),
            row.get::<_, Option<i64>>(2).map(|v| v.max(0) as u64),
        ) {
            (Some(lamport), Some(replica), Some(counter)) => {
                Some(treecrdt_core::MaterializationFrontier {
                    lamport,
                    replica,
                    counter,
                })
            }
            _ => None,
        }
    }

    fn head_seq(&self) -> u64 {
        let mut c = self.client.borrow_mut();
        let row = c
            .query_one(
                "SELECT head_seq FROM treecrdt_meta WHERE doc_id = $1",
                &[&self.doc_id],
            )
            .unwrap();
        row.get::<_, i64>(0).max(0) as u64
    }

    fn force_replay_from_start(&self) {
        let mut c = self.client.borrow_mut();
        c.execute(
            "UPDATE treecrdt_meta \
             SET replay_lamport = 0, replay_replica = ''::bytea, replay_counter = 0 \
             WHERE doc_id = $1",
            &[&self.doc_id],
        )
        .unwrap();
    }

    fn ensure_materialized(&self) {
        ensure_materialized(&self.client, &self.doc_id).unwrap();
    }

    fn op_ref_counters_for_parent(&self, parent: NodeId) -> Vec<u64> {
        let refs = list_op_refs_children(&self.client, &self.doc_id, parent).unwrap();
        let ops = get_ops_by_op_refs(&self.client, &self.doc_id, &refs).unwrap();
        ops.iter().map(|op| op.meta.id.counter).collect()
    }

    fn op_kinds_for_parent(&self, parent: NodeId) -> Vec<String> {
        let refs = list_op_refs_children(&self.client, &self.doc_id, parent).unwrap();
        let ops = get_ops_by_op_refs(&self.client, &self.doc_id, &refs).unwrap();
        ops.iter()
            .map(|op| match op.kind {
                treecrdt_core::OperationKind::Insert { .. } => "insert",
                treecrdt_core::OperationKind::Move { .. } => "move",
                treecrdt_core::OperationKind::Delete { .. } => "delete",
                treecrdt_core::OperationKind::Tombstone { .. } => "tombstone",
                treecrdt_core::OperationKind::Payload { .. } => "payload",
            })
            .map(str::to_string)
            .collect()
    }
}

fn setup_conformance_harness() -> Option<PgConformanceHarness> {
    let client = connect()?;
    ensure_schema_once(&client);
    let doc_id = format!("test-{}", Uuid::new_v4());
    {
        let mut c = client.borrow_mut();
        reset_doc_for_tests(&mut c, &doc_id).unwrap();
    }
    Some(PgConformanceHarness { client, doc_id })
}

#[test]
fn postgres_backend_apply_is_idempotent_and_max_lamport_monotonic() {
    let Some(client) = connect() else {
        return;
    };
    ensure_schema_once(&client);

    let doc_id = format!("test-{}", Uuid::new_v4());
    {
        let mut c = client.borrow_mut();
        reset_doc_for_tests(&mut c, &doc_id).unwrap();
    }

    let replica = ReplicaId::new(b"a");
    let root = NodeId::ROOT;
    let n1 = node(1);

    let op1 = Operation::insert(&replica, 1, 1, root, n1, order_key_from_position(0));
    let op2 = Operation::set_payload(&replica, 2, 7, n1, vec![1, 2, 3]);

    let inserted = append_ops(&client, &doc_id, &[op1.clone(), op2.clone()]).unwrap();
    assert_eq!(inserted, 2);
    let inserted_again = append_ops(&client, &doc_id, &[op1, op2]).unwrap();
    assert_eq!(inserted_again, 0);

    let refs = list_op_refs_all(&client, &doc_id).unwrap();
    assert_eq!(refs.len(), 2);

    let max = max_lamport(&client, &doc_id).unwrap();
    assert_eq!(max, 7);
}

#[test]
fn postgres_backend_append_batch_materializes_only_inserted_ops() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    materialization_conformance::append_batch_materializes_only_inserted_ops(&harness);
}

#[test]
fn postgres_backend_append_with_materialization_outcome_matches_representative_remote_batch() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    materialization_conformance::representative_remote_batch_matches_shape(&harness);
}

#[test]
fn postgres_backend_out_of_order_append_catches_up_immediately_from_frontier() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    materialization_conformance::out_of_order_append_catches_up_immediately_from_frontier(&harness);
}

#[test]
fn postgres_backend_out_of_order_losing_payload_skips_replay_frontier() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    materialization_conformance::out_of_order_losing_payload_skips_replay_frontier(&harness);
}

#[test]
fn postgres_backend_out_of_order_move_with_later_payload_catches_up_immediately() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    materialization_conformance::out_of_order_move_with_later_payload_catches_up_immediately(
        &harness,
    );
}

#[test]
fn postgres_backend_out_of_order_insert_and_move_before_head_catches_up_immediately() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    materialization_conformance::out_of_order_insert_and_move_before_head_catches_up_immediately(
        &harness,
    );
}

#[test]
fn postgres_replayed_conflicting_moves_report_final_parents() {
    for full_replay in [false, true] {
        let Some(harness) = setup_conformance_harness() else {
            return;
        };
        materialization_conformance::replayed_conflicting_moves_report_final_parents(
            &harness,
            full_replay,
        );
    }
}

#[test]
fn postgres_replayed_delete_is_reported_once() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    materialization_conformance::replayed_delete_is_reported_once(&harness);
}

#[test]
fn postgres_backend_replay_from_start_frontier_catches_up_immediately() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    materialization_conformance::replay_from_start_frontier_catches_up_immediately(&harness);
}

#[test]
fn postgres_backend_deferred_recovery_from_replay_frontier_catches_up_on_ensure() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    materialization_conformance::deferred_recovery_from_replay_frontier_catches_up_on_ensure(
        &harness,
    );
}

#[test]
fn postgres_backend_superseded_payload_gap_does_not_restore_after_replay() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    materialization_conformance::superseded_payload_gap_does_not_restore_after_replay(&harness);
}

#[test]
fn postgres_backend_out_of_order_delete_suffix_falls_back_and_restores_parent() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    materialization_conformance::out_of_order_delete_suffix_falls_back_and_restores_parent(
        &harness,
    );
}

#[test]
fn postgres_backend_failed_immediate_catch_up_rolls_back_inserted_ops_and_meta() {
    let Some(client) = connect() else {
        return;
    };
    ensure_schema_once(&client);

    let doc_id = format!("test-{}", Uuid::new_v4());
    {
        let mut c = client.borrow_mut();
        reset_doc_for_tests(&mut c, &doc_id).unwrap();
    }

    let replica = ReplicaId::new(b"rollback");
    let second = Operation::insert(
        &replica,
        2,
        2,
        NodeId::ROOT,
        node(2),
        order_key_from_position(1),
    );
    let first = Operation::insert(
        &replica,
        1,
        1,
        NodeId::ROOT,
        node(1),
        order_key_from_position(0),
    );

    append_ops(&client, &doc_id, &[second]).unwrap();

    let trigger_name = format!("fail_treecrdt_nodes_trigger_{}", Uuid::new_v4().simple());
    let function_name = format!("fail_treecrdt_nodes_fn_{}", Uuid::new_v4().simple());
    {
        let mut c = client.borrow_mut();
        c.batch_execute(&format!(
            "CREATE FUNCTION {function_name}() RETURNS trigger LANGUAGE plpgsql AS $$ \
               BEGIN \
                 RAISE EXCEPTION 'forced catch-up failure'; \
               END; \
             $$; \
             CREATE TRIGGER {trigger_name} \
             BEFORE INSERT OR UPDATE ON treecrdt_nodes \
             FOR EACH ROW \
             WHEN (NEW.doc_id = '{doc_id}') \
             EXECUTE FUNCTION {function_name}();"
        ))
        .unwrap();
    }

    let append_err =
        append_ops_with_materialization_outcome(&client, &doc_id, std::slice::from_ref(&first))
            .unwrap_err();
    assert!(append_err.to_string().contains("forced catch-up failure"));

    let (op_count, replay_lamport, replay_replica, replay_counter, head_seq, children) = {
        let root_bytes = NodeId::ROOT.0.to_be_bytes();
        let mut c = client.borrow_mut();
        let meta_row = c
            .query_one(
                "SELECT \
                   (SELECT COUNT(*) FROM treecrdt_ops WHERE doc_id = $1), \
                   replay_lamport, replay_replica, replay_counter, head_seq \
                 FROM treecrdt_meta WHERE doc_id = $1",
                &[&doc_id],
            )
            .unwrap();
        let child_rows = c
            .query(
                "SELECT node FROM treecrdt_nodes \
                 WHERE doc_id = $1 AND parent = $2 AND tombstone = FALSE \
                 ORDER BY order_key, node",
                &[&doc_id, &root_bytes.as_slice()],
            )
            .unwrap();
        let children = child_rows
            .iter()
            .map(|row| {
                let bytes: Vec<u8> = row.get(0);
                NodeId(u128::from_be_bytes(bytes.try_into().unwrap()))
            })
            .collect::<Vec<_>>();
        (
            meta_row.get::<_, i64>(0).max(0) as u64,
            meta_row.get::<_, Option<i64>>(1).map(|v| v.max(0) as u64),
            meta_row.get::<_, Option<Vec<u8>>>(2),
            meta_row.get::<_, Option<i64>>(3).map(|v| v.max(0) as u64),
            meta_row.get::<_, i64>(4).max(0) as u64,
            children,
        )
    };

    assert_eq!(op_count, 1);
    assert_eq!(replay_lamport, None);
    assert_eq!(replay_replica, None);
    assert_eq!(replay_counter, None);
    assert_eq!(head_seq, 1);
    assert_eq!(children, vec![node(2)]);

    {
        let mut c = client.borrow_mut();
        c.batch_execute(&format!(
            "DROP TRIGGER IF EXISTS {trigger_name} ON treecrdt_nodes; \
             DROP FUNCTION IF EXISTS {function_name}();"
        ))
        .unwrap();
    }
}

#[test]
fn postgres_backend_large_append_catches_up_materialized_views_on_demand() {
    let Some(client) = connect() else {
        return;
    };
    ensure_schema_once(&client);

    let doc_id = format!("test-{}", Uuid::new_v4());
    {
        let mut c = client.borrow_mut();
        reset_doc_for_tests(&mut c, &doc_id).unwrap();
    }

    let replica = ReplicaId::new(b"bulk");
    let op_count = 2_500u64;
    let ops: Vec<Operation> = (0..op_count)
        .map(|index| {
            Operation::insert(
                &replica,
                index + 1,
                index + 1,
                NodeId::ROOT,
                node(10_000 + index as u128),
                order_key_from_position(index as u16),
            )
        })
        .collect();

    let inserted = append_ops(&client, &doc_id, &ops).unwrap();
    assert_eq!(inserted, op_count);
    assert_eq!(
        list_op_refs_all(&client, &doc_id).unwrap().len(),
        op_count as usize
    );
    assert_eq!(max_lamport(&client, &doc_id).unwrap(), op_count);

    let children = tree_children(&client, &doc_id, NodeId::ROOT, None, None).unwrap();
    assert_eq!(children.len(), op_count as usize);

    let refs_root = list_op_refs_children(&client, &doc_id, NodeId::ROOT).unwrap();
    assert_eq!(refs_root.len(), op_count as usize);
}

#[test]
fn postgres_backend_doc_isolation() {
    let Some(client) = connect() else {
        return;
    };
    ensure_schema_once(&client);

    let doc_a = format!("test-a-{}", Uuid::new_v4());
    let doc_b = format!("test-b-{}", Uuid::new_v4());
    {
        let mut c = client.borrow_mut();
        reset_doc_for_tests(&mut c, &doc_a).unwrap();
        reset_doc_for_tests(&mut c, &doc_b).unwrap();
    }

    let replica_a = ReplicaId::new(b"a");
    let replica_b = ReplicaId::new(b"b");

    append_ops(
        &client,
        &doc_a,
        &[Operation::insert(
            &replica_a,
            1,
            1,
            NodeId::ROOT,
            node(11),
            order_key_from_position(0),
        )],
    )
    .unwrap();
    append_ops(
        &client,
        &doc_b,
        &[Operation::insert(
            &replica_b,
            1,
            1,
            NodeId::ROOT,
            node(22),
            order_key_from_position(0),
        )],
    )
    .unwrap();

    let refs_a = list_op_refs_all(&client, &doc_a).unwrap();
    let refs_b = list_op_refs_all(&client, &doc_b).unwrap();
    assert_eq!(refs_a.len(), 1);
    assert_eq!(refs_b.len(), 1);
    assert_ne!(refs_a[0], refs_b[0]);
}

#[test]
fn postgres_backend_get_ops_by_op_refs_preserves_order_and_errors_on_missing() {
    let Some(client) = connect() else {
        return;
    };
    ensure_schema_once(&client);

    let doc_id = format!("test-{}", Uuid::new_v4());
    {
        let mut c = client.borrow_mut();
        reset_doc_for_tests(&mut c, &doc_id).unwrap();
    }

    let replica = ReplicaId::new(b"a");

    append_ops(
        &client,
        &doc_id,
        &[
            Operation::insert(
                &replica,
                1,
                1,
                NodeId::ROOT,
                node(1),
                order_key_from_position(0),
            ),
            Operation::insert(
                &replica,
                2,
                2,
                NodeId::ROOT,
                node(2),
                order_key_from_position(1),
            ),
        ],
    )
    .unwrap();

    let refs = list_op_refs_all(&client, &doc_id).unwrap();
    assert_eq!(refs.len(), 2);

    let ops = get_ops_by_op_refs(&client, &doc_id, &[refs[1], refs[0]]).unwrap();
    assert_eq!(ops[0].meta.id.counter, 2);
    assert_eq!(ops[1].meta.id.counter, 1);

    let missing = [0u8; 16];
    let err = get_ops_by_op_refs(&client, &doc_id, &[missing]).unwrap_err();
    assert!(format!("{err:?}").contains("opRef missing locally"));
}

#[test]
fn postgres_backend_children_filter_includes_move_and_payload() {
    let Some(client) = connect() else {
        return;
    };
    ensure_schema_once(&client);

    let doc_id = format!("test-{}", Uuid::new_v4());
    {
        let mut c = client.borrow_mut();
        reset_doc_for_tests(&mut c, &doc_id).unwrap();
    }

    let replica = ReplicaId::new(b"a");
    let root = NodeId::ROOT;
    let p1 = node(101);
    let p2 = node(102);
    let n = node(103);

    append_ops(
        &client,
        &doc_id,
        &[
            Operation::insert(&replica, 1, 1, root, p1, order_key_from_position(0)),
            Operation::insert(&replica, 2, 2, root, p2, order_key_from_position(1)),
            Operation::insert(&replica, 3, 3, p1, n, order_key_from_position(0)),
            Operation::set_payload(&replica, 4, 4, n, vec![7]),
            Operation::move_node(&replica, 5, 5, n, p2, order_key_from_position(0)),
            Operation::set_payload(&replica, 6, 6, n, vec![8]),
        ],
    )
    .unwrap();

    let refs_p2 = list_op_refs_children(&client, &doc_id, p2).unwrap();
    let ops_p2 = get_ops_by_op_refs(&client, &doc_id, &refs_p2).unwrap();
    assert!(ops_p2
        .iter()
        .any(|op| matches!(op.kind, treecrdt_core::OperationKind::Move { .. })));
    assert!(ops_p2
        .iter()
        .any(|op| matches!(op.kind, treecrdt_core::OperationKind::Payload { .. })));

    let refs_p1 = list_op_refs_children(&client, &doc_id, p1).unwrap();
    let ops_p1 = get_ops_by_op_refs(&client, &doc_id, &refs_p1).unwrap();
    assert!(ops_p1
        .iter()
        .any(|op| matches!(op.kind, treecrdt_core::OperationKind::Move { .. })));
}

#[test]
fn postgres_backend_defensive_delete_restores_parent_after_child_insert() {
    let Some(client) = connect() else {
        return;
    };
    ensure_schema_once(&client);

    let doc_id = format!("test-{}", Uuid::new_v4());
    {
        let mut c = client.borrow_mut();
        reset_doc_for_tests(&mut c, &doc_id).unwrap();
    }

    let replica = ReplicaId::new(b"r1");
    let root = NodeId::ROOT;
    let parent = node(1);
    let child = node(2);

    let op1 = Operation::insert(&replica, 1, 1, root, parent, order_key_from_position(0));
    let mut vv = VersionVector::new();
    vv.observe(&replica, 1);
    let op2 = Operation::delete(&replica, 2, 2, parent, Some(vv));
    let op3 = Operation::insert(&replica, 3, 3, parent, child, order_key_from_position(0));

    append_ops(&client, &doc_id, &[op1, op2, op3]).unwrap();
    ensure_materialized(&client, &doc_id).unwrap();

    let parent_bytes = parent.0.to_be_bytes();
    let mut c = client.borrow_mut();
    let rows = c
        .query(
            "SELECT tombstone FROM treecrdt_nodes WHERE doc_id = $1 AND node = $2 LIMIT 1",
            &[&doc_id, &parent_bytes.as_slice()],
        )
        .unwrap();
    let tombstone: bool = rows[0].get(0);
    assert!(!tombstone);
}

#[test]
fn postgres_backend_local_ops_drive_core_materialization_flow() {
    let Some(client) = connect() else {
        return;
    };
    ensure_schema_once(&client);

    let doc_id = format!("test-{}", Uuid::new_v4());
    {
        let mut c = client.borrow_mut();
        reset_doc_for_tests(&mut c, &doc_id).unwrap();
    }

    let replica = ReplicaId::new(b"loc");
    let root = NodeId::ROOT;
    let parent = node(1001);
    let child = node(1002);
    let sibling = node(1003);

    let op1 = local_insert(
        &client, &doc_id, &replica, root, parent, "first", None, None,
    )
    .unwrap();
    let op2 = local_insert(
        &client,
        &doc_id,
        &replica,
        parent,
        child,
        "first",
        None,
        Some(vec![1]),
    )
    .unwrap();
    let op3 = local_insert(
        &client, &doc_id, &replica, root, sibling, "last", None, None,
    )
    .unwrap();
    let op4 = local_move(&client, &doc_id, &replica, child, root, "last", None).unwrap();
    let op5 = local_payload(&client, &doc_id, &replica, child, Some(vec![9])).unwrap();
    let op6 = local_delete(&client, &doc_id, &replica, parent).unwrap();

    assert_eq!(op1.meta.id.counter, 1);
    assert_eq!(op2.meta.id.counter, 2);
    assert_eq!(op3.meta.id.counter, 3);
    assert_eq!(op4.meta.id.counter, 4);
    assert_eq!(op5.meta.id.counter, 5);
    assert_eq!(op6.meta.id.counter, 6);

    ensure_materialized(&client, &doc_id).unwrap();

    let children = tree_children(&client, &doc_id, root, None, None).unwrap();
    assert_eq!(children, vec![sibling, child]);

    let refs_root = list_op_refs_children(&client, &doc_id, root).unwrap();
    let ops_root = get_ops_by_op_refs(&client, &doc_id, &refs_root).unwrap();
    assert!(ops_root
        .iter()
        .any(|op| matches!(op.kind, treecrdt_core::OperationKind::Move { .. })));
    assert!(ops_root
        .iter()
        .any(|op| matches!(op.kind, treecrdt_core::OperationKind::Payload { .. })));

    assert_eq!(max_lamport(&client, &doc_id).unwrap(), op6.meta.lamport);
    assert_eq!(
        replica_max_counter(&client, &doc_id, replica.as_bytes()).unwrap(),
        op6.meta.id.counter
    );
}

#[test]
fn postgres_backend_prepared_local_tx_rolls_back_until_committed() {
    let Some(client) = connect() else {
        return;
    };
    ensure_schema_once(&client);

    let doc_id = format!("test-{}", Uuid::new_v4());
    {
        let mut c = client.borrow_mut();
        reset_doc_for_tests(&mut c, &doc_id).unwrap();
    }

    let replica = ReplicaId::new(b"loc-auth");
    let node_rejected = node(1101);
    let rejected = prepare_local_insert_tx(
        &client,
        &doc_id,
        &replica,
        NodeId::ROOT,
        node_rejected,
        "first",
        None,
        None,
    )
    .unwrap();
    assert_eq!(rejected.op().meta.id.counter, 1);
    rejected.rollback().unwrap();
    assert_eq!(op_count(&client, &doc_id), 0);
    assert!(tree_children(&client, &doc_id, NodeId::ROOT, None, None).unwrap().is_empty());

    let node_committed = node(1102);
    let committed = prepare_local_insert_tx(
        &client,
        &doc_id,
        &replica,
        NodeId::ROOT,
        node_committed,
        "first",
        None,
        Some(vec![7]),
    )
    .unwrap();
    assert_eq!(committed.op().meta.id.counter, 1);
    let result = committed.commit().unwrap();

    assert_eq!(result.op.kind.node(), node_committed);
    assert_eq!(op_count(&client, &doc_id), 1);
    assert_eq!(
        tree_children(&client, &doc_id, NodeId::ROOT, None, None).unwrap(),
        vec![node_committed]
    );
    assert_eq!(
        tree_payload(&client, &doc_id, node_committed).unwrap(),
        Some(vec![7])
    );
}

fn unwritten(commit: LocalOpCommit) -> (Operation, String) {
    match commit {
        LocalOpCommit::Unwritten { op, token, .. } => (op, token),
        LocalOpCommit::Written(result) => unreachable!("op was written: {:?}", result.op),
    }
}

fn written(commit: LocalOpCommit) -> Operation {
    match commit {
        LocalOpCommit::Written(result) => result.op,
        LocalOpCommit::Unwritten { op, .. } => unreachable!("op was not written: {op:?}"),
    }
}

#[test]
fn postgres_backend_unwritten_candidate_reports_committed_recovery_once() {
    let Some(harness) = setup_conformance_harness() else {
        return;
    };
    let replica = ReplicaId::new(b"recovery");
    harness.append_ops(&[Operation::insert(
        &replica,
        1,
        1,
        NodeId::ROOT,
        node(1),
        order_key_from_position(0),
    )]);
    harness
        .client
        .borrow_mut()
        .execute(
            "DELETE FROM treecrdt_nodes WHERE doc_id = $1 AND parent IS NOT NULL",
            &[&harness.doc_id],
        )
        .unwrap();
    harness.force_replay_from_start();
    let mint = || {
        prepare_local_insert_tx(
            &harness.client,
            &harness.doc_id,
            &replica,
            NodeId::ROOT,
            node(2),
            "last",
            None,
            None,
        )
        .unwrap()
        .commit_if_unchanged(None)
        .unwrap()
    };

    let LocalOpCommit::Unwritten {
        recovery: Some(outcome),
        ..
    } = mint()
    else {
        unreachable!("expected a recovery outcome on the unwritten candidate");
    };
    assert_eq!(outcome.head_seq, 1);
    assert!(outcome.changes.iter().any(|change| change.node() == node(1)));
    assert!(matches!(
        mint(),
        LocalOpCommit::Unwritten { recovery: None, .. }
    ));
    assert_eq!(harness.op_count(), 1);
    assert_eq!(harness.visible_children(NodeId::ROOT), vec![node(1)]);
}

#[test]
fn postgres_backend_commit_if_unchanged_writes_only_the_minted_op() {
    let Some(client) = connect() else {
        return;
    };
    ensure_schema_once(&client);

    let doc_id = format!("test-{}", Uuid::new_v4());
    {
        let mut c = client.borrow_mut();
        reset_doc_for_tests(&mut c, &doc_id).unwrap();
    }

    let replica = ReplicaId::new(b"loc-token");
    let root = NodeId::ROOT;
    let child = node(1201);
    let forms: [Box<dyn Fn() -> PreparedLocalOpTx>; 4] = [
        Box::new(|| {
            prepare_local_insert_tx(&client, &doc_id, &replica, root, child, "last", None, None)
                .unwrap()
        }),
        Box::new(|| {
            prepare_local_payload_tx(&client, &doc_id, &replica, child, Some(vec![1])).unwrap()
        }),
        Box::new(|| {
            prepare_local_move_tx(&client, &doc_id, &replica, child, root, "first", None).unwrap()
        }),
        Box::new(|| prepare_local_delete_tx(&client, &doc_id, &replica, child).unwrap()),
    ];
    for prepare in &forms {
        // No token only mints; passing back the minted op's token writes that op.
        let (minted, token) = unwritten(prepare().commit_if_unchanged(None).unwrap());
        assert_eq!(
            written(prepare().commit_if_unchanged(Some(&token)).unwrap()),
            minted
        );
    }
    assert_eq!(op_count(&client, &doc_id), 4);

    // Any op applied after minting makes the token stale, even a late one that leaves the op as is.
    let parent = node(1202);
    local_insert(&client, &doc_id, &replica, root, parent, "last", None, None).unwrap();
    let sibling = node(1203);
    let insert_sibling = || {
        prepare_local_insert_tx(
            &client, &doc_id, &replica, root, sibling, "last", None, None,
        )
        .unwrap()
    };
    let (minted, token) = unwritten(insert_sibling().commit_if_unchanged(None).unwrap());
    let late = Operation::insert(
        &ReplicaId::new(b"late"),
        1,
        1,
        parent,
        node(1204),
        order_key_from_position(0),
    );
    append_ops(&client, &doc_id, &[late]).unwrap();
    let (stale, stale_token) =
        unwritten(insert_sibling().commit_if_unchanged(Some(&token)).unwrap());
    assert_eq!(stale, minted);
    assert_ne!(stale_token, token);
    written(insert_sibling().commit_if_unchanged(Some(&stale_token)).unwrap());
    assert_eq!(op_count(&client, &doc_id), 7);
}
