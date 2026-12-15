use std::collections::HashSet;

use crate::affected::{
    affected_parents, coalesce_materialization_changes, direct_materialization_changes,
    materialization_change_from_tombstone_delta, parent_hints_from, TombstoneDelta,
};
use crate::error::{Error, Result};
use crate::ids::{Lamport, NodeId, OperationId, ReplicaId};
use crate::ops::{cmp_op_key, cmp_ops, Operation, OperationKind};
use crate::traits::{
    Clock, MemoryNodeStore, MemoryPayloadStore, NodeStore, NoopParentOpIndex, ParentOpIndex,
    PayloadStore, Storage,
};
use crate::types::{
    ApplyDelta, LocalFinalizePlan, LocalPlacement, MaterializationChange, MaterializationOutcome,
    MaterializationSource, NodeExport, NodeSnapshotExport, PreparedLocalOp,
};
use crate::version_vector::VersionVector;

#[derive(Clone)]
struct NodeSnapshot {
    parent: Option<NodeId>,
    order_key: Option<Vec<u8>>,
}

fn attach_source_if_missing(
    change: &mut MaterializationChange,
    next_source: Option<MaterializationSource>,
) {
    match change {
        MaterializationChange::Insert { source, .. }
        | MaterializationChange::Move { source, .. }
        | MaterializationChange::Delete { source, .. }
        | MaterializationChange::Restore { source, .. }
        | MaterializationChange::Payload { source, .. } => {
            if source.is_none() {
                *source = next_source;
            }
        }
    }
}

/// Generic Tree CRDT facade that wires clock and storage together.
pub struct TreeCrdt<S, C, N = MemoryNodeStore, P = MemoryPayloadStore>
where
    S: Storage,
    C: Clock,
    N: NodeStore,
    P: PayloadStore,
{
    replica_id: ReplicaId,
    storage: S,
    clock: C,
    counter: u64,
    nodes: N,
    version_vector: VersionVector,
    payloads: P,
    head: Option<Operation>,
    op_count: u64,
}

impl<S, C> TreeCrdt<S, C, MemoryNodeStore>
where
    S: Storage,
    C: Clock,
{
    pub fn new(replica_id: ReplicaId, storage: S, clock: C) -> Result<Self> {
        Self::with_stores(
            replica_id,
            storage,
            clock,
            MemoryNodeStore::default(),
            MemoryPayloadStore::default(),
        )
    }
}

impl<S, C, N, P> TreeCrdt<S, C, N, P>
where
    S: Storage,
    C: Clock,
    N: NodeStore,
    P: PayloadStore,
{
    pub fn with_stores(
        replica_id: ReplicaId,
        storage: S,
        clock: C,
        nodes: N,
        payloads: P,
    ) -> Result<Self> {
        let counter = storage.latest_counter(&replica_id)?;
        let mut clock = clock;
        clock.observe(storage.latest_lamport());
        Ok(Self {
            replica_id,
            storage,
            clock,
            counter,
            nodes,
            version_vector: VersionVector::new(),
            payloads,
            head: None,
            op_count: 0,
        })
    }

    fn is_in_order(&self, op: &Operation) -> bool {
        let Some(head) = self.head.as_ref() else {
            return true;
        };

        cmp_op_key(
            op.meta.lamport,
            op.meta.id.replica.as_bytes(),
            op.meta.id.counter,
            head.meta.lamport,
            head.meta.id.replica.as_bytes(),
            head.meta.id.counter,
        ) == std::cmp::Ordering::Greater
    }

    fn next_op_meta(&mut self) -> (ReplicaId, u64, Lamport, Vec<u8>) {
        let replica = self.replica_id.clone();
        let counter = self.next_counter();
        let lamport = self.clock.tick();
        let seed = Self::seed(&replica, counter);
        (replica, counter, lamport, seed)
    }

    pub fn resolve_after_for_placement(
        &self,
        parent: NodeId,
        placement: LocalPlacement,
        exclude: Option<NodeId>,
    ) -> Result<Option<NodeId>> {
        match placement {
            LocalPlacement::First => Ok(None),
            LocalPlacement::After(after_id) => {
                if exclude == Some(after_id) {
                    return Err(Error::InvalidOperation(
                        "after cannot be excluded node".into(),
                    ));
                }
                Ok(Some(after_id))
            }
            LocalPlacement::Last => {
                let mut children = self.placement_children(parent)?;
                if let Some(excluded) = exclude {
                    children.retain(|child| *child != excluded);
                }
                Ok(children.last().copied())
            }
        }
    }

    pub fn local_insert(
        &mut self,
        parent: NodeId,
        node: NodeId,
        placement: LocalPlacement,
        payload: Option<Vec<u8>>,
    ) -> Result<(Operation, LocalFinalizePlan)> {
        let prepared = self.prepare_local_insert(parent, node, placement, payload)?;
        self.commit_prepared_local(prepared)
    }

    pub fn prepare_local_insert(
        &mut self,
        parent: NodeId,
        node: NodeId,
        placement: LocalPlacement,
        payload: Option<Vec<u8>>,
    ) -> Result<PreparedLocalOp> {
        // An insert of an existing node applies as a move, so place and index it as a move does.
        let old_parent = self.nodes.parent(node)?;
        // Excluding the node keeps Last from resolving to the node itself when it is already the
        // last child.
        let after = self.resolve_after_for_placement(parent, placement, Some(node))?;
        let (replica, counter, lamport, seed) = self.next_op_meta();
        let order_key = self.allocate_child_key_after(parent, node, after, &seed)?;

        let mut parent_hints = vec![parent];
        parent_hints.extend(old_parent);

        // Keep the node's latest payload findable under its new parent, as a move does. An insert
        // with a payload is that writer itself.
        let mut extra_index_records: Vec<(NodeId, OperationId)> = Vec::new();
        if payload.is_none() && old_parent != Some(parent) && parent != NodeId::TRASH {
            if let Some((_lamport, payload_id)) = self.payload_last_writer(node)? {
                extra_index_records.push((parent, payload_id));
            }
        }

        let op = Operation::insert_with_optional_payload(
            &replica, counter, lamport, parent, node, order_key, payload,
        );
        Ok(PreparedLocalOp {
            op,
            plan: LocalFinalizePlan {
                parent_hints,
                extra_index_records,
                // Placement can be refused. Report the applied edge at commit.
                changes: Vec::new(),
            },
        })
    }

    pub fn local_move(
        &mut self,
        node: NodeId,
        new_parent: NodeId,
        placement: LocalPlacement,
    ) -> Result<(Operation, LocalFinalizePlan)> {
        let prepared = self.prepare_local_move(node, new_parent, placement)?;
        self.commit_prepared_local(prepared)
    }

    pub fn prepare_local_move(
        &mut self,
        node: NodeId,
        new_parent: NodeId,
        placement: LocalPlacement,
    ) -> Result<PreparedLocalOp> {
        let old_parent = self.nodes.parent(node)?;
        let after = self.resolve_after_for_placement(new_parent, placement, Some(node))?;
        let (replica, counter, lamport, seed) = self.next_op_meta();
        let order_key = self.allocate_child_key_after(new_parent, node, after, &seed)?;
        let op = Operation::move_node(&replica, counter, lamport, node, new_parent, order_key);

        let mut parent_hints = vec![new_parent];
        if let Some(parent) = old_parent {
            parent_hints.push(parent);
        }

        let mut extra_index_records: Vec<(NodeId, OperationId)> = Vec::new();
        if old_parent != Some(new_parent) && new_parent != NodeId::TRASH {
            if let Some((_lamport, payload_id)) = self.payload_last_writer(node)? {
                extra_index_records.push((new_parent, payload_id));
            }
        }

        Ok(PreparedLocalOp {
            op,
            plan: LocalFinalizePlan {
                parent_hints,
                extra_index_records,
                // Placement can be refused. Report the applied edge at commit.
                changes: Vec::new(),
            },
        })
    }

    pub fn local_delete(&mut self, node: NodeId) -> Result<(Operation, LocalFinalizePlan)> {
        let prepared = self.prepare_local_delete(node)?;
        // No other operation can intervene between capturing this subtree and applying the delete.
        self.commit_local(prepared, true)
    }

    pub fn prepare_local_delete(&mut self, node: NodeId) -> Result<PreparedLocalOp> {
        let old_parent = self.nodes.parent(node)?;
        let (replica, counter, lamport, _seed) = self.next_op_meta();
        let known_state = Some(self.subtree_version_vector(node)?);
        let op = Operation::delete(&replica, counter, lamport, node, known_state);
        Ok(PreparedLocalOp {
            op,
            plan: LocalFinalizePlan {
                parent_hints: parent_hints_from(old_parent),
                extra_index_records: Vec::new(),
                // Only an actual visibility transition produces a delete.
                changes: Vec::new(),
            },
        })
    }

    pub fn local_payload(
        &mut self,
        node: NodeId,
        payload: Option<Vec<u8>>,
    ) -> Result<(Operation, LocalFinalizePlan)> {
        let prepared = self.prepare_local_payload(node, payload)?;
        self.commit_prepared_local(prepared)
    }

    pub fn prepare_local_payload(
        &mut self,
        node: NodeId,
        payload: Option<Vec<u8>>,
    ) -> Result<PreparedLocalOp> {
        let parent = self.nodes.parent(node)?;
        let payload_after = payload.clone();
        let (replica, counter, lamport, _seed) = self.next_op_meta();
        let op = if let Some(payload) = payload {
            Operation::set_payload(&replica, counter, lamport, node, payload)
        } else {
            Operation::clear_payload(&replica, counter, lamport, node)
        };
        Ok(PreparedLocalOp {
            op,
            plan: LocalFinalizePlan {
                parent_hints: parent_hints_from(parent),
                extra_index_records: Vec::new(),
                changes: vec![MaterializationChange::Payload {
                    node,
                    payload: payload_after,
                    source: None,
                }],
            },
        })
    }

    pub fn commit_prepared_local(
        &mut self,
        prepared: PreparedLocalOp,
    ) -> Result<(Operation, LocalFinalizePlan)> {
        self.commit_local(prepared, false)
    }

    fn commit_local(
        &mut self,
        prepared: PreparedLocalOp,
        immediate_delete: bool,
    ) -> Result<(Operation, LocalFinalizePlan)> {
        let PreparedLocalOp { op, mut plan } = prepared;
        self.version_vector.observe(&self.replica_id, op.meta.id.counter);
        if !self.storage.apply(op.clone())? {
            plan.changes.clear();
            return Ok((op, plan));
        }
        let snapshot = Self::apply_forward(&mut self.nodes, &mut self.payloads, &op)?;
        if matches!(
            op.kind,
            OperationKind::Insert { .. } | OperationKind::Move { .. }
        ) {
            plan.changes =
                direct_materialization_changes(snapshot.parent, &op, &self.nodes, &self.payloads)?;
        }
        let node = op.kind.node();
        let tombstone_changed = if immediate_delete && node != NodeId::ROOT && node != NodeId::TRASH
        {
            // The delete already covers the current subtree. Only propagation remains.
            let mut changed = Vec::new();
            self.propagate_tombstone(node, snapshot.parent, true, |delta| changed.push(delta))?;
            changed.sort_by_key(|delta| delta.node);
            changed
        } else {
            self.refresh_tombstones_after(&op, affected_parents(snapshot.parent, &op.kind))?
        };
        self.op_count += 1;
        self.head = Some(op.clone());
        plan.changes.extend(
            tombstone_changed
                .into_iter()
                .filter_map(|delta| materialization_change_from_tombstone_delta(delta, None)),
        );
        Ok((op, plan))
    }

    pub fn apply_remote(&mut self, op: Operation) -> Result<()> {
        self.apply_remote_batch([op])
    }

    /// Apply a received batch, replaying retained history at most once.
    ///
    /// Persist in arrival order so duplicates retain the same first envelope as `apply_remote`.
    /// Apply newly accepted operations in canonical order, without a history scan when they are
    /// all newer than the current head or only update payloads.
    ///
    /// Like `apply_remote`, this is not an atomic transaction. On error, callers must restore
    /// the complete state or rebuild the replica from storage before continuing.
    pub fn apply_remote_batch(
        &mut self,
        operations: impl IntoIterator<Item = Operation>,
    ) -> Result<()> {
        let operations = operations.into_iter();
        let mut accepted = Vec::with_capacity(operations.size_hint().0);
        for op in operations {
            self.observe_remote(&op);
            if self.storage.apply(op.clone())? {
                accepted.push(op);
            }
        }
        accepted.sort_by(cmp_ops);
        // Payload-only batches commute through their per-node LWW register; they do not
        // require replaying unrelated structural history.
        if accepted.first().is_some_and(|op| !self.is_in_order(op))
            && accepted.iter().any(|op| !matches!(op.kind, OperationKind::Payload { .. }))
        {
            return self.replay_from_storage();
        }
        for op in accepted {
            let snapshot = Self::apply_forward(&mut self.nodes, &mut self.payloads, &op)?;
            self.refresh_tombstones_after(&op, affected_parents(snapshot.parent, &op.kind))?;
            self.op_count += 1;
            if self.is_in_order(&op) {
                self.head = Some(op);
            }
        }
        Ok(())
    }

    fn observe_remote(&mut self, op: &Operation) {
        self.clock.observe(op.meta.lamport);
        self.version_vector.observe(&op.meta.id.replica, op.meta.id.counter);
        if op.meta.id.replica == self.replica_id {
            self.counter = self.counter.max(op.meta.id.counter);
        }
    }

    /// Apply one remote operation and return exact incremental delta when available.
    ///
    /// Returns:
    /// - `Some(delta)` for in-order applies where an exact changed-node set is known,
    /// - `None` for duplicate/not-applied ops or paths that require replay.
    pub fn apply_remote_with_delta(&mut self, op: Operation) -> Result<Option<ApplyDelta>> {
        let mut seq = self.op_count;
        self.apply_remote_with_materialization_seq(op, &mut NoopParentOpIndex, &mut seq)
    }

    /// Apply a remote op and record parent-op index entries for partial sync.
    /// Coalesce the returned raw changes with the rest of the batch before publication.
    /// The materialization sequence advances only on an accepted incremental apply.
    pub fn apply_remote_with_materialization_seq<I: ParentOpIndex>(
        &mut self,
        op: Operation,
        index: &mut I,
        seq: &mut u64,
    ) -> Result<Option<ApplyDelta>> {
        self.observe_remote(&op);
        if !self.storage.apply(op.clone())? {
            return Ok(None);
        }
        if !self.is_in_order(&op) {
            self.replay_from_storage()?;
            return Ok(None);
        }

        *seq = seq.saturating_add(1);
        self.materialize_remote(op, index, *seq).map(Some)
    }

    /// Apply a canonically sorted remote op and return raw changes for batch coalescing.
    ///
    /// This skips storage persistence and out-of-order detection, and is intended for callers
    /// that already reconstructed/rewound state to the correct prefix and now need to replay a
    /// suffix in canonical op-key order.
    pub fn apply_sorted_remote_with_materialization<I: ParentOpIndex>(
        &mut self,
        op: Operation,
        index: &mut I,
        seq: u64,
    ) -> Result<ApplyDelta> {
        self.observe_remote(&op);
        self.materialize_remote(op, index, seq)
    }

    fn materialize_remote<I: ParentOpIndex>(
        &mut self,
        op: Operation,
        index: &mut I,
        seq: u64,
    ) -> Result<ApplyDelta> {
        let snapshot = Self::apply_forward(&mut self.nodes, &mut self.payloads, &op)?;
        self.op_count = seq;
        self.head = Some(op.clone());

        let mut changes =
            direct_materialization_changes(snapshot.parent, &op, &self.nodes, &self.payloads)?;
        let op_node = op.kind.node();
        let parent_after = match &op.kind {
            OperationKind::Insert { parent, .. } => Some(*parent),
            OperationKind::Move { new_parent, .. } => Some(*new_parent),
            _ => None,
        };
        let parents = affected_parents(snapshot.parent, &op.kind);

        for parent in &parents {
            if *parent == NodeId::TRASH {
                continue;
            }
            index.record(*parent, &op.meta.id, seq)?;
        }

        // Ensure the latest payload op for `op_node` is discoverable under its current parent.
        // This supports partial sync subscribers that only track `children(parent)` opRefs.
        if let Some(parent_after) = parent_after {
            if parent_after != NodeId::TRASH && snapshot.parent != Some(parent_after) {
                if let Some((_lamport, payload_id)) = self.payload_last_writer(op_node)? {
                    index.record(parent_after, &payload_id, seq)?;
                }
            }
        }

        let tombstone_changed = self.refresh_tombstones_after(&op, parents)?;
        let source = Some(MaterializationSource::from_op(&op));
        for change in &mut changes {
            attach_source_if_missing(change, source.clone());
        }

        changes.extend(tombstone_changed.into_iter().filter_map(|delta| {
            materialization_change_from_tombstone_delta(delta, source.clone())
        }));

        // Left raw for the caller to coalesce with the rest of its batch.
        Ok(ApplyDelta {
            snapshot: NodeSnapshotExport {
                parent: snapshot.parent,
                order_key: snapshot.order_key,
            },
            changes,
        })
    }

    pub fn finalize_local_with_outcome<I: ParentOpIndex>(
        &mut self,
        op: &Operation,
        index: &mut I,
        head_seq: u64,
        plan: &LocalFinalizePlan,
    ) -> Result<MaterializationOutcome> {
        let seq = head_seq.saturating_add(1);

        let mut seen: HashSet<NodeId> = HashSet::new();
        for parent in &plan.parent_hints {
            if *parent == NodeId::TRASH || !seen.insert(*parent) {
                continue;
            }
            index.record(*parent, &op.meta.id, seq)?;
        }

        for (parent, op_id) in &plan.extra_index_records {
            if *parent == NodeId::TRASH {
                continue;
            }
            index.record(*parent, op_id, seq)?;
        }

        let source = Some(MaterializationSource::from_op(op));
        let mut changes = plan.changes.clone();
        for change in &mut changes {
            attach_source_if_missing(change, source.clone());
        }

        Ok(MaterializationOutcome {
            head_seq: seq,
            changes: coalesce_materialization_changes(changes),
        })
    }

    pub fn finalize_local<I: ParentOpIndex>(
        &mut self,
        op: &Operation,
        index: &mut I,
        head_seq: u64,
        plan: &LocalFinalizePlan,
    ) -> Result<u64> {
        Ok(self.finalize_local_with_outcome(op, index, head_seq, plan)?.head_seq)
    }

    /// Update ancestors first so each descendant can inherit its parent's visibility.
    /// Report only the nodes that changed visibility.
    fn refresh_tombstones_after(
        &mut self,
        op: &Operation,
        parents: Vec<NodeId>,
    ) -> Result<Vec<TombstoneDelta>> {
        let node = op.kind.node();
        let mut top_down = match op.kind {
            // A delete isn't a change to the subtree, so no ancestor can be hidden or shown by it.
            OperationKind::Delete { .. } | OperationKind::Tombstone { .. } => vec![node],
            _ => self.refresh_order(parents.into_iter().chain([node]))?,
        };

        if top_down.is_empty() {
            return Ok(Vec::new());
        }

        // Even when both parents keep their visibility, a placement may cross a hidden edge.
        let placement = matches!(
            op.kind,
            OperationKind::Insert { .. } | OperationKind::Move { .. }
        );
        if placement && !top_down.contains(&node) {
            top_down.push(node);
        }

        // A delete missing a surviving change cannot hide an already visible ancestor.
        let surviving = match op.kind {
            // Use the winner even when the incoming write lost.
            OperationKind::Payload { .. } => self.payloads.last_writer(node)?.map(|(_, id)| {
                let mut vv = VersionVector::new();
                vv.observe(&id.replica, id.counter);
                vv
            }),
            // Only an applied move stamps both parents. A reinsert omits the old parent.
            OperationKind::Move { .. } => {
                let moved = Self::operation_version_vector(op);
                self.nodes.last_change(node)?.is_aware_of(&moved).then_some(moved)
            }
            _ => None,
        };
        let mut changed = Vec::new();
        for candidate in top_down {
            if let Some(change) = &surviving {
                if !(placement && candidate == node)
                    && !self.nodes.tombstone(candidate)?
                    && self
                        .nodes
                        .deleted_at(candidate)?
                        .is_some_and(|delete| !delete.is_aware_of(change))
                {
                    continue;
                }
            }
            self.refresh_tombstone_subtree(candidate, |delta| changed.push(delta))?;
        }

        changed.sort_by_key(|delta| delta.node);
        changed.dedup_by(|left, right| left.node == right.node);
        Ok(changed)
    }

    /// Collect nodes with their own deletes on the affected paths, ancestors first.
    /// Other nodes inherit visibility when their parent changes.
    fn refresh_order(&self, starts: impl Iterator<Item = NodeId>) -> Result<Vec<NodeId>> {
        let mut visited: HashSet<NodeId> = HashSet::new();
        let mut top_down: Vec<NodeId> = Vec::new();
        for start in starts {
            let mut chain = Vec::new();
            let mut current = Some(start);
            while let Some(node) = current {
                if node == NodeId::ROOT || node == NodeId::TRASH || !visited.insert(node) {
                    break;
                }
                let Some((parent, has_deleted_at)) = self.nodes.parent_and_has_deleted_at(node)?
                else {
                    break;
                };
                if has_deleted_at {
                    chain.push(node);
                }
                current = parent;
            }
            top_down.extend(chain.into_iter().rev());
        }
        Ok(top_down)
    }

    /// Refresh the tombstone cache for `node` from its parent's cached value and its own
    /// tombstone, and continue into the children of every node whose value changes.
    fn refresh_tombstone_subtree(
        &mut self,
        node: NodeId,
        record: impl FnMut(TombstoneDelta),
    ) -> Result<()> {
        let parent = self.nodes.parent(node)?;
        let parent_hidden = match parent {
            Some(parent) if parent != NodeId::ROOT && parent != NodeId::TRASH => {
                self.nodes.tombstone(parent)?
            }
            _ => false,
        };
        self.propagate_tombstone(node, parent, parent_hidden, record)
    }

    fn propagate_tombstone(
        &mut self,
        node: NodeId,
        parent: Option<NodeId>,
        hidden: bool,
        mut record: impl FnMut(TombstoneDelta),
    ) -> Result<()> {
        let mut pending = vec![(node, parent, hidden)];
        while let Some((node, parent, parent_hidden)) = pending.pop() {
            let tombstoned = parent_hidden || self.deleted_here(node)?;
            let previous = self.nodes.tombstone(node)?;
            if previous == tombstoned {
                continue;
            }
            self.nodes.set_tombstone(node, tombstoned)?;
            record(TombstoneDelta {
                node,
                parent,
                previous,
                tombstoned,
                payload_after: if tombstoned {
                    None
                } else {
                    self.payloads.payload(node)?
                },
            });
            for child in self.nodes.children(node)? {
                pending.push((child, Some(node), tombstoned));
            }
        }
        Ok(())
    }

    pub fn operations_since(&self, lamport: Lamport) -> Result<Vec<Operation>> {
        self.storage.load_since(lamport)
    }

    pub fn replay_from_storage(&mut self) -> Result<()> {
        self.version_vector = VersionVector::new();
        self.nodes.reset()?;
        self.payloads.reset()?;
        self.head = None;
        self.op_count = 0;

        let storage = &self.storage;
        let nodes = &mut self.nodes;
        let payloads = &mut self.payloads;
        let clock = &mut self.clock;
        let version_vector = &mut self.version_vector;

        let mut seq: u64 = 0;
        let mut head: Option<Operation> = None;
        let mut deleted = HashSet::new();
        storage.scan_since(0, &mut |op| {
            clock.observe(op.meta.lamport);
            version_vector.observe(&op.meta.id.replica, op.meta.id.counter);
            Self::apply_forward(nodes, payloads, &op)?;
            if matches!(
                op.kind,
                OperationKind::Delete { .. } | OperationKind::Tombstone { .. }
            ) {
                deleted.insert(op.kind.node());
            }
            seq += 1;
            head = Some(op);
            Ok(())
        })?;

        // The reset starts every row visible. Only deletes can hide a subtree, and
        // their effect depends on its final structure and winning payload writers.
        for node in self.refresh_order(deleted.into_iter())? {
            self.refresh_tombstone_subtree(node, drop)?;
        }

        self.head = head;
        self.op_count = seq;
        self.counter = self.counter.max(self.version_vector.get(&self.replica_id));
        Ok(())
    }

    pub fn children(&self, parent: NodeId) -> Result<Vec<NodeId>> {
        self.filtered_children(parent, false)
    }

    // An edit under a hidden parent can restore it. Preserve its children's order
    // while still excluding children deleted in their own right.
    fn placement_children(&self, parent: NodeId) -> Result<Vec<NodeId>> {
        self.filtered_children(parent, true)
    }

    fn filtered_children(&self, parent: NodeId, for_placement: bool) -> Result<Vec<NodeId>> {
        if !self.nodes.exists(parent)? {
            return Ok(Vec::new());
        }
        let parent_hidden = self.nodes.tombstone(parent)?;
        if parent_hidden && !for_placement {
            return Ok(Vec::new());
        }
        let children = self.nodes.children(parent)?;
        let mut filtered = Vec::with_capacity(children.len());
        for child_id in children {
            // Only a hidden parent makes the inherited flag ambiguous.
            let hidden = if parent_hidden {
                self.deleted_here(child_id)?
            } else {
                self.nodes.tombstone(child_id)?
            };
            if !hidden {
                filtered.push(child_id);
            }
        }
        Ok(filtered)
    }

    pub fn parent(&self, node: NodeId) -> Result<Option<NodeId>> {
        if !self.nodes.exists(node)? {
            return Ok(None);
        }
        if self.nodes.tombstone(node)? {
            return Ok(Some(NodeId::TRASH));
        }
        Ok(self.nodes.parent(node)?.filter(|&p| p != NodeId::TRASH))
    }

    /// The stored payload, retained even while the node is hidden.
    pub fn payload(&self, node: NodeId) -> Result<Option<Vec<u8>>> {
        self.payloads.payload(node)
    }

    pub fn payload_last_writer(&self, node: NodeId) -> Result<Option<(Lamport, OperationId)>> {
        self.payloads.last_writer(node)
    }

    /// Whether this node is hidden by a deletion of itself or an ancestor.
    pub fn is_tombstoned(&self, node: NodeId) -> Result<bool> {
        Ok(self.nodes.exists(node)? && self.nodes.tombstone(node)?)
    }

    fn deleted_here(&self, node: NodeId) -> Result<bool> {
        let Some(deleted_vv) = self.nodes.deleted_at(node)? else {
            return Ok(false);
        };
        // If the delete missed a structural change here, it cannot cover the subtree.
        if !deleted_vv.is_aware_of(&self.nodes.last_change(node)?) {
            return Ok(false);
        }
        let subtree_vv = self.subtree_version_vector(node)?;
        Ok(deleted_vv.is_aware_of(&subtree_vv))
    }

    pub fn lamport(&self) -> Lamport {
        self.clock.now()
    }

    pub fn nodes(&self) -> Result<Vec<(NodeId, Option<NodeId>)>> {
        let mut pairs = Vec::new();
        for id in self.nodes.all_nodes()? {
            if id == NodeId::TRASH || id == NodeId::ROOT || self.nodes.tombstone(id)? {
                continue;
            }
            pairs.push((id, self.nodes.parent(id)?));
        }
        pairs.sort_by_key(|(id, _)| id.0);
        Ok(pairs)
    }

    /// Return the operations that contribute to the subtree's current effective state.
    ///
    /// Structural history is gap-aware, while payload history contributes only each node's
    /// current LWW writer. Superseded payload writes do not represent surviving content and
    /// therefore cannot veto a defensive deletion.
    pub fn subtree_version_vector(&self, node: NodeId) -> Result<VersionVector> {
        let mut subtree_vv = VersionVector::new();
        let mut pending = vec![node];
        let mut visited = HashSet::new();

        while let Some(current) = pending.pop() {
            if !visited.insert(current) || !self.nodes.exists(current)? {
                continue;
            }

            subtree_vv.merge(&self.nodes.last_change(current)?);
            if let Some((_, writer)) = self.payloads.last_writer(current)? {
                subtree_vv.observe(&writer.replica, writer.counter);
            }
            pending.extend(self.nodes.children(current)?);
        }

        Ok(subtree_vv)
    }

    pub fn export_nodes(&self) -> Result<Vec<NodeExport>> {
        let mut nodes = Vec::new();
        for node in self.nodes.all_nodes()? {
            nodes.push(NodeExport {
                node,
                parent: self.nodes.parent(node)?,
                children: self.nodes.children(node)?,
                last_change: self.nodes.last_change(node)?,
                deleted_at: self.nodes.deleted_at(node)?,
            });
        }
        Ok(nodes)
    }

    pub fn head_op(&self) -> Option<&Operation> {
        self.head.as_ref()
    }

    pub(crate) fn node_store(&self) -> &N {
        &self.nodes
    }

    pub(crate) fn node_store_mut(&mut self) -> &mut N {
        &mut self.nodes
    }

    fn seed(replica: &ReplicaId, counter: u64) -> Vec<u8> {
        let mut out = Vec::with_capacity(replica.as_bytes().len() + 8);
        out.extend_from_slice(replica.as_bytes());
        out.extend_from_slice(&counter.to_be_bytes());
        out
    }

    fn allocate_child_key_after(
        &self,
        parent: NodeId,
        node: NodeId,
        after: Option<NodeId>,
        seed: &[u8],
    ) -> Result<Vec<u8>> {
        if parent == NodeId::TRASH {
            return Ok(Vec::new());
        }

        let mut children = self.placement_children(parent)?;
        children.retain(|child| *child != node);

        let (left, right) = if let Some(after) = after {
            let idx = children.iter().position(|c| *c == after).ok_or_else(|| {
                Error::InvalidOperation("after node is not a child of parent".into())
            })?;
            let left = self.nodes.order_key(after)?;
            let right = if idx + 1 < children.len() {
                self.nodes.order_key(children[idx + 1])?
            } else {
                None
            };
            (left, right)
        } else {
            let right = if let Some(first) = children.first().copied() {
                self.nodes.order_key(first)?
            } else {
                None
            };
            (None, right)
        };

        crate::order_key::allocate_between(left.as_deref(), right.as_deref(), seed)
    }

    fn next_counter(&mut self) -> u64 {
        self.counter += 1;
        self.counter
    }
}

impl<S, C, N, P> TreeCrdt<S, C, N, P>
where
    S: Storage,
    C: Clock,
    N: NodeStore,
    P: PayloadStore,
{
    pub fn is_known(&self, node: NodeId) -> Result<bool> {
        self.nodes.exists(node)
    }

    fn apply_forward(nodes: &mut N, payloads: &mut P, op: &Operation) -> Result<NodeSnapshot> {
        let snapshot = Self::snapshot(nodes, op)?;
        match &op.kind {
            OperationKind::Insert {
                parent,
                node,
                order_key,
                payload,
            } => {
                Self::apply_insert(nodes, op, *parent, *node, order_key.clone())?;
                if payload.is_some() {
                    Self::apply_payload(nodes, payloads, op, *node, payload.as_deref())?;
                }
            }
            OperationKind::Move {
                node,
                new_parent,
                order_key,
            } => Self::apply_move(nodes, op, *node, *new_parent, order_key.clone())?,
            OperationKind::Delete { node } => Self::apply_delete(nodes, op, *node)?,
            OperationKind::Tombstone { node } => Self::apply_delete(nodes, op, *node)?,
            OperationKind::Payload { node, payload } => {
                Self::apply_payload(nodes, payloads, op, *node, payload.as_deref())?
            }
        }
        Ok(snapshot)
    }

    fn snapshot(nodes: &mut N, op: &Operation) -> Result<NodeSnapshot> {
        let node_id = match &op.kind {
            OperationKind::Insert { node, .. }
            | OperationKind::Move { node, .. }
            | OperationKind::Delete { node }
            | OperationKind::Tombstone { node }
            | OperationKind::Payload { node, .. } => *node,
        };
        nodes.ensure_node(node_id)?;
        let parent = nodes.parent(node_id)?;
        let order_key = nodes.order_key(node_id)?;
        Ok(NodeSnapshot { parent, order_key })
    }

    fn apply_insert(
        nodes: &mut N,
        op: &Operation,
        parent: NodeId,
        node: NodeId,
        order_key: Vec<u8>,
    ) -> Result<()> {
        if parent == node || Self::introduces_cycle(nodes, node, parent)? {
            return Ok(());
        }
        nodes.ensure_node(parent)?;
        nodes.ensure_node(node)?;
        nodes.detach(node)?;
        nodes.attach(node, parent, order_key)?;
        Self::update_structural_last_change(nodes, op, node)?;
        Self::update_structural_last_change(nodes, op, parent)?;
        Ok(())
    }

    fn apply_move(
        nodes: &mut N,
        op: &Operation,
        node: NodeId,
        new_parent: NodeId,
        order_key: Vec<u8>,
    ) -> Result<()> {
        if node == NodeId::ROOT {
            return Ok(());
        }
        nodes.ensure_node(node)?;
        nodes.ensure_node(new_parent)?;
        if new_parent != NodeId::TRASH
            && (Self::introduces_cycle(nodes, node, new_parent)? || node == new_parent)
        {
            return Ok(());
        }

        let old_parent = nodes.parent(node)?;

        nodes.detach(node)?;
        nodes.attach(node, new_parent, order_key)?;

        Self::update_structural_last_change(nodes, op, node)?;
        if let Some(old_p) = old_parent {
            if old_p != NodeId::TRASH {
                Self::update_structural_last_change(nodes, op, old_p)?;
            }
        }
        if new_parent != NodeId::TRASH {
            Self::update_structural_last_change(nodes, op, new_parent)?;
        }
        Ok(())
    }

    fn apply_delete(nodes: &mut N, op: &Operation, node: NodeId) -> Result<()> {
        if node == NodeId::ROOT || node == NodeId::TRASH {
            return Ok(());
        }

        nodes.ensure_node(node)?;

        let mut delete_vv = Self::operation_version_vector(op);
        if let Some(known_state) = &op.meta.known_state {
            delete_vv.merge(known_state);
        }

        nodes.merge_deleted_at(node, &delete_vv)?;
        Ok(())
    }

    fn apply_payload(
        nodes: &mut N,
        payloads: &mut P,
        op: &Operation,
        node: NodeId,
        payload: Option<&[u8]>,
    ) -> Result<()> {
        nodes.ensure_node(node)?;

        if let Some((lamport, id)) = payloads.last_writer(node)? {
            if cmp_op_key(
                op.meta.lamport,
                op.meta.id.replica.as_bytes(),
                op.meta.id.counter,
                lamport,
                id.replica.as_bytes(),
                id.counter,
            ) != std::cmp::Ordering::Greater
            {
                return Ok(());
            }
        }

        payloads.set_payload(
            node,
            payload.map(|bytes| bytes.to_vec()),
            (op.meta.lamport, op.meta.id.clone()),
        )?;
        Ok(())
    }

    fn operation_version_vector(op: &Operation) -> VersionVector {
        let mut vv = VersionVector::new();
        vv.observe(&op.meta.id.replica, op.meta.id.counter);
        vv
    }

    fn update_structural_last_change(nodes: &mut N, op: &Operation, node: NodeId) -> Result<()> {
        nodes.merge_last_change(node, &Self::operation_version_vector(op))
    }

    fn introduces_cycle(nodes: &N, node: NodeId, potential_parent: NodeId) -> Result<bool> {
        if potential_parent == NodeId::TRASH || potential_parent == NodeId::ROOT {
            return Ok(false);
        }
        let mut current = Some(potential_parent);
        while let Some(n) = current {
            if n == node {
                return Ok(true);
            }
            if n == NodeId::TRASH || n == NodeId::ROOT {
                return Ok(false);
            }
            current = nodes.parent(n)?;
        }
        Ok(false)
    }
}
