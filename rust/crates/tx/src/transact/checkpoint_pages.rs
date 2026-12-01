use super::{Guard, Op, StoredReceipt, Transact, TransactState, Version, checkpoint_input, validate_key};
use rtdb_index::branches::{BranchCut, BranchIndex, CheckpointHistory};
use rtdb_types::{Anomaly, EntityId, Result, TableRef, Timestamp, rtdb_v1::{Basis, Branch, MAIN_BRANCH}};
use std::collections::BTreeSet;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum CheckpointKey {
    Receipt(Option<[u8; 32]>, Vec<u8>),
    Entity(Branch, TableRef, EntityId),
    Time(u64),
}

#[derive(Clone, Serialize, Deserialize)]
pub enum CheckpointValue {
    Receipt(CheckpointReceipt),
    Entity(CheckpointHistory),
    Time(Timestamp),
}

#[derive(Clone, Serialize, Deserialize)]
pub struct CheckpointReceipt(StoredReceipt);

impl CheckpointReceipt {
    pub fn matches_key(&self, namespace: Option<[u8; 32]>, key: &[u8]) -> bool {
        self.0.receipt_namespace == namespace && self.0.receipt.key == key
    }

    pub fn rebase(&mut self, incarnation: [u8; 16]) {
        self.0.receipt.basis = Basis::new(incarnation, self.0.receipt.basis.position());
    }
}

impl Transact {
    pub fn checkpoint_point_keys(&self, index: &BranchIndex) -> Option<BTreeSet<CheckpointKey>> {
        if self.window.before.is_some() || self.custody_request_digest.is_some()
            || index.tables(index.head().basis).any(|(_, table)| {
                !table.constraints.is_empty() || !table.grouped_constraints.is_empty() || table.visibility.is_some()
            })
        {
            return None;
        }
        let exists = |table: &TableRef| index.definition(table, index.head().basis)
            .is_some_and(|definition| !definition.dropped);
        let mut keys = BTreeSet::new();
        for guard in self.guards.iter().chain(&self.requires) {
            let Guard::Version { branch, table, id, expect, .. } = guard else { return None; };
            if branch != MAIN_BRANCH || !exists(table) { return None; }
            keys.insert(CheckpointKey::Entity(branch.clone(), table.clone(), id.clone()));
            if let Version::Written(basis) = expect
                && basis.incarnation() == index.head().basis.incarnation()
                && basis.position() <= index.head().basis.position()
            {
                keys.insert(CheckpointKey::Time(basis.position()));
            }
        }
        for op in self.ops.iter().chain(&self.otherwise) {
            match op {
                Op::Put { branch, table, rows, if_absent } if branch == MAIN_BRANCH && exists(table)
                    && rows.iter().all(|row| row.custody_group.is_none()
                        && row.custody_payload.is_none() && row.protected_columns.is_empty()) =>
                {
                    if *if_absent {
                        keys.extend(rows.iter().map(|row| CheckpointKey::Entity(branch.clone(), table.clone(), row.id.clone())));
                    }
                }
                Op::Delete { branch, table, .. } if branch == MAIN_BRANCH && exists(table) => {}
                _ => return None,
            }
        }
        Some(keys)
    }
}

impl TransactState {
    pub fn split_checkpoint(
        &self, index: &BranchIndex,
        mut emit: impl FnMut(CheckpointKey, CheckpointValue) -> Result<()>,
    ) -> Result<Vec<u8>> {
        if self.pending.is_some() { return Err(super::pending_error()); }
        let (version, receipts) = self.checkpoint_receipts(index);
        for receipt in receipts {
            emit(
                CheckpointKey::Receipt(receipt.receipt_namespace, receipt.receipt.key.clone()),
                CheckpointValue::Receipt(CheckpointReceipt(receipt.into_owned())),
            )?;
        }
        let emit = std::cell::RefCell::new(emit);
        let shell = index.split_checkpoint(
            |branch, table, id, history| emit.borrow_mut()(
                CheckpointKey::Entity(branch.clone(), table.clone(), id.clone()), CheckpointValue::Entity(history),
            ),
            |position, time| emit.borrow_mut()(CheckpointKey::Time(position), CheckpointValue::Time(time)),
        )?;
        let mut bytes = Vec::new();
        ciborium::into_writer(&(version, shell), &mut bytes).map_err(invalid)?;
        Ok(bytes)
    }

    pub fn restore_paged_checkpoint(
        header: &[u8], entries: impl IntoIterator<Item = Result<(CheckpointKey, CheckpointValue)>>,
        cut: BranchCut, assemble: impl FnOnce(BranchIndex) -> Result<BranchIndex>,
    ) -> Result<Self> {
        let (version, mut index): (u8, BranchIndex) = decode_cbor(header)?;
        let mut receipts = Vec::new();
        for entry in entries {
            match entry? {
                (CheckpointKey::Receipt(namespace, key), CheckpointValue::Receipt(receipt))
                    if receipt.0.receipt_namespace == namespace && receipt.0.receipt.key == key =>
                {
                    receipts.push(receipt.0);
                }
                (CheckpointKey::Entity(branch, table, id), CheckpointValue::Entity(history)) =>
                    index.restore_checkpoint_history(&branch, table, id, history)?,
                (CheckpointKey::Time(position), CheckpointValue::Time(time)) =>
                    index.restore_checkpoint_time(position, time)?,
                _ => return Err(invalid("Checkpoint key and value differ")),
            }
        }
        Self::from_checkpoint(version, assemble(index)?, receipts, cut)
    }

    pub fn checkpoint_receipt(&self, namespace: Option<[u8; 32]>, key: &[u8]) -> Result<Option<CheckpointReceipt>> {
        validate_key(key)?;
        Ok(self.receipts.get(&namespace).and_then(|receipts| receipts.get(key)).cloned().map(CheckpointReceipt))
    }

    pub fn for_point_decision(index: BranchIndex, receipt: Option<CheckpointReceipt>) -> Self {
        let mut state = Self::new(index.head().basis.incarnation());
        state.index = index;
        if let Some(CheckpointReceipt(receipt)) = receipt {
            state.receipts.entry(receipt.receipt_namespace).or_default().insert(receipt.receipt.key.clone(), receipt);
        }
        state
    }
}

pub fn decode_cbor<T: serde::de::DeserializeOwned>(mut input: &[u8]) -> Result<T> {
    let decoded = ciborium::from_reader(&mut input)
        .map_err(invalid)?;
    if !checkpoint_input::consumed(input.len()) {
        return Err(invalid("Trailing bytes in transaction checkpoint"));
    }
    Ok(decoded)
}

fn invalid(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::fault("rtdb/transaction-checkpoint", error.to_string())
}
