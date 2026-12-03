use rtdb_index::branches::{
    BranchIndex, BranchView,
    store::{
        Projection, StoreRead, StoreWrite,
        closure_fence::{PendingClosure, closure_ready_from_key, survivor_selection_key},
    },
};
use rtdb_types::{
    Anomaly, Result,
    rtdb_v1::{At, Basis, Layer, MAIN_BRANCH},
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::super::{Guard, KeyRange, StoreAppend};
use super::{EpochPredecessorRoster, OriginalClosureRequest, append_position};

mod admission;

const SETTLEMENT: &[u8] = b"\x00\x04hostowned.closure-settlement.v2\0\x01";

/// A report by the fenced Kernel writer. It asserts that the mounted,
/// signed derivative census admitted the complete rebuilt cohort. RTDB
/// reauthenticates the Original custody fence and native roster independently.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::transact) struct Settlement {
    close: OriginalClosureRequest,
    partition: [u8; 16],
    native_commitment: [u8; 32],
    predecessors: EpochPredecessorRoster,
    inventory_commitment: [u8; 32],
    disposition_commitment: [u8; 32],
    presenter: Option<Presentation>,
    #[serde(default)]
    selection_version: u8,
    #[serde(skip)]
    report_sha256: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Presentation {
    written: [u8; Basis::WIDTH],
    store_generation: u64,
}

pub(in crate::transact) fn is_settlement_key(key: &[u8]) -> bool {
    key.starts_with(SETTLEMENT)
}

pub(in crate::transact) fn has_settlement(append: &StoreAppend) -> bool {
    append
        .writes
        .iter()
        .chain(append.alternative.iter().flat_map(|denial| &denial.writes))
        .any(|write| is_settlement_key(&write.key))
}

impl Settlement {
    fn key(&self) -> Vec<u8> {
        let original = self.close.original();
        let (stamp, ordinal) = self.close.position();
        let mut key = [SETTLEMENT, &original].concat();
        append_position(&mut key, stamp, ordinal);
        key.extend_from_slice(&self.partition);
        key
    }

    pub(in crate::transact) fn admit(
        write: &StoreWrite,
        original: [u8; 16],
        guards: &[Guard],
        replaying: bool,
    ) -> Result<Self> {
        let bytes = write
            .value
            .as_deref()
            .filter(|bytes| bytes.len() <= 2048)
            .ok_or_else(invalid)?;
        let mut settlement: Self = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        settlement.report_sha256 = Sha256::digest(bytes).into();
        let named_original = settlement.close.original();
        let (stamp, ordinal) = settlement.close.position();
        let key = settlement.key();
        let range = KeyRange {
            start: key.clone(),
            end: Some([key.as_slice(), &[0]].concat()),
        };
        let observed_at = settlement.close.checked_at();
        let guard_at = if let Some(presenter) = &settlement.presenter {
            let written = Basis::from_bytes(&presenter.written).map_err(|_| invalid())?;
            if !admission::admits_presentation(written.incarnation() == original,
                written.position(), presenter.store_generation, stamp.version, observed_at) {
                return Err(invalid());
            }
            observed_at
        } else if replaying {
            stamp.version
        } else {
            return Err(invalid());
        };
        if key != write.key || original != named_original || stamp.version == 0 || ordinal < super::ADDRESS_CLOSE_ORDINAL_BASE
            || !admission::admits_selection_format(settlement.selection_version, replaying)
            || write.key_stamp.is_some() || write.value_stamp.is_some()
            || [settlement.native_commitment, settlement.inventory_commitment, settlement.disposition_commitment].contains(&[0; 32])
            || !guards.iter().any(|guard| matches!(guard, Guard::Unwritten { range: watched, since }
                if watched == &range && since.incarnation() == original
                    && (since.position() == guard_at || (settlement.presenter.is_none() && since.position() > guard_at))))
        {
            return Err(invalid());
        }
        Ok(settlement)
    }

    pub(in crate::transact) fn stage(
        &self,
        index: &BranchIndex,
    ) -> Result<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
        let head = index.head();
        let prior = index.view(
            MAIN_BRANCH,
            At::Exactly(head.basis),
            Layer::Merged,
            head.system_time,
        )?;
        if prior.store_value(&self.key())?.is_some() {
            return Err(invalid());
        }
        let original = self.close.original();
        let (stamp, ordinal) = self.close.position();
        if let Some(presenter) = &self.presenter {
            let observed = index.store_writer_claim_at(self.close.checked_at()).map(|writer| writer.generation);
            let deciding = index.store_writer_claim_at(head.basis.position()).map(|writer| writer.generation);
            if !admission::retains_observed_writer(presenter.store_generation, observed, deciding) {
                return Err(unready());
            }
        }
        let roster = self
            .close
            .native_readiness(index, self.close.checked_at(), self.partition)?
            .ok_or_else(unready)?;
        if roster.coverage.commitment != self.native_commitment || roster.coverage.predecessors != self.predecessors {
            return Err(unready());
        }
        let required = Basis::new(original, stamp.version);
        let pending = PendingClosure { partition: self.partition, required, stamp, ordinal };
        let selection = (self.selection_version == 1)
            .then(|| survivor_selection_key(original, stamp, ordinal, self.partition));
        let mut writes = retire(&prior, pending, selection.as_deref())?;
        if let Some(selection) = selection {
            if prior.store_value(&selection)?.is_some() {
                return Err(invalid());
            }
            let observation = self.close.checked_at().to_be_bytes();
            writes.push((selection, Some([observation.as_slice(), &self.report_sha256].concat())));
        }
        Ok(writes)
    }
}

fn retire(
    prior: &BranchView<'_>,
    pending: PendingClosure,
    selection: Option<&[u8]>,
) -> Result<Vec<(Vec<u8>, Option<Vec<u8>>)>> {
    let (key, value) = pending.bytes();
    let range = KeyRange {
        start: key.clone(),
        end: Some([key.as_slice(), &[0]].concat()),
    };
    let point = prior.store_page(&StoreRead {
        range,
        after: None,
        reverse: false,
        limit: 1,
        projection: Projection::Values,
        filter: None,
    })?;
    if point.resume.is_some()
        || !point.entries.first().is_some_and(|entry| {
            entry.written == pending.required
                && entry.key == key
                && entry.value.as_deref() == Some(value.as_slice())
        })
    {
        return Err(unready());
    }
    Ok(vec![
        (key, None),
        (closure_ready_from_key(pending.partition), Some(selection.unwrap_or_default().to_vec())),
    ])
}

fn invalid() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.store/closure-settlement",
        "A closure settlement needs its exact Original close and guarded receipt point",
    )
}

fn unready() -> Anomaly {
    Anomaly::incorrect(
        "rtdb.store/closure-settlement-unready",
        "The Original closure does not have the stated readiness evidence",
    )
}
