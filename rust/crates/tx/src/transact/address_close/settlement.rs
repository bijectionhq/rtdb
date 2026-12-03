use rtdb_index::branches::{
    BranchIndex, BranchView,
    store::{
        Projection, StoreRead, StoreStamp, StoreWrite,
        closure_fence::{PendingClosure, closure_ready_from_key},
    },
};
use rtdb_types::{
    Anomaly, Result,
    rtdb_v1::{At, Basis, Layer, MAIN_BRANCH},
};
use serde::{Deserialize, Serialize};

use super::super::{Guard, KeyRange, StoreAppend};
use super::{
    ClosureRoute, EpochCloseRetirementRequest, FactCloseRetirementRequest, OriginalEpochClose,
    OriginalFactClose, append_position,
};

const SETTLEMENT: &[u8] = b"\x00\x04hostowned.closure-settlement.v1\0\x01";

/// A report by the fenced Kernel writer. It asserts that the mounted,
/// signed derivative census admitted the complete rebuilt cohort. RTDB
/// reauthenticates the Original custody fence and native roster independently.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::transact) struct Settlement {
    close: Close,
    native_commitment: [u8; 32],
    inventory_commitment: [u8; 32],
    disposition_commitment: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Close {
    Epoch(EpochCloseRetirementRequest),
    Fact(FactCloseRetirementRequest),
}

impl Close {
    fn position(&self) -> ([u8; 16], StoreStamp, u64) {
        match self {
            Self::Epoch(close) => (
                close.original,
                StoreStamp {
                    micros: close.close_micros,
                    version: close.close_version,
                },
                close.close_ordinal,
            ),
            Self::Fact(close) => (
                close.original,
                StoreStamp {
                    micros: close.first_micros,
                    version: close.first_version,
                },
                close.first_ordinal,
            ),
        }
    }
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
        let (original, stamp, ordinal) = self.close.position();
        let mut key = [SETTLEMENT, &original].concat();
        append_position(&mut key, stamp, ordinal);
        key
    }

    pub(in crate::transact) fn admit(
        write: &StoreWrite,
        original: [u8; 16],
        guards: &[Guard],
    ) -> Result<Self> {
        let bytes = write
            .value
            .as_deref()
            .filter(|bytes| bytes.len() <= 2048)
            .ok_or_else(invalid)?;
        let settlement: Self = serde_json::from_slice(bytes).map_err(|_| invalid())?;
        let (named_original, stamp, ordinal) = settlement.close.position();
        let key = settlement.key();
        let range = KeyRange {
            start: key.clone(),
            end: Some([key.as_slice(), &[0]].concat()),
        };
        if key != write.key || original != named_original || stamp.version == 0 || ordinal < super::ADDRESS_CLOSE_ORDINAL_BASE
            || write.key_stamp.is_some() || write.value_stamp.is_some()
            || [settlement.native_commitment, settlement.inventory_commitment, settlement.disposition_commitment].contains(&[0; 32])
            || !guards.iter().any(|guard| matches!(guard, Guard::Unwritten { range: watched, since }
                if watched == &range && since.incarnation() == original && since.position() >= stamp.version))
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
        let (original, stamp, ordinal) = self.close.position();
        let (partition, coverage) = match &self.close {
            Close::Epoch(close) => {
                let mut close = close.clone();
                let source = close.source;
                let observed_at = close.at;
                close.at = head.basis.position();
                let close = OriginalEpochClose::authenticate(index, close)?.ok_or_else(unready)?;
                (
                    own_partition(source, close.routes())?,
                    close.native_coverage_at(index, observed_at)?,
                )
            }
            Close::Fact(close) => {
                let mut close = close.clone();
                let source = close.source;
                let observed_at = close.at;
                close.at = head.basis.position();
                let close = OriginalFactClose::authenticate(index, close)?.ok_or_else(unready)?;
                (
                    own_partition(source, close.routes())?,
                    close.native_coverage_at(index, observed_at)?,
                )
            }
        };
        if !coverage.is_some_and(|coverage| coverage.commitment == self.native_commitment) {
            return Err(unready());
        }
        let required = Basis::new(original, stamp.version);
        retire(
            &prior,
            PendingClosure {
                partition,
                required,
                stamp,
                ordinal,
            },
        )
    }
}

fn own_partition(source: ClosureRoute, routes: &[ClosureRoute]) -> Result<[u8; 16]> {
    // The full-roster terminal can only release a fence in one timing
    // domain. Multiple places need independently complete dispositions.
    if routes
        .iter()
        .any(|route| route.partition != source.partition)
    {
        return Err(unready());
    }
    Ok(source.partition)
}

#[test]
fn one_timing_domain_cannot_wait_on_another_partitions_full_roster() {
    let source = ClosureRoute {
        partition: [1; 16],
        world: [0; 16],
        relation: [2; 16],
    };
    let local = ClosureRoute {
        relation: [3; 16],
        ..source
    };
    let remote = ClosureRoute {
        partition: [4; 16],
        ..local
    };
    assert_eq!(
        own_partition(source, &[source, local]).unwrap(),
        source.partition
    );
    assert!(own_partition(source, &[source, local, remote]).is_err());
}

fn retire(
    prior: &BranchView<'_>,
    pending: PendingClosure,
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
        (closure_ready_from_key(pending.partition), Some(Vec::new())),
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
