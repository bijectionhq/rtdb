//! Rebuild a fenced Mark-only Xact from the complete V9′ reports (R87 X.21).

use std::collections::BTreeMap;

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::XactOutcome;
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use super::{held::UnsettledHold, take::HolderSlots};

/// A decision read on the original coordinator's lineage.
/// Absence requires an untruncated read after the original epoch is fenced.
pub(crate) enum FencedDecision {
    Retained { digest: [u8; 32], outcome: XactOutcome },
    Absent,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FencedRecovery {
    Retained { digest: [u8; 32], outcome: XactOutcome },
    NeverHeld,
    WriteVoid { digest: [u8; 32], holders: BTreeMap<ShardId, HolderSlots> },
}

/// A complete round reports the holders after every in-flight append is settled.
/// Home's Mark identifies the transaction but supplies no digest or slots.
pub(crate) fn recover_fenced_xact(
    v: Version,
    coordinator: ShardId,
    fenced_epoch: u64,
    decision: FencedDecision,
    reports: BTreeMap<ShardId, UnsettledHold>,
) -> Result<FencedRecovery> {
    let mut digest = match decision {
        FencedDecision::Retained { digest, .. } => Some(digest),
        FencedDecision::Absent => None,
    };
    let mut holders = BTreeMap::new();
    for (holder, held) in reports {
        if holder == coordinator || (held.v, held.coordinator, held.coordinator_epoch) != (v, coordinator, fenced_epoch) {
            return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                "A reported Held does not belong to this fenced Xact"));
        }
        let expected = digest.get_or_insert(held.transaction);
        if *expected != held.transaction {
            return Err(Anomaly::from_code(crate::errors::XACT_DIGEST_MISMATCH,
                "The durable reports disagree on the fenced Xact's transaction digest"));
        }
        holders.insert(holder, held.slots);
    }
    Ok(match (decision, digest) {
        (FencedDecision::Retained { digest, outcome }, _) => FencedRecovery::Retained { digest, outcome },
        (FencedDecision::Absent, Some(digest)) => FencedRecovery::WriteVoid { digest, holders },
        (FencedDecision::Absent, None) => FencedRecovery::NeverHeld,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const V: Version = Version(12);
    const COORDINATOR: ShardId = ShardId(1);
    const EPOCH: u64 = 3;

    fn held(digest: [u8; 32], h: u64, terminal: u64) -> UnsettledHold {
        UnsettledHold {
            v: V,
            coordinator: COORDINATOR,
            coordinator_epoch: EPOCH,
            transaction: digest,
            slots: HolderSlots { held_at: Version(h), terminal_at: Version(terminal) },
            terminal_time: rtdb_value::timestamp::Timestamp(207),
        }
    }

    #[test]
    fn recover_fenced_xact_discharges_a_mark_after_a_complete_round_without_a_held() {
        let recovered = recover_fenced_xact(V, COORDINATOR, EPOCH, FencedDecision::Absent, BTreeMap::new()).unwrap();
        assert_eq!(recovered, FencedRecovery::NeverHeld);
    }

    #[test]
    fn recover_fenced_xact_uses_the_durable_holder_digest_and_lists_every_reported_slot() {
        for digest in [[11; 32], [0; 32]] {
            let home = held(digest, 9, 15);
            let owner = held(digest, 10, 16);
            let reports = BTreeMap::from([(ShardId::HOME, home), (ShardId(2), owner)]);
            let recovered = recover_fenced_xact(V, COORDINATOR, EPOCH, FencedDecision::Absent, reports).unwrap();
            assert_eq!(recovered, FencedRecovery::WriteVoid {
                digest, holders: BTreeMap::from([(ShardId::HOME, home.slots), (ShardId(2), owner.slots)]),
            });
        }
    }

    #[test]
    fn recover_fenced_xact_refuses_disagreement_between_holds_or_with_the_decision() {
        let home = held([11; 32], 9, 15);
        let other = held([22; 32], 10, 16);
        let reports = BTreeMap::from([(ShardId::HOME, home), (ShardId(2), other)]);
        let result = recover_fenced_xact(V, COORDINATOR, EPOCH, FencedDecision::Absent, reports);
        assert_eq!(result.unwrap_err().code, crate::errors::XACT_DIGEST_MISMATCH);

        let retained = FencedDecision::Retained { digest: other.transaction, outcome: XactOutcome::Commit };
        let result = recover_fenced_xact(V, COORDINATOR, EPOCH, retained, BTreeMap::from([(ShardId::HOME, home)]));
        assert_eq!(result.unwrap_err().code, crate::errors::XACT_DIGEST_MISMATCH);
    }

    #[test]
    fn recover_fenced_xact_uses_a_decision_even_if_no_holder_reports_a_held() {
        for outcome in [XactOutcome::Commit, XactOutcome::Refuse, XactOutcome::Void] {
            let retained = FencedDecision::Retained { digest: [11; 32], outcome };
            let result = recover_fenced_xact(V, COORDINATOR, EPOCH, retained, BTreeMap::new()).unwrap();
            assert_eq!(result, FencedRecovery::Retained { digest: [11; 32], outcome });
        }
    }
}
