//! The longest value of each service state, for the tests that hold an annex body to [`rtdb_log::head_annex::CONTROL_ROOM`].

use rtdb_history::attachment::due::{DuePurpose, DueSet};

use super::*;

/// The epoch of the writer that a Resume seats. A Resume leaves one number above it, for the head that completes it.
const SUCCESSOR: u64 = u64::MAX - 1;

/// The longest principal is the one of an operator: the longest cell name and the longest operator name.
fn principal() -> String { format!("operator.{}.{}", "c".repeat(63), "o".repeat(64)) }

/// A retry key has at most 64 bytes, and a receipt names it in hex.
pub fn receipt_key() -> ReceiptKey {
    ReceiptKey { issued_at_millis: i64::MAX, principal: principal(), key: "f".repeat(128) }
}

pub fn pool() -> Pool { Pool::new("p".repeat(63)) }

pub fn parked() -> ParkedCut {
    ParkedCut { head_position: u64::MAX - 1, head_version: SUCCESSOR - 2, time_micros: Some(i64::MIN), frame_digest: Some([255; 32]) }
}

fn identity() -> SuspensionId {
    SuspensionId {
        database_id: Uuid::from_u128(u128::MAX), writer_epoch: SUCCESSOR - 1, retry_key: vec![255; 64],
        began_by: SuspensionParty::operator(&principal()),
    }
}

fn cut() -> SuspensionCut { parked().suspended_at(Version(u64::MAX - 1)) }

/// With every purpose that a parked database reports, except an application's own due time, which nothing sets.
fn selection() -> ResumeSelection {
    let kept = Some(EvidenceDigest::stored([255; 32]));
    let at_micros = i64::MIN;
    ResumeSelection {
        order: ResumeOrder { key: receipt_key(), fingerprint: [255; 32], retry_key: vec![255; 64] },
        pool: pool(), fence: cut(), cut: cut(), verified_through: u64::MAX, successor_epoch: SUCCESSOR,
        fence_sealed: kept, sealed: kept,
        due: DueSet::from_iter([
            DuePurpose::Erase { due_at_micros: Some(at_micros) }, DuePurpose::Collect { due_at_micros: Some(at_micros) },
            DuePurpose::PinExpiry { at_micros }, DuePurpose::RowExpiry { at_micros }, DuePurpose::ReceiptReclamation { at_micros },
            DuePurpose::FinishErase,
        ]),
    }
}

fn live(service: Service, quarantine: Option<Quarantine>) -> Standing {
    Standing::Live { service, quarantine, retired_move: Some(Uuid::from_u128(u128::MAX)), unbound: false }
}

fn mark() -> Option<Quarantine> { Some(Quarantine { evidence_digest: [255; 32], verified_through: Some(u64::MAX) }) }

pub fn suspended() -> Standing {
    live(Service::Suspended {
        identity: identity(), fence: cut(), cut: cut(), verified_through: u64::MAX, non_erase_at: Some(u64::MAX),
        retired_through: u64::MAX, fence_sealed: Some(EvidenceDigest::stored([255; 32])), relied_on: false,
    }, mark())
}

/// A database with a quarantine does not resume.
pub fn resuming() -> Standing {
    live(Service::Resuming { identity: identity(), retired_through: SUCCESSOR - 1, selected: Box::new(selection()) }, None)
}

/// The longest standing of all. A database that serves again keeps its last Resume, and can be quarantined after it.
pub fn resumed() -> Standing {
    let resumed = CompletedResume { identity: identity(), selected: selection(), completion_version: u64::MAX };
    live(Service::Serving { retired_through: SUCCESSOR - 1, resumed: Some(Box::new(resumed)) }, mark())
}
