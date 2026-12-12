//! First-open Xact cutover decision over authenticated retained sections and Home debt.

use std::collections::BTreeSet;

use rtdb_format::log_record::{XactCutoverScan, shard::{ShardId, ShardRecord}};
use rtdb_history::frame_header::FrameStream;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, schema::Framed};

/// An outstanding Mark or ledger entry, bound to its coordinator by Home's recovery.
pub(crate) type Debt = (ShardId, Version);

fn in_flight(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED, message)
        .with_context("reason", "xact-in-flight-at-cutover".into())
}

/// Check every retained shard-operation section, including the giver's retained database for a merged coordinator.
/// The opener must supply authenticated sections and the union of Home's Mark and ledger debt.
pub(crate) fn check_retained<'a>(
    sections: impl IntoIterator<Item = Result<(FrameStream, &'a Framed)>>,
    mut debt: BTreeSet<Debt>,
) -> Result<()> {
    for entry in sections {
        let (stream, section) = entry?;
        match ShardRecord::scan_xact_cutover(section)? {
            XactCutoverScan::KindAbsent => return Err(in_flight("A retained Xact predates the required participant kind")),
            XactCutoverScan::Decision { coordinator, v } => {
                if stream == FrameStream::Control || stream.ordinal() != coordinator.0 {
                    return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                        "A retained Xact is outside its coordinator data stream"));
                }
                debt.remove(&(coordinator, Version(v)));
            }
            XactCutoverScan::Ready => {}
        }
    }
    if !debt.is_empty() {
        return Err(in_flight("Home owes an Xact whose coordinator decision is no longer retained"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::schema::{Schema, SchemaId};

    const V: Version = Version(10);

    fn home_commit(share: &[u8]) -> Framed {
        // ShardRecord tag 52, version 10, a 32-byte digest, Commit and one Home share.
        let mut bytes = vec![0xa2, 0x03, 40 + share.len() as u8, 0x08, V.0 as u8, 0x12, 32];
        bytes.extend([4; 32]);
        bytes.extend([0x18, 1, 0x22, share.len() as u8]);
        bytes.extend_from_slice(share);
        Framed::from_parts(ShardRecord::NAME.into(), ShardRecord::ID, bytes)
    }

    #[test]
    fn cutover_refuses_orphan_mark_or_ledger_debt_without_classifying_its_outcome() {
        let refused = check_retained([], BTreeSet::from([(ShardId::HOME, V)])).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
        assert_eq!(refused.context.get("reason"), Some(&"xact-in-flight-at-cutover".into()));
        assert!(check_retained([], BTreeSet::new()).is_ok());
    }

    #[test]
    fn cutover_refuses_a_retained_kindless_xact_even_without_any_debt() {
        let section = home_commit(&[]);
        let refused = check_retained([Ok((FrameStream::Home, &section))], BTreeSet::new()).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);
        assert_eq!(refused.context.get("reason"), Some(&"xact-in-flight-at-cutover".into()));
    }

    #[test]
    fn cutover_matches_debt_to_a_retained_decision_on_its_coordinator_data_stream() {
        let section = home_commit(&[0x22, 2, 0x0a, 0]);
        let debt = BTreeSet::from([(ShardId::HOME, V)]);
        assert!(check_retained([Ok((FrameStream::Home, &section))], debt.clone()).is_ok());

        let different_coordinator = BTreeSet::from([(ShardId(1), V)]);
        let refused = check_retained([Ok((FrameStream::Home, &section))], different_coordinator).unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::FORMAT_UNSUPPORTED);

        let refused = check_retained([Ok((FrameStream::Control, &section))], debt).unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::LOG_CORRUPTED);
    }

    #[test]
    fn cutover_propagates_schema_and_read_failures_even_when_home_owes_debt() {
        let debt = BTreeSet::from([(ShardId::HOME, V)]);
        let unknown = Framed::from_parts(ShardRecord::NAME.into(), SchemaId([0; 32]), vec![]);
        let refused = check_retained([Ok((FrameStream::Home, &unknown))], debt.clone()).unwrap_err();
        assert_eq!(refused.code, rtdb_value::errors::BEHIND_SCHEMA);

        let read = Err(Anomaly::from_code(rtdb_log::errors::LOG_UNAVAILABLE, "The retained read failed"));
        let refused = check_retained([read], debt).unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::LOG_UNAVAILABLE);
    }
}
