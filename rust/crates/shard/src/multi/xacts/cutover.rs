//! First-open Xact cutover decision over authenticated retained sections and Home debt.

use std::collections::BTreeSet;

use logkeeper_contract::Lsn;
use rtdb_format::log_record::{XactCutoverScan, shard::{ShardId, ShardRecord}};
use rtdb_history::frame_header::FrameStream;
use rtdb_log::segment_log::SegmentLog;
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
        check_opened(stream, ShardRecord::scan_xact_cutover(section)?, &mut debt)?;
    }
    finish(debt)
}

/// Check the still-retained prefix of each selected physical database, through its installed end.
/// A preflight caller selects and fences the entire roster before it can persist CutoverChecked.
pub(crate) async fn check_installed_logs<'a>(
    installed: impl IntoIterator<Item = (&'a SegmentLog, Lsn)>,
    mut debt: BTreeSet<Debt>,
) -> Result<()> {
    for (log, installed_end) in installed {
        let (_, retained) = log.read_retained(installed_end, |at, bytes| {
            rtdb_tx::log_entry::scan_retained_xact_cutover(log.database, at, bytes)
        }).await?;
        for frame in retained {
            let (stream, operation) = frame.entry;
            check_opened(stream, operation, &mut debt)?;
        }
    }
    finish(debt)
}

fn finish(debt: BTreeSet<Debt>) -> Result<()> {
    if !debt.is_empty() {
        return Err(in_flight("Home owes an Xact whose coordinator decision is no longer retained"));
    }
    Ok(())
}

fn check_opened(stream: FrameStream, operation: XactCutoverScan, debt: &mut BTreeSet<Debt>) -> Result<()> {
    let owner = (stream != FrameStream::Control).then(|| ShardId(stream.ordinal()));
    let mut copied = Vec::new();
    check_operation(owner, operation, debt, &mut copied)?;
    while let Some((giver, body)) = copied.pop() {
        let operation = rtdb_tx::log_entry::scan_copied_xact_cutover(&body)?;
        check_operation(Some(giver), operation, debt, &mut copied)?;
    }
    Ok(())
}

fn check_operation(
    owner: Option<ShardId>, operation: XactCutoverScan, debt: &mut BTreeSet<Debt>,
    copied: &mut Vec<(ShardId, Vec<u8>)>,
) -> Result<()> {
    match operation {
        XactCutoverScan::KindAbsent => return Err(in_flight("A retained Xact predates the required participant kind")),
        XactCutoverScan::Decision { coordinator, v } => {
            if owner != Some(coordinator) {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A retained Xact is outside its coordinator data stream"));
            }
            debt.remove(&(coordinator, Version(v)));
        }
        XactCutoverScan::Adopted { from, copied: frames } => {
            if owner.is_none() {
                return Err(Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED,
                    "A retained adopted tail is outside a data stream"));
            }
            copied.extend(frames.into_iter().rev().map(|body| (from, body)));
        }
        XactCutoverScan::Ready => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_format::log_record::shard::AdoptedTail;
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

    fn adopted(from: ShardId, source: Framed) -> Framed {
        let entry = rtdb_history::Entry::new(vec![source]).unwrap();
        let mut body = 11u64.to_be_bytes().to_vec();
        body.extend(entry.encode().unwrap());
        Framed::encode(&ShardRecord::Adopted {
            place: 12, from, root: None, tail: AdoptedTail::Copied(vec![body]),
        }).unwrap().into_untyped()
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

    #[test]
    fn cutover_refuses_a_kindless_decision_in_a_nested_adopted_tail() {
        let tail = adopted(ShardId(1), adopted(ShardId::HOME, home_commit(&[])));
        let refused = check_retained([Ok((FrameStream::Home, &tail))], BTreeSet::new()).unwrap_err();
        assert_eq!(refused.context.get("reason"), Some(&"xact-in-flight-at-cutover".into()));
    }

    #[test]
    fn cutover_matches_an_adopted_decision_to_the_giver() {
        let commit = home_commit(&[0x22, 2, 0x0a, 0]);
        let debt = BTreeSet::from([(ShardId::HOME, V)]);
        let matching = adopted(ShardId::HOME, commit.clone());
        assert!(check_retained([Ok((FrameStream::Home, &matching))], debt.clone()).is_ok());

        let wrong_giver = adopted(ShardId(1), commit);
        let refused = check_retained([Ok((FrameStream::Home, &wrong_giver))], debt).unwrap_err();
        assert_eq!(refused.code, rtdb_log::errors::LOG_CORRUPTED);
    }

    #[test]
    fn cutover_legacy_checkpoint_cannot_distinguish_owed_and_plain_grants() {
        use rtdb_fold_persisted::history::ShardPlacement;
        use rtdb_format::log_record::shard::{LastGrant, MarkGrant, PlaceRange};

        let owner = ShardId(1);
        let database = uuid::Uuid::from_bytes([7; 16]);
        let placement = ShardPlacement::default().fold_record(&ShardRecord::Prepare { shard: owner, database }, 3).unwrap()
            .fold_record(&ShardRecord::Stream { shard: owner, database }, 5).unwrap()
            .fold_record(&ShardRecord::Place {
                places: vec![PlaceRange::Prefixes { start: 5u32.to_be_bytes(), end: Some(6u32.to_be_bytes()) }],
                shard: owner, epoch: 1, seat: None,
            }, 6).unwrap();
        let mark = |owed| {
            let last_grant = LastGrant::Full(vec![MarkGrant { shard: owner, version: V.0, owed }]);
            let fold = placement.compose_mark_fold(12, 20, 200, 0, &last_grant, &[], 1, 12).unwrap();
            ShardRecord::Mark {
                w: 12, lease_v: 20, lease_t: 200, lease_r: 0, last_grant, issued: vec![], home_epoch: 1,
                fold, time_floor: None, tenure_from: None,
            }
        };
        let grant = mark(None);
        let debt = mark(Some(ShardId::HOME));
        assert_ne!(grant, debt);
        let plain_root = placement.fold_record(&grant, 12).unwrap();
        let owed_root = placement.fold_record(&debt, 12).unwrap();
        assert_eq!(plain_root.last_grant(owner), Some(V.0));
        assert_eq!(plain_root.encode().unwrap(), owed_root.encode().unwrap());
    }
}
