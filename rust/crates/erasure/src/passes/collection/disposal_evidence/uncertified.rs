//! What an ended log still answers for positions that no stored root or sealed pack certifies.
//!
//! A record that opens is judged by its frame. A position that the log retired is gone for good, and the log says so itself.
//! Any other refusal can pass, so it settles nothing.

use futures::StreamExt;
use rtdb_fold_persisted::domain_reclaim::EndedDatabase;
use rtdb_gc::{coverage::StoredGenerations, disposal_evidence_step as step};
use rtdb_log::{RtdbLog, StorageRefusal};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use rtdb_unit_store::lineage::unread::{UnreadableProof, UnreadableRange};
use rtdb_value::error::Result;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod uncertified_step;

/// Which of the uncertified positions the log is asked for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::passes) enum Asked {
    Every,
    /// Only the range that ends the log. Nobody is left who could miss an erase in an earlier one.
    Tail,
}

/// Positions that neither open nor are gone for good, with the code of the refusal.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Undecided {
    pub from: u64,
    pub through: u64,
    pub code: String,
}

/// What the log says of all the positions that it was asked for.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(in crate::passes) struct UnreadHistory {
    pub(in crate::passes) not_asked: Vec<(u64, u64)>,
    pub(in crate::passes) unreadable: Vec<UnreadableRange>,
    /// A record that opened may be an erase that was never published.
    pub(in crate::passes) owes_erase: bool,
    /// Every record of the range that ends the log opened.
    pub(in crate::passes) tail_opens: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::passes) enum Accounting {
    Whole(UnreadHistory),
    Undecided(Undecided),
}

/// Accounts for the positions of `ranges`, inclusive and ascending, that `asked` names, of the log that ended at `end`.
/// `erased_through` is the version of the last erase that the database published.
pub(in crate::passes) async fn account(
    log: &dyn RtdbLog, ended: EndedDatabase, end: u64, ranges: &[(u64, u64)], asked: Asked, erased_through: Option<u64>,
) -> Result<Accounting> {
    let last_masking = ended.last_masking().0;
    let mut history = UnreadHistory::default();
    for &(from, through) in ranges.iter().filter(|(from, through)| from <= through) {
        if !uncertified_step::is_asked(asked == Asked::Every, through, end) {
            history.not_asked.push((from, through));
            continue;
        }
        let read = read_range(log, ended, from, through, |at, version| {
            history.owes_erase |= step::may_owe_erase(at, last_masking, version, erased_through);
        }).await?;
        match read {
            Read::Whole { gone } => {
                history.tail_opens = uncertified_step::tail_opens(history.tail_opens, through, end, gone.is_some());
                history.unreadable.extend(gone);
            }
            Read::Stopped(undecided) => return Ok(Accounting::Undecided(undecided)),
        }
    }
    Ok(Accounting::Whole(history))
}

/// The first of the records that `generations` does not certify, if the log still holds each one from there through `end`.
pub(super) async fn held_from(
    log: &dyn RtdbLog, ended: EndedDatabase, end: u64, generations: &StoredGenerations,
) -> Result<Option<u64>> {
    let gaps = generations.uncovered(end, end, None).unwrap_or_default();
    let Some(&(first, _)) = gaps.last().filter(|&&(_, through)| through == end) else { return Ok(None) };
    Ok(match read_range(log, ended, first, end, |_, _| {}).await? {
        Read::Whole { gone: None } => Some(first),
        Read::Whole { gone: Some(_) } => None,
        Read::Stopped(Undecided { from, code, .. }) => {
            tracing::warn!(database = %ended.database(), from, end, %code, "The last records of a dropped database did not open");
            None
        }
    })
}

enum Read {
    /// Each position opened, except the ones that the log retired. It retires a prefix, so they come first.
    Whole { gone: Option<UnreadableRange> },
    Stopped(Undecided),
}

async fn read_range(
    log: &dyn RtdbLog, ended: EndedDatabase, from: u64, through: u64, opened: impl FnMut(u64, u64),
) -> Result<Read> {
    let database = DatabaseId::from(ended.database());
    let (gone, rest) = retired_part(log, database, from, through).await?;
    let Some(next) = rest else { return Ok(Read::Whole { gone }) };
    Ok(match first_refused(log, database, next, through, opened).await {
        Some(undecided) => Read::Stopped(undecided),
        None => Read::Whole { gone },
    })
}

/// The part of the range that the log retired, and the first position that is left to read.
async fn retired_part(
    log: &dyn RtdbLog, database: DatabaseId, from: u64, through: u64,
) -> Result<(Option<UnreadableRange>, Option<u64>)> {
    let Some(retired) = retired_through(log, database, from).await? else { return Ok((None, Some(from))) };
    let (last, rest) = uncertified_step::past_retired(through, retired);
    let at_ms = u64::try_from(log.time_window().await?.lower().timestamp().0 / 1000).unwrap_or_default();
    Ok((Some(UnreadableRange { from, through: last, proof: UnreadableProof::Attested { at_ms } }), rest))
}

/// Tells `opened` of each record from `next` through `through`, up to the first position that does not open.
async fn first_refused(
    log: &dyn RtdbLog, database: DatabaseId, mut next: u64, through: u64, mut opened: impl FnMut(u64, u64),
) -> Option<Undecided> {
    let stopped = |from, refusal: StorageRefusal| {
        Some(Undecided { from, through, code: refusal.anomaly().code.name.to_string() })
    };
    let mut frames = match log.read(database, Lsn(next), Lsn(through)) {
        Ok(frames) => frames,
        Err(refusal) => return stopped(next, refusal),
    };
    while next <= through {
        match frames.next().await {
            Some(Ok((at, frame))) if at.0 == next => opened(at.0, frame.cut.version().0),
            Some(Err(refusal)) => return stopped(next, refusal),
            // The log promises the range in order and without a gap.
            Some(Ok(_)) | None => return stopped(next, StorageRefusal::IntegrityFault),
        }
        let Some(after) = next.checked_add(1) else { break };
        next = after;
    }
    None
}

/// The end of the prefix that the log retired, if `at` lies in it. The log retires only what its durable root covers, and says at
/// `at` itself that the record is gone. A root alone does not: the records below it can still be there.
async fn retired_through(log: &dyn RtdbLog, database: DatabaseId, at: u64) -> Result<Option<u64>> {
    let gone = match log.read(database, Lsn(at), Lsn(at)) {
        Ok(mut frames) => matches!(frames.next().await, Some(Err(StorageRefusal::Gone))),
        Err(refusal) => refusal == StorageRefusal::Gone,
    };
    if !gone { return Ok(None); }
    let root = log.durable_root(database).await.map_err(StorageRefusal::anomaly)?;
    Ok(uncertified_step::retired_prefix(root.map(|root| root.cursor().through().0), at))
}
