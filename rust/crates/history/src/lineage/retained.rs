//! A caller authenticates frames and the floor under its trust roots.
//! History checks the resulting path, including every page break, before
//! releasing the ordered records. No task, clock or connection lives here.

use std::future::Future;

use logkeeper_contract::Lsn;
use rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Result}};

use super::{
    chain_page::{ChainPage, ClaimedEnd, Refused, RestoreChainStart, VerifiedChainEnd},
    retained_step as step,
};
use crate::frame_header::RestoredControlFields as Fields;

/// Both ends of the restore protocol bound the number of openings before decoding them.
pub const PAGE_RESTORES: usize = 32;

/// Coordinates from the authenticated head and its immutable birth.
pub struct Anchor {
    pub birth_position: Lsn,
    pub birth_version: Version,
    pub recorded: Lsn,
    pub floor: Version,
}

impl Anchor {
    pub fn admits(&self, fields: &Fields, same_cell: bool, same_feed: bool) -> bool {
        step::binds_birth(same_cell, same_feed, fields.marker_position.0, self.birth_position.0)
            && step::versions_follow_birth(fields.marker_version.0, fields.previous_marker.map(|v| v.0), self.birth_version.0)
    }

    pub fn tip(&self, fields: &Fields, awake: bool, same_time: bool, digest: Option<[u8; 32]>, actual: [u8; 32]) -> bool {
        let marker = fields.marker_position.0;
        step::marker_observed(marker, self.recorded.0, awake)
            && step::tip_agrees(marker, self.recorded.0, same_time, digest.is_some(), digest == Some(actual))
    }

    pub fn retained(&self, fields: &Fields) -> bool {
        step::above_floor(fields.marker_version.0, self.floor.0)
    }

    pub fn keeps_floor(&self, at: Version, same_cut: bool) -> bool {
        step::keeps_floor(at.0, self.floor.0, same_cut)
    }
}

/// One incarnation in an authenticated floor inventory. A linked target can
/// still promote a cut even when the database has moved past the retired cap.
pub struct Incarnation {
    pub targets: usize,
    pub own: u64,
    pub floor: u64,
    pub retired_cap: Option<u64>,
}

impl Incarnation {
    pub fn expired(&self) -> bool { step::floor_expired(self.targets, self.retired_cap, self.own) }
    pub fn coverage(&self) -> u64 { step::covering_floor(self.expired(), self.own, self.floor) }
}

/// The terminal evidence stays in the transport's original representation.
pub enum PageEnd<B> {
    NextMarker(u64),
    Complete(B),
}

pub struct Page<R, B> {
    pub entries: Vec<R>,
    pub end: PageEnd<B>,
}

fn discontinuous() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_RESTORE, "A restore page does not continue the authenticated history")
}

fn verify_page<R, E: From<Anomaly>>(
    database: DatabaseId, start: RestoreChainStart<'_>, records: &[R],
    open: impl Fn(&R) -> std::result::Result<Fields, E>, end: ClaimedEnd,
) -> std::result::Result<VerifiedChainEnd, E> {
    let checked = ChainPage::open(database, start).ok_or_else(discontinuous)?
        .read(records, open).map_err(|why| match why {
            Refused::Entry(error) => error,
            Refused::Chain => E::from(discontinuous()),
        })?;
    let (_, end) = checked.finish(end).ok_or_else(discontinuous)?;
    Ok(end)
}

fn terminal(floor: Option<u64>) -> ClaimedEnd { floor.map_or(ClaimedEnd::Birth, ClaimedEnd::Floor) }

/// Replay the complete retained path against the same rule as the online walk.
/// The first opening is the authenticated head marker. An absent floor claims birth.
pub fn verify_retained<R>(
    database: DatabaseId, tip: &Fields, records: &[R], fields: impl Fn(&R) -> Fields, floor: Option<u64>,
) -> Result<()> {
    if records.is_empty() { return Err(discontinuous()); }
    verify_page::<_, Anomaly>(database, RestoreChainStart::FromHead(Some(tip)), records,
        |entry| Ok(fields(entry)), terminal(floor))?;
    Ok(())
}

/// Fetch the predecessors of a verified head, newest first. Only the marker
/// is sent to the reader. The remaining cross-page obligations never leave
/// this call. A refusal by the source releases no partial history.
pub async fn walk<R, B, F, E, Read>(
    database: DatabaseId, tip: Fields, birth: B,
    mut read: impl FnMut(u64) -> Read,
    open: impl Fn(&R) -> std::result::Result<Fields, E>,
    floor: impl Fn(&B) -> std::result::Result<Option<u64>, E>,
) -> std::result::Result<std::result::Result<(Vec<R>, B), F>, E>
where
    E: From<Anomaly>,
    Read: Future<Output = std::result::Result<std::result::Result<Page<R, B>, F>, E>>,
{
    let mut previous = Vec::new();
    let claim = tip.previous_marker.map_or(ClaimedEnd::Birth, |v| ClaimedEnd::More(v.0));
    let mut next = verify_page::<_, E>(database, RestoreChainStart::FromHead(Some(&tip)),
        std::slice::from_ref(&tip), |row| Ok(*row), claim)?;
    while let VerifiedChainEnd::More(cursor) = next {
        let page = match read(cursor.marker()).await? {
            Ok(page) => page,
            Err(refusal) => return Ok(Err(refusal)),
        };
        if page.entries.len() > PAGE_RESTORES { return Err(discontinuous().into()); }
        let claim = match &page.end {
            PageEnd::NextMarker(marker) => ClaimedEnd::More(*marker),
            PageEnd::Complete(end) => terminal(floor(end)?),
        };
        next = verify_page(database, RestoreChainStart::Continue(cursor), &page.entries, &open, claim)?;
        previous.extend(page.entries);
        if let PageEnd::Complete(end) = page.end { return Ok(Ok((previous, end))); }
    }
    if floor(&birth)?.is_some() { return Err(discontinuous().into()); }
    Ok(Ok((previous, birth)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn marker(version: u64, cap: u64, previous: Option<u64>) -> Fields {
        Fields {
            marker_position: Lsn(version + 100), marker_version: Version(version),
            cap_position: Version(cap), cap_time_micros: None, previous_marker: previous.map(Version),
            restore_time_micros: Some(version as i64),
        }
    }

    #[test]
    fn hidden_caps_and_non_decreasing_commit_times_fail_across_a_page_break() {
        let db = DatabaseId([1; 16]);
        let head = marker(17, 8, Some(12));
        let next = verify_page::<_, Anomaly>(db, RestoreChainStart::FromHead(Some(&head)), &[head],
            |row| Ok(*row), ClaimedEnd::More(12)).unwrap();
        let VerifiedChainEnd::More(cursor) = next else { panic!("missing continuation") };
        let resume = |at, rows: &[Fields], claim| {
            verify_page::<_, Anomaly>(at, RestoreChainStart::Continue(cursor.clone()), rows, |row| Ok(*row), claim)
        };
        let clean = marker(12, 8, None);
        let hidden = marker(12, 7, None);
        let equal_time = Fields { restore_time_micros: head.restore_time_micros, ..clean };
        assert!(resume(db, &[clean], ClaimedEnd::Birth).is_ok());
        assert!(resume(db, &[hidden], ClaimedEnd::Birth).is_err());
        assert!(resume(db, &[equal_time], ClaimedEnd::Birth).is_err());
        assert!(resume(DatabaseId([2; 16]), &[clean], ClaimedEnd::Birth).is_err());
        assert!(resume(db, &[], ClaimedEnd::More(12)).is_err());
        assert!(resume(db, &[], ClaimedEnd::Floor(12)).is_err());
        assert!(resume(db, &[], ClaimedEnd::Floor(13)).is_ok());
        assert!(verify_retained(db, &head, &[head, clean], |f| *f, None).is_ok());
        assert!(verify_retained(db, &head, &[head, hidden], |f| *f, None).is_err());
        assert!(verify_retained(db, &head, &[head], |f| *f, Some(12)).is_err());
        assert!(verify_retained(db, &head, &[head], |f| *f, Some(13)).is_ok());
    }

    #[test]
    fn online_walk_carries_the_tip_across_pages_and_releases_no_partial_history() {
        use std::{future::ready, pin::pin, task::{Context, Poll, Waker}};
        let tip = marker(17, 5, Some(12));
        let middle = marker(12, 8, Some(7));
        let run = |last: std::result::Result<Fields, u64>| {
            let read = |at| ready(Ok::<_, Anomaly>(match at {
                12 => Ok(Page { entries: vec![middle], end: PageEnd::NextMarker(7) }),
                7 => last.map(|entry| Page { entries: vec![entry], end: PageEnd::Complete(None) }),
                _ => panic!("unexpected lookup"),
            }));
            let mut fetch = pin!(walk(DatabaseId([1; 16]), tip, None, read, |entry| Ok(*entry), |floor| Ok(*floor)));
            let Poll::Ready(result) = fetch.as_mut().poll(&mut Context::from_waker(Waker::noop()))
                else { panic!("ready pages never suspend") };
            result
        };
        let old = marker(7, 5, None);
        assert_eq!(run(Ok(old)).unwrap().unwrap(), (vec![middle, old], None));
        // The middle cap survives, but the tip cap is in (3, 7).
        assert!(run(Ok(marker(7, 3, None))).is_err());
        assert_eq!(run(Err(99)).unwrap(), Err(99));
    }

    #[test]
    fn a_promotable_target_still_holds_the_retired_floor() {
        let mut retired = Incarnation { targets: 1, own: 12, floor: 4, retired_cap: Some(5) };
        assert!(!retired.expired());
        assert_eq!(retired.coverage(), 4);
        retired.targets = 0;
        assert!(retired.expired());
        assert_eq!(retired.coverage(), 12);
        retired.own = 5;
        assert!(!retired.expired());
        retired.retired_cap = None;
        assert!(!retired.expired());
    }
}
