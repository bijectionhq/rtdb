//! A caller authenticates frames and the floor under its trust roots.
//! History checks the resulting path, including every page break, before
//! releasing the ordered records. No task, clock or connection lives here.

use std::future::Future;

use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Result};

use crate::chain_page::{ChainPage, ClaimedEnd, Refused, RestoreChainStart, VerifiedChainEnd};
use crate::frame_header::RestoredControlFields as Fields;

use crate::retained_step::page_action;
#[cfg(test)]
use crate::retained_step::page_fits;
pub use crate::retained_step::{Anchor, Incarnation, PAGE_RESTORES};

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
    Anomaly::from_code(rtdb_history::errors::INVALID_RESTORE, "A restore page does not continue the authenticated history")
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

/// Replay the complete retained path against the same rule as the online walk.
/// The first opening is the authenticated head marker. An absent floor claims birth.
pub fn verify_retained<R>(
    database: DatabaseId, tip: &Fields, records: &[R], fields: impl Fn(&R) -> Fields, floor: Option<u64>,
) -> Result<()> {
    let end = ClaimedEnd::replay_end(records.len(), floor).ok_or_else(discontinuous)?;
    verify_page::<_, Anomaly>(database, RestoreChainStart::FromHead(Some(tip)), records,
        |entry| Ok(fields(entry)), end)?;
    Ok(())
}

fn page_claim<R, B, E: From<Anomaly>>(
    page: &Page<R, B>, floor: impl Fn(&B) -> std::result::Result<Option<u64>, E>,
) -> std::result::Result<ClaimedEnd, E> {
    let marker = match &page.end {
        PageEnd::NextMarker(marker) => Some(*marker),
        PageEnd::Complete(_) => None,
    };
    match (page_action(page.entries.len(), marker), &page.end) {
        (Some(Some(next)), _) => Ok(ClaimedEnd::More(next)),
        (Some(None), PageEnd::Complete(end)) => Ok(ClaimedEnd::terminal(floor(end)?)),
        (None, _) | (Some(None), PageEnd::NextMarker(_)) => Err(discontinuous().into()),
    }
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
    let claim = ClaimedEnd::after_head(&tip);
    let mut next = verify_page::<_, E>(database, RestoreChainStart::FromHead(Some(&tip)),
        std::slice::from_ref(&tip), |row| Ok(*row), claim)?;
    while let VerifiedChainEnd::More(cursor) = next {
        let page = match read(cursor.marker()).await? {
            Ok(page) => page,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let claim = page_claim(&page, &floor)?;
        next = verify_page(database, RestoreChainStart::Continue(cursor), &page.entries, &open, claim)?;
        previous.extend(page.entries);
        if let PageEnd::Complete(end) = page.end { return Ok(Ok((previous, end))); }
    }
    require_birth(floor(&birth)?)?;
    Ok(Ok((previous, birth)))
}

fn require_birth(floor: Option<u64>) -> Result<()> {
    ClaimedEnd::ends_at_birth(floor).then_some(()).ok_or_else(discontinuous)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::{Lsn, Version};

    fn marker(version: u64, cap: u64, previous: Option<u64>) -> Fields {
        Fields {
            marker_position: Lsn(version + 100), marker_version: Version(version),
            cap_position: Version(cap), cap_time_micros: None, previous_marker: previous.map(Version),
            restore_time_micros: Some(version as i64),
        }
    }

    #[test]
    fn birth_bounds_the_physical_marker_and_both_logical_versions() {
        let anchor = Anchor { birth_position: Lsn(102), birth_version: Version(4), recorded: Lsn(110), floor: Version(7) };
        let mut row = marker(7, 5, Some(5));
        assert!(anchor.admits(&row, true, true));
        assert!(!anchor.admits(&row, false, true));
        assert!(!anchor.admits(&row, true, false));
        row.previous_marker = Some(Version(4));
        assert!(!anchor.admits(&row, true, true));
        row.previous_marker = None;
        assert!(anchor.admits(&row, true, true));
        assert!(!anchor.admits(&Fields { marker_version: Version(4), ..row }, true, true));
        assert!(!anchor.admits(&Fields { marker_position: Lsn(102), ..row }, true, true));
        assert!(anchor.retained(&row));
        assert!(!anchor.retained(&marker(6, 5, None)));
        assert!(!anchor.keeps_floor(Version(6), true));
        assert!(!anchor.keeps_floor(Version(7), false));
        assert!(anchor.keeps_floor(Version(7), true));
        assert!(anchor.keeps_floor(Version(8), false));
    }

    #[test]
    fn only_the_recorded_tip_binds_time_and_an_optional_digest() {
        let anchor = Anchor { birth_position: Lsn(1), birth_version: Version(1), recorded: Lsn(110), floor: Version(7) };
        let at = marker(10, 5, None);
        assert!(anchor.tip(&marker(9, 5, None), false, false, Some([1; 32]), [2; 32]));
        assert!(anchor.tip(&at, false, true, None, [2; 32]));
        assert!(anchor.tip(&at, false, true, Some([2; 32]), [2; 32]));
        assert!(!anchor.tip(&at, true, true, Some([1; 32]), [2; 32]));
        assert!(!anchor.tip(&at, true, false, None, [2; 32]));
        assert!(!anchor.tip(&marker(11, 5, None), false, true, None, [2; 32]));
        assert!(anchor.tip(&marker(11, 5, None), true, false, Some([1; 32]), [2; 32]));
    }

    #[test]
    fn replay_needs_its_head_even_when_a_page_can_stop_above_it() {
        let head = marker(17, 8, Some(12));
        let db = DatabaseId([1; 16]);
        assert!(verify_retained::<Fields>(db, &head, &[], |f| *f, Some(18)).is_err());
        assert!(matches!(ClaimedEnd::replay_end(1, None), Some(ClaimedEnd::Birth)));
        assert!(matches!(ClaimedEnd::replay_end(1, Some(0)), Some(ClaimedEnd::Floor(0))));
        assert!(ClaimedEnd::ends_at_birth(None));
        assert!(!ClaimedEnd::ends_at_birth(Some(0)));
        assert!(page_fits(0));
        assert!(page_fits(PAGE_RESTORES));
        assert!(!page_fits(PAGE_RESTORES + 1));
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
