//! An exclusive Home-order cursor and the bounded projection from a folded named-global register.

use rtdb_value::error::public;
use rtdb_typed_model::submit::DatabaseIncarnation;
use std::collections::BTreeSet;

use {rtdb_storage_encoding::coord::Version, rtdb_value::error::{Anomaly, ConflictKind, ForbiddenKind, Kind, Result}, rtdb_domain::scope::ScopeFilter};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod resume;
use page_step::{Plan, Refusal};

const VERSIONS_PER_PAGE: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cursor {
    pub position: Version,
    pub incarnation: DatabaseIncarnation,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Change {
    pub generation: Version,
    pub key: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page {
    pub cursor: Cursor,
    pub changes: Vec<Change>,
}

pub fn require_scope(scope: &ScopeFilter) -> Result<()> {
    if *scope != ScopeFilter::Unrestricted {
        return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
            "Named global changes require unrestricted database read authority"));
    }
    Ok(())
}

/// Reads each selected history through its seek port in increasing version order.
pub fn page<Versions: IntoIterator<Item = Version>>(
    head: Cursor, floor: Version, after: Option<Cursor>, keys: &BTreeSet<Vec<u8>>,
    versions: impl FnMut(&[u8], Version, Version) -> Versions,
) -> Result<Page> {
    require_selection(keys)?;
    let cursor = after.map(|after| (after.incarnation == head.incarnation, after.position.0));
    match page_step::plan(cursor, floor.0, head.position.0) {
        Plan::Head => Ok(Page { cursor: head, changes: Vec::new() }),
        Plan::Read(after) => Ok(changes_after(head, Version(after), keys, versions)),
        Plan::Refuse(refusal, after) => Err(refused(refusal, Version(after), floor)),
    }
}

fn require_selection(keys: &BTreeSet<Vec<u8>>) -> Result<()> {
    let every_key = keys.iter().all(|key| page_step::key_valid(key.len(), rtdb_typed_model::model::MAX_KEY_BYTES));
    if !page_step::selection_valid(keys.len(), rtdb_typed_model::model::MAX_QUERIES, every_key) {
        return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
            "A named-global subscription selects one to 64 valid keys"));
    }
    Ok(())
}

fn refused(refusal: Refusal, after: Version, floor: Version) -> Anomaly {
    let (kind, message) = match refusal {
        Refusal::Reopened => (Kind::Conflict(ConflictKind::IncarnationChanged).code(),
            "The named-global subscription must reopen after restore"),
        Refusal::Retired => (public::CUT_RETIRED.code(), "The named-global cursor is below the retained floor"),
        Refusal::Ahead => (public::BASIS_AHEAD.code(), "The named-global cursor is ahead of the applied head"),
    };
    let refused = Anomaly::from_code(kind, message);
    if !page_step::tells_positions(refusal) { return refused; }
    refused.with_context("position", after.0.into()).with_context("floor", floor.0.into())
}

fn changes_after<Versions: IntoIterator<Item = Version>>(
    head: Cursor, after: Version, keys: &BTreeSet<Vec<u8>>, mut versions: impl FnMut(&[u8], Version, Version) -> Versions,
) -> Page {
    let mut changes = Vec::new();
    for key in keys {
        changes.extend(versions(key, after, head.position).into_iter()
            .take(page_step::versions_read(VERSIONS_PER_PAGE)).map(|generation| (generation, key)));
    }
    changes.sort_unstable();
    let positions: Vec<_> = changes.iter().map(|(generation, _)| generation.0).collect();
    let (count, position) = resume::cursor(&positions, VERSIONS_PER_PAGE, head.position.0);
    let cursor = Cursor { position: Version(position), ..head };
    let changes = changes.into_iter().take(count).map(|(generation, key)| Change { generation, key: key.clone() }).collect();
    Page { cursor, changes }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::coord::DatabaseId;

    #[test]
    fn named_global_pages_keep_home_groups_whole_and_refuse_old_incarnations() {
        let head = Cursor {
            position: Version(21),
            incarnation: DatabaseIncarnation { database: DatabaseId([1; 16]), marker: Version(0) },
        };
        let keys = BTreeSet::from([vec![1], vec![2]]);
        let long: Vec<_> = (1..=20).map(Version).collect();
        let short = [Version(16), Version(20)];
        let versions = |key: &[u8], after, through| {
            let history = if key == [1] { long.as_slice() } else { short.as_slice() };
            history.iter().copied().filter(move |version| after < *version && *version <= through)
        };
        let after = Cursor { position: Version(0), ..head };
        let first = page(head, Version(0), Some(after), &keys, versions).unwrap();
        assert_eq!(first.cursor.position, Version(16));
        assert_eq!(first.changes[15..], [
            Change { generation: Version(16), key: vec![1] },
            Change { generation: Version(16), key: vec![2] },
        ]);
        let next = page(head, Version(0), Some(first.cursor), &keys, versions).unwrap();
        assert_eq!(next.cursor, head);
        assert_eq!(next.changes[0], Change { generation: Version(17), key: vec![1] });
        let restored = Cursor { incarnation: DatabaseIncarnation { marker: Version(21), ..head.incarnation }, ..head };
        assert_eq!(page(restored, Version(0), Some(next.cursor), &keys, versions).unwrap_err().kind,
            Kind::Conflict(ConflictKind::IncarnationChanged));
    }
}
