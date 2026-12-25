//! An exclusive Home-order cursor and the bounded projection from a folded named-global register.

use std::collections::BTreeSet;

use rtdb_value::{
    coord::Version,
    error::{Anomaly, BusyKind, ConflictKind, ForbiddenKind, Kind, NotFoundKind, Result},
    labels::ReaderScope,
};

use crate::fence::FenceIncarnation;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_cut;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod resume;
use resume::{Resume, resume};

const VERSIONS_PER_PAGE: usize = 16;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cursor {
    pub position: Version,
    pub incarnation: FenceIncarnation,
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

pub fn require_scope(scope: &ReaderScope) -> Result<()> {
    if *scope != ReaderScope::Unrestricted {
        return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(),
            "Named global changes require unrestricted database read authority"));
    }
    Ok(())
}

/// Reads each selected history through its seek port in increasing version order.
pub fn page<Versions: IntoIterator<Item = Version>>(
    head: Cursor, floor: Version, after: Option<Cursor>, keys: &BTreeSet<Vec<u8>>,
    mut versions: impl FnMut(&[u8], Version, Version) -> Versions,
) -> Result<Page> {
    if !(1..=crate::model::MAX_QUERIES).contains(&keys.len())
        || keys.iter().any(|key| key.is_empty() || key.len() > crate::model::MAX_KEY_BYTES)
    {
        return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
            "A named-global subscription selects one to 64 valid keys"));
    }
    let Some(after) = after else { return Ok(Page { cursor: head, changes: Vec::new() }); };
    match resume(after.incarnation == head.incarnation, after.position.0, floor.0, head.position.0) {
        Resume::Reads => {}
        Resume::Reopened => return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::IncarnationChanged).code(),
            "The named-global subscription must reopen after restore")),
        Resume::Retired => return Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(),
            "The named-global cursor is below the retained floor")
            .with_context("position", after.position.0.into()).with_context("floor", floor.0.into())),
        Resume::Ahead => return Err(Anomaly::from_code(Kind::Busy(BusyKind::BasisAhead).code(),
            "The named-global cursor is ahead of the applied head")),
    }

    let mut changes = Vec::new();
    for key in keys {
        changes.extend(versions(key, after.position, head.position).into_iter()
            .take(VERSIONS_PER_PAGE + 1).map(|generation| (generation, key)));
    }
    changes.sort_unstable();
    let positions: Vec<_> = changes.iter().map(|(generation, _)| generation.0).collect();
    let count = page_cut::page_cut(&positions, VERSIONS_PER_PAGE);
    let last = changes.get(..count).and_then(<[_]>::last).map(|(last, _)| last.0);
    // A page that leaves changes out holds one, by the contract of `page_cut`.
    let position = resume::cursor(count >= changes.len(), last, head.position.0).unwrap_or(after.position.0);
    let cursor = Cursor { position: Version(position), ..head };
    let changes = changes.into_iter().take(count).map(|(generation, key)| Change { generation, key: key.clone() }).collect();
    Ok(Page { cursor, changes })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::coord::DatabaseId;

    #[test]
    fn named_global_pages_keep_home_groups_whole_and_refuse_old_incarnations() {
        let head = Cursor {
            position: Version(21),
            incarnation: FenceIncarnation { database: DatabaseId([1; 16]), marker: Version(0) },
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
        let restored = Cursor { incarnation: FenceIncarnation { marker: Version(21), ..head.incarnation }, ..head };
        assert_eq!(page(restored, Version(0), Some(next.cursor), &keys, versions).unwrap_err().kind,
            Kind::Conflict(ConflictKind::IncarnationChanged));
    }
}
