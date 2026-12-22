//! Evidence for tests, made by the same readers that production uses.

use std::collections::BTreeSet;

use rtdb_blob::{Dated, Gathering, ListPage, Listing};
use uuid::Uuid;

use crate::{evidence::CatalogRoot, reach::ReachEvidence};

pub(crate) fn listed<T>(value: T) -> Listing<T> {
    let mut pages = Gathering::begin(value);
    pages.take(Ok(ListPage { entries: Vec::new(), next: None }), None).unwrap();
    pages.finish(None).unwrap()
}

pub(crate) fn dated<T>(value: T) -> Dated<T> {
    let listing: Listing<()> = listed(());
    (*listing).clone().map(|()| value)
}

/// Projects a member with `roots` and no births.
pub(crate) fn member(evidence: &mut ReachEvidence, member: Uuid, roots: BTreeSet<CatalogRoot>) {
    evidence.member_roots.insert(member, dated(roots));
    evidence.outgoing_births.insert(member, listed(Vec::new()));
}
