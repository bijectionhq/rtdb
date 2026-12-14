//! Cell-scoped terminal facts shared by Control observations and ordered admission.

use std::collections::{BTreeMap, btree_map::Entry};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use rtdb_value::{error::{Anomaly, Kind, Result, UnavailableKind}, hash::Digest};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalPrincipalRevocation {
    cell: String,
    principal: Digest,
    revocation_id: Uuid,
}

impl TerminalPrincipalRevocation {
    pub fn new(cell: String, principal: Digest, revocation_id: Uuid) -> Result<Self> {
        if revocation_id.is_nil() {
            return Err(unavailable("A terminal revocation requires a nonzero row identity"));
        }
        Ok(Self { cell, principal, revocation_id })
    }

    pub fn cell(&self) -> &str { &self.cell }

    pub fn principal(&self) -> Digest { self.principal }

    pub fn revocation_id(&self) -> Uuid { self.revocation_id }
}

/// A passive fold. A Control snapshot builds one from verified rows; a database
/// builds one from authenticated log sections at its own predecessor.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PrincipalRevocations {
    cell: String,
    rows: BTreeMap<Digest, TerminalPrincipalRevocation>,
}

impl PrincipalRevocations {
    pub fn empty(cell: String) -> Self {
        Self { cell, rows: BTreeMap::new() }
    }

    pub fn cell(&self) -> &str { &self.cell }

    pub fn is_empty(&self) -> bool { self.rows.is_empty() }

    pub fn get(&self, principal: &Digest) -> Option<&TerminalPrincipalRevocation> {
        self.rows.get(principal)
    }

    pub fn rows(&self) -> impl ExactSizeIterator<Item = &TerminalPrincipalRevocation> {
        self.rows.values()
    }

    /// A complete observation covers an accepted snapshot when every accepted row is unchanged.
    pub fn covers(&self, accepted: &Self) -> bool {
        self.cell == accepted.cell
            && accepted.rows.iter().all(|(principal, row)| self.rows.get(principal) == Some(row))
    }

    pub fn observe(&mut self, row: TerminalPrincipalRevocation) -> Result<()> {
        if row.cell != self.cell || row.revocation_id.is_nil() {
            return Err(unavailable("The terminal revocation does not belong to this cell"));
        }
        match self.rows.entry(row.principal) {
            Entry::Vacant(slot) => { slot.insert(row); }
            Entry::Occupied(slot) if slot.get() == &row => {}
            Entry::Occupied(_) => return Err(unavailable("Conflicting identities for a terminal revocation")),
        }
        Ok(())
    }

    /// Return all new facts in canonical principal order. The observation can
    /// overlap an ingestion that already advanced this predecessor.
    pub fn delta<'a>(&self, observed: &'a Self) -> Result<Vec<&'a TerminalPrincipalRevocation>> {
        if self.cell != observed.cell {
            return Err(unavailable("A terminal revocation observation belongs to another cell"));
        }
        let mut new_rows = Vec::new();
        for row in observed.rows() {
            match self.get(&row.principal()) {
                None => new_rows.push(row),
                Some(known) if known == row => {}
                Some(_) => return Err(unavailable("Conflicting identities for a terminal revocation")),
            }
        }
        Ok(new_rows)
    }
}

fn unavailable(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), message)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(principal: u8, id: u128) -> TerminalPrincipalRevocation {
        TerminalPrincipalRevocation::new("cell-one".into(), [principal; 32], Uuid::from_u128(id)).unwrap()
    }

    #[test]
    fn revocation_delta_uses_the_deciding_predecessor_and_keeps_canonical_order() {
        let mut predecessor = PrincipalRevocations::empty("cell-one".into());
        predecessor.observe(row(3, 3)).unwrap();
        predecessor.observe(row(2, 2)).unwrap();
        let mut observed = PrincipalRevocations::empty("cell-one".into());
        observed.observe(row(4, 4)).unwrap();
        observed.observe(row(2, 2)).unwrap();
        observed.observe(row(1, 1)).unwrap();
        let delta = predecessor.delta(&observed).unwrap();
        assert_eq!(delta, [&row(1, 1), &row(4, 4)]);
        for new_row in delta { predecessor.observe(new_row.clone()).unwrap(); }
        assert_eq!(predecessor.get(&[3; 32]), Some(&row(3, 3)));
        assert!(predecessor.delta(&observed).unwrap().is_empty());
    }

    #[test]
    fn conflicting_or_foreign_terminal_revocations_cannot_change_the_fold() {
        let mut predecessor = PrincipalRevocations::empty("cell-one".into());
        predecessor.observe(row(2, 2)).unwrap();
        let mut observed = PrincipalRevocations::empty("cell-one".into());
        observed.observe(row(1, 1)).unwrap();
        observed.observe(row(2, 3)).unwrap();
        assert!(predecessor.delta(&observed).is_err());
        assert!(predecessor.observe(row(2, 3)).is_err());
        let foreign = PrincipalRevocations::empty("cell-two".into());
        assert!(predecessor.delta(&foreign).is_err());
        assert!(predecessor.get(&[1; 32]).is_none());
        assert_eq!(predecessor.get(&[2; 32]), Some(&row(2, 2)));
    }
}
