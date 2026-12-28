//! Terminal Control facts at their first position in this database's log.

#[path = "principal_revocations_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod principal_revocations_step;

use std::sync::Arc;

use prost::Message;
use rtdb_storage_encoding::{coord::Version, hash::Digest, schema::{Schema, SchemaId}};
use rtdb_value::error::{Anomaly, Result};
use rtdb_domain::principal_revocation::{PrincipalRevocations, RevocationRows, Taken, TerminalPrincipalRevocation};
use uuid::Uuid;

use crate::{proto, schemas::*};
use super::DbHead;
use principal_revocations_step::{addition, may_follow, names_row, neighbours_climb, preserves, required, states_rows};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TrustRevocations(Arc<[TerminalPrincipalRevocation]>);

impl TrustRevocations {
    pub fn new(rows: Vec<TerminalPrincipalRevocation>) -> Result<Option<Self>> {
        if !rtdb_storage_encoding::rows::climbs(&rows, neighbours) {
            return Err(invalid());
        }
        Ok(states_rows(rows.len()).then_some(Self(rows.into())))
    }

    pub fn rows(&self) -> &[TerminalPrincipalRevocation] { &self.0 }
}

fn neighbours(left: &TerminalPrincipalRevocation, right: &TerminalPrincipalRevocation) -> bool {
    neighbours_climb(left.cell() == right.cell(), &left.principal(), &right.principal())
}

/// The rows of one cell, each with its first position in this log.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PrincipalRevocationCheckpoint(Arc<RevocationRows<Version>>);

impl PrincipalRevocationCheckpoint {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn get(&self, principal: &Digest) -> Option<&TerminalPrincipalRevocation> {
        self.0.get(principal).map(|(row, _)| row)
    }

    pub fn receipt(&self, principal: &Digest) -> Option<(&TerminalPrincipalRevocation, Version)> {
        self.0.get(principal).map(|(row, at)| (row, *at))
    }

    pub fn delta(&self, view: &PrincipalRevocations) -> Result<Option<TrustRevocations>> {
        if !self.0.rows().all(|(held, _)| preserves(view.get(&held.principal()).map(|row| row == held))) {
            let kind = rtdb_value::error::Kind::Unavailable(rtdb_value::error::UnavailableKind::Unavailable);
            return Err(Anomaly::from_code(kind.code(), "The terminal revocation observation does not cover the ordered predecessor"));
        }
        TrustRevocations::new(view.rows().filter_map(|row| addition(self.get(&row.principal()), row)).cloned().collect())
    }

    pub(super) fn fold(&mut self, edit: &TrustRevocations, at: Version) -> Result<()> {
        self.extend(edit.rows().iter().cloned(), at)
    }

    fn extend(&mut self, rows: impl IntoIterator<Item = TerminalPrincipalRevocation>, at: Version) -> Result<()> {
        let mut next = self.clone();
        let held = Arc::make_mut(&mut next.0);
        // The first row of all says of which cell the others have to be.
        let mut cell = held.rows().next().map(|(known, _)| known.cell().to_owned());
        for row in rows {
            let cell = cell.get_or_insert_with(|| row.cell().to_owned());
            if held.take(cell, row, at) != Taken::Held { return Err(invalid()); }
        }
        *self = next;
        Ok(())
    }

    pub(super) fn inherited(&self, opening: Version) -> Self {
        Self(Arc::new(self.0.all_at(opening)))
    }
}

impl Schema for PrincipalRevocationCheckpoint {
    const NAME: &'static str = PRINCIPAL_REVOCATION_CHECKPOINT_NAME;
    const ID: SchemaId = PRINCIPAL_REVOCATION_CHECKPOINT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::PrincipalRevocationCheckpoint {
            rows: self.0.rows().map(|(row, at)| proto::PrincipalRevocationAt {
                row: Some(to_wire(row)), position: Some(at.0),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::PrincipalRevocationCheckpoint::decode(bytes).map_err(|_| invalid())?;
        let mut held = RevocationRows::new();
        let mut last: Option<(String, Digest)> = None;
        for entry in wire.rows {
            let row = from_wire(required(entry.row).map_err(|()| invalid())?)?;
            let at = Version(required(entry.position).map_err(|()| invalid())?);
            let principal = row.principal();
            if !may_follow(last.as_ref().map(|(_, last)| last), &principal) { return Err(invalid()); }
            let cell = last.map_or_else(|| row.cell().to_owned(), |(cell, _)| cell);
            if held.take(&cell, row, at) != Taken::Held { return Err(invalid()); }
            last = Some((cell, principal));
        }
        if !states_rows(held.rows().len()) { return Err(invalid()); }
        Ok(Self(Arc::new(held)))
    }
}

impl DbHead {
    pub fn principal_revocations(&self) -> &PrincipalRevocationCheckpoint { &self.index.revocations }

    pub fn with_trust_revocations(&self, edit: &TrustRevocations, at: Version) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().revocations.fold(edit, at)?;
        Ok(next)
    }
}

fn to_wire(row: &TerminalPrincipalRevocation) -> proto::PrincipalRevocation {
    proto::PrincipalRevocation {
        cell: row.cell().to_owned(), principal: row.principal().to_vec(), revocation_id: row.revocation_id().as_bytes().to_vec(),
    }
}

fn from_wire(row: proto::PrincipalRevocation) -> Result<TerminalPrincipalRevocation> {
    if !names_row(row.principal.len(), row.revocation_id.len()) { return Err(invalid()); }
    let principal = row.principal.try_into().map_err(|_| invalid())?;
    let id = Uuid::from_slice(&row.revocation_id).map_err(|_| invalid())?;
    TerminalPrincipalRevocation::new(row.cell, principal, id)
}

fn invalid() -> Anomaly {
    Anomaly::from_code(
        rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
        "Invalid or conflicting terminal revocation evidence",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn revocation_checkpoint_keeps_the_first_local_position() -> Result<()> {
        let row = TerminalPrincipalRevocation::new("cell".into(), [1; 32], Uuid::from_u128(1))?;
        let edit = TrustRevocations::new(vec![row.clone()])?.unwrap();
        let mut checkpoint = PrincipalRevocationCheckpoint::default();
        checkpoint.fold(&edit, Version(8))?;
        checkpoint.fold(&edit, Version(9))?;
        let reopened = PrincipalRevocationCheckpoint::try_decode(&checkpoint.encode()?)?;
        assert_eq!(reopened.receipt(&row.principal()), Some((&row, Version(8))));
        assert_eq!(reopened.inherited(Version(12)).receipt(&row.principal()), Some((&row, Version(12))));

        let conflicting = TerminalPrincipalRevocation::new("cell".into(), row.principal(), Uuid::from_u128(2))?;
        let conflicting = TrustRevocations::new(vec![conflicting])?.unwrap();
        assert!(checkpoint.fold(&conflicting, Version(10)).is_err());
        assert_eq!(checkpoint, reopened);
        Ok(())
    }

    #[test]
    fn a_reopened_revocation_checkpoint_requires_every_ordered_row_in_the_observation() -> Result<()> {
        let known = TerminalPrincipalRevocation::new("cell".into(), [1; 32], Uuid::from_u128(1))?;
        let new = TerminalPrincipalRevocation::new("cell".into(), [2; 32], Uuid::from_u128(2))?;
        let conflicting = TerminalPrincipalRevocation::new("cell".into(), [1; 32], Uuid::from_u128(3))?;
        let mut held = PrincipalRevocationCheckpoint::default();
        held.fold(&TrustRevocations::new(vec![known.clone()])?.unwrap(), Version(8))?;
        let held = PrincipalRevocationCheckpoint::try_decode(&held.encode()?)?;
        for held in [held.clone(), held.inherited(Version(12))] {
            let mut observed = PrincipalRevocations::empty("cell".into());
            assert!(held.delta(&observed).is_err());
            observed.observe(new.clone())?;
            assert!(held.delta(&observed).is_err());
            let mut conflicting_view = observed.clone();
            conflicting_view.observe(conflicting.clone())?;
            assert!(held.delta(&conflicting_view).is_err());
            observed.observe(known.clone())?;
            let delta = held.delta(&observed)?.unwrap();
            assert_eq!(delta.rows(), std::slice::from_ref(&new));
            let mut advanced = held.clone();
            advanced.fold(&delta, Version(15))?;
            assert_eq!(advanced.receipt(&known.principal()), held.receipt(&known.principal()));
            assert_eq!(advanced.receipt(&new.principal()), Some((&new, Version(15))));
            assert_eq!(advanced.delta(&observed)?, None);
            assert!(held.delta(&PrincipalRevocations::empty("other-cell".into())).is_err());
        }
        Ok(())
    }
}
