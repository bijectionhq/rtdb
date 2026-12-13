//! Terminal Control facts at their first position in this database's log.

use std::{collections::{BTreeMap, btree_map::Entry}, sync::Arc};

use prost::Message;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    hash::Digest,
    principal_revocation::{PrincipalRevocations, TerminalPrincipalRevocation},
    schema::{Schema, SchemaId},
};
use uuid::Uuid;

use crate::{proto, schemas::*};
use super::DbHead;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TrustRevocations(Arc<[TerminalPrincipalRevocation]>);

impl TrustRevocations {
    pub fn new(rows: Vec<TerminalPrincipalRevocation>) -> Result<Option<Self>> {
        if rows.windows(2).any(|pair| pair[0].cell() != pair[1].cell()
            || pair[0].principal() >= pair[1].principal()) {
            return Err(invalid());
        }
        Ok((!rows.is_empty()).then_some(Self(rows.into())))
    }

    pub fn rows(&self) -> &[TerminalPrincipalRevocation] { &self.0 }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PrincipalRevocationCheckpoint(Arc<BTreeMap<Digest, (TerminalPrincipalRevocation, Version)>>);

impl PrincipalRevocationCheckpoint {
    pub fn is_empty(&self) -> bool { self.0.is_empty() }

    pub fn get(&self, principal: &Digest) -> Option<&TerminalPrincipalRevocation> {
        self.0.get(principal).map(|(row, _)| row)
    }

    pub fn receipt(&self, principal: &Digest) -> Option<(&TerminalPrincipalRevocation, Version)> {
        self.0.get(principal).map(|(row, at)| (row, *at))
    }

    pub fn delta(&self, view: &PrincipalRevocations) -> Result<Option<TrustRevocations>> {
        if self.0.values().next().is_some_and(|(known, _)| known.cell() != view.cell()) {
            return Err(invalid());
        }
        let mut rows = Vec::new();
        for row in view.rows() {
            match self.get(&row.principal()) {
                None => rows.push(row.clone()),
                Some(known) if known == row => {}
                Some(_) => return Err(invalid()),
            }
        }
        TrustRevocations::new(rows)
    }

    pub(super) fn fold(&mut self, edit: &TrustRevocations, at: Version) -> Result<()> {
        self.extend(edit.rows().iter().cloned(), at)
    }

    fn extend(&mut self, rows: impl IntoIterator<Item = TerminalPrincipalRevocation>, at: Version) -> Result<()> {
        let mut next = self.clone();
        let held = Arc::make_mut(&mut next.0);
        for row in rows {
            if held.values().next().is_some_and(|(known, _)| known.cell() != row.cell()) {
                return Err(invalid());
            }
            match held.entry(row.principal()) {
                Entry::Vacant(slot) => { slot.insert((row, at)); }
                Entry::Occupied(slot) if slot.get().0 == row => {}
                Entry::Occupied(_) => return Err(invalid()),
            }
        }
        *self = next;
        Ok(())
    }

    pub(super) fn inherited(&self, opening: Version) -> Self {
        Self(Arc::new(self.0.iter().map(|(principal, (row, _))| (*principal, (row.clone(), opening))).collect()))
    }
}

impl Schema for PrincipalRevocationCheckpoint {
    const NAME: &'static str = PRINCIPAL_REVOCATION_CHECKPOINT_NAME;
    const ID: SchemaId = PRINCIPAL_REVOCATION_CHECKPOINT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::PrincipalRevocationCheckpoint {
            rows: self.0.values().map(|(row, at)| proto::PrincipalRevocationAt {
                row: Some(to_wire(row)), position: Some(at.0),
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let wire = proto::PrincipalRevocationCheckpoint::decode(bytes).map_err(|_| invalid())?;
        let mut entries: BTreeMap<Digest, (TerminalPrincipalRevocation, Version)> = BTreeMap::new();
        for entry in wire.rows {
            let row = from_wire(entry.row.ok_or_else(invalid)?)?;
            let at = Version(entry.position.ok_or_else(invalid)?);
            if entries.last_key_value().is_some_and(|(principal, (previous, _))|
                *principal >= row.principal() || previous.cell() != row.cell())
            {
                return Err(invalid());
            }
            entries.insert(row.principal(), (row, at));
        }
        if entries.is_empty() { return Err(invalid()); }
        Ok(Self(Arc::new(entries)))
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
}
