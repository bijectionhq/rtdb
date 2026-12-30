//! The metadata a transaction's entry sets beside its rows, as the owner sections the head folds ahead of its batch
//! (Pass B §3.4): the table definitions it sets, then the scoped hold it takes or releases. The writer builds both from
//! the staged write that resolved them, so a hold names its publication row by the oid and iid that write keyed it at.

#[path = "edits_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod edits_step;

use prost::Message;
use rtdb_storage_encoding::schema::{Schema, SchemaId};
use rtdb_storage_encoding::id::Iid;
use {rtdb_value::{error::Result, timestamp::Timestamp}, rtdb_storage_encoding::id::{EntityId, TableRef}};

use rtdb_fold_contract::scoped_hold::{ExpiresAt, HoldFloor, HoldRequest, WrittenAt, PublicationAddress, PublicationRow, ScopedHold, ScopedHoldCommand};
use crate::{
    branch_table::BranchTable,
    proto,
    schemas::{SCOPED_HOLD_EDIT_ID, SCOPED_HOLD_EDIT_NAME, TABLE_DEFINITIONS_ID, TABLE_DEFINITIONS_NAME},
};

use super::{
    Addresses,
    hold_and_mask_fields::{self as fields, EditFields, EditRow, ReleaseFields, ReleaseRow, RetainFields, RetainRow},
    snapshot_refusal::{invalid, malformed, SNAPSHOT},
    snapshots::{basis, basis_entry, decode_branch_table, encode_branch_table},
};

/// The definitions one transaction sets, in its order, each folded at the entry's cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TableDefinitions {
    /// The history floor of the head the transaction was decided over, below which a full definition history evicts.
    pub floor: Timestamp,
    pub defines: Vec<(TableRef, BranchTable)>,
}

impl Schema for TableDefinitions {
    const NAME: &'static str = TABLE_DEFINITIONS_NAME;
    const ID: SchemaId = TABLE_DEFINITIONS_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        Ok(proto::TableDefinitions {
            floor: edits_step::definition_floor(self.floor.0),
            defines: self.defines.iter().map(|(table, definition)| {
                let (table_schema, table_name) = edits_step::table_fields(table.schema.clone(), table.table.clone());
                proto::TableDefine { table_schema, table_name, definition: Some(encode_branch_table(definition)) }
            }).collect(),
        }.encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let section = proto::TableDefinitions::decode(bytes).map_err(malformed)?;
        let defines = section.defines.into_iter().map(|define| {
            let table = TableRef::new(SNAPSHOT.required(define.table_schema, "a defined table's schema")?, SNAPSHOT.required(define.table_name, "a defined table's name")?);
            let definition = decode_branch_table(&table, SNAPSHOT.required(define.definition, "a table definition")?)?;
            Ok((table, definition))
        }).collect::<Result<Vec<_>>>()?;
        if !edits_step::has_definitions(defines.len()) {
            return Err(invalid("A definitions section sets no definition"));
        }
        Ok(Self { floor: Timestamp(SNAPSHOT.required(section.floor, "the definitions' history floor")?), defines })
    }
}

/// The scoped hold one transaction takes or releases, observed at `observed_at` under the history floor `floor`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedHoldEdit {
    pub observed_at: Timestamp,
    pub floor: HoldFloor,
    pub change: HoldChange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HoldChange {
    /// Takes `request`, whose publication row the staged write's catalog keyed at `address`.
    Retain { request: HoldRequest, address: PublicationAddress },
    Release { id: [u8; 16], owner: [u8; 32] },
}

impl ScopedHoldEdit {
    /// The edit `command` makes, its publication row keyed over `addresses`, the catalog of the write that carries it;
    /// a retain without one faults, as a control record names no row.
    pub fn resolve(command: &ScopedHoldCommand, observed_at: Timestamp, floor: HoldFloor, addresses: Option<&Addresses<'_>>) -> Result<Self> {
        let change = match command {
            ScopedHoldCommand::Retain(request) => {
                let addresses = edits_step::retain_catalog(addresses).map_err(|()| crate::history::limits::unaddressed())?;
                let PublicationRow { table, id } = &request.publication;
                HoldChange::Retain {
                    request: request.clone(),
                    address: PublicationAddress { table: addresses.oid(table)?, iid: addresses.iid(table, id) },
                }
            }
            ScopedHoldCommand::Release { id, owner } => HoldChange::Release { id: *id, owner: *owner },
        };
        Ok(Self { observed_at, floor, change })
    }

    /// The command this edit carries out, its publication row as the request named it.
    pub fn command(&self) -> ScopedHoldCommand {
        match &self.change {
            HoldChange::Retain { request, .. } => ScopedHoldCommand::Retain(request.clone()),
            HoldChange::Release { id, owner } => ScopedHoldCommand::Release { id: *id, owner: *owner },
        }
    }

    /// The hold a retain folds: its request with the publication row at its keyed address.
    pub(crate) fn held(request: &HoldRequest, address: PublicationAddress) -> ScopedHold {
        ScopedHold {
            id: request.id, owner: request.owner, basis: request.basis, valid_at: request.valid_at,
            expires_at: request.expires_at, publication: address, publication_written: request.publication_written,
        }
    }
}

impl Schema for ScopedHoldEdit {
    const NAME: &'static str = SCOPED_HOLD_EDIT_NAME;
    const ID: SchemaId = SCOPED_HOLD_EDIT_ID;

    fn encode(&self) -> Result<Vec<u8>> {
        let command = match &self.change {
            HoldChange::Retain { request, address } => {
                let (valid_at, expires_at) = edits_step::retain_clock(request.valid_at.0, request.expires_at.0.0);
                let publication = &request.publication;
                let (table_schema, table_name) = edits_step::table_fields(publication.table.schema.clone(), publication.table.table.clone());
                let (table, iid) = edits_step::publication_fields(address.table, address.iid.0.to_vec());
                proto::scoped_hold_edit::Command::Retain(fields::retain_message(RetainRow {
                    id: request.id.to_vec(),
                    owner: request.owner.to_vec(),
                    basis: basis_entry(request.basis),
                    valid_at,
                    expires_at,
                    row: proto::HoldPublicationRow { table_schema, table_name, id: Some(publication.id.handle_bytes()) },
                    address: proto::PublicationAddressEntry { table, iid },
                    publication_written: basis_entry(request.publication_written.0),
                }))
            }
            HoldChange::Release { id, owner } => proto::scoped_hold_edit::Command::Release(fields::release_message(ReleaseRow {
                id: id.to_vec(),
                owner: owner.to_vec(),
            })),
        };
        let (observed_at, floor) = edits_step::edit_clock(self.observed_at.0, self.floor.0.0);
        Ok(fields::edit_message(EditRow { observed_at, floor, command }).encode_to_vec())
    }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        let EditFields { observed_at, floor, command } = fields::edit(proto::ScopedHoldEdit::decode(bytes).map_err(malformed)?);
        let change = match SNAPSHOT.required(command, "a scoped hold's command")? {
            proto::scoped_hold_edit::Command::Retain(retain) => {
                let RetainFields { id, owner, basis: kept, valid_at, expires_at, row, address, publication_written } = fields::retain(retain);
                let row = SNAPSHOT.required(row, "a scoped hold's publication row")?;
                let address = SNAPSHOT.required(address, "a scoped hold's publication address")?;
                let id = SNAPSHOT.fixed::<16>(id, "a scoped hold")?;
                let owner = SNAPSHOT.fixed::<32>(owner, "a scoped hold's owner")?;
                let kept = basis(kept)?;
                let (valid_at, expires_at) = edits_step::read_times(
                    SNAPSHOT.required(valid_at, "a scoped hold's valid time"),
                    SNAPSHOT.required(expires_at, "a scoped hold's expiry"),
                )?;
                HoldChange::Retain {
                    request: HoldRequest {
                        id, owner, basis: kept,
                        valid_at: Timestamp(valid_at),
                        expires_at: ExpiresAt(Timestamp(expires_at)),
                        publication: PublicationRow {
                            table: TableRef::new(
                                SNAPSHOT.required(row.table_schema, "a publication row's table schema")?,
                                SNAPSHOT.required(row.table_name, "a publication row's table name")?,
                            ),
                            id: EntityId::from_handle_bytes(&SNAPSHOT.required(row.id, "a publication row's id")?)?,
                        },
                        publication_written: WrittenAt(basis(publication_written)?),
                    },
                    address: PublicationAddress {
                        table: SNAPSHOT.required(address.table, "a scoped hold's publication table")?,
                        iid: Iid(SNAPSHOT.fixed::<16>(address.iid, "a scoped hold's publication row")?),
                    },
                }
            }
            proto::scoped_hold_edit::Command::Release(release) => {
                let ReleaseFields { id, owner } = fields::release(release);
                HoldChange::Release {
                    id: SNAPSHOT.fixed::<16>(id, "a released scoped hold")?,
                    owner: SNAPSHOT.fixed::<32>(owner, "a released scoped hold's owner")?,
                }
            }
        };
        let (observed_at, floor) = edits_step::read_times(
            SNAPSHOT.required(observed_at, "a scoped hold's observation time"),
            SNAPSHOT.required(floor, "a scoped hold's history floor"),
        )?;
        Ok(Self { observed_at: Timestamp(observed_at), floor: HoldFloor(Timestamp(floor)), change })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_storage_encoding::coord::Cut as Basis;

    use super::*;

    fn request() -> HoldRequest {
        HoldRequest {
            id: [1; 16], owner: [2; 32], basis: Basis::new([3; 16], 4), valid_at: Timestamp(5), expires_at: ExpiresAt(Timestamp(6)),
            publication: PublicationRow { table: TableRef::new("public", "docs"), id: EntityId::String("d1".into()) },
            publication_written: WrittenAt(Basis::new([3; 16], 2)),
        }
    }

    #[test]
    fn a_definitions_section_round_trips_in_order_and_refuses_an_empty_or_unfloored_one() {
        let section = TableDefinitions {
            floor: Timestamp(7),
            defines: vec![
                (TableRef::new("public", "b"), BranchTable::default()),
                (TableRef::new("public", "a"), BranchTable { erasable: true, ..BranchTable::default() }),
            ],
        };
        assert_eq!(TableDefinitions::try_decode(&section.encode().unwrap()).unwrap(), section);
        assert!(TableDefinitions::try_decode(&proto::TableDefinitions { floor: Some(7), defines: vec![] }.encode_to_vec()).is_err());
        let unfloored = proto::TableDefinitions { floor: None, ..proto::TableDefinitions::decode(section.encode().unwrap().as_slice()).unwrap() };
        assert!(TableDefinitions::try_decode(&unfloored.encode_to_vec()).is_err());
    }

    #[test]
    fn a_hold_section_round_trips_its_request_and_keyed_address_and_refuses_a_missing_command() {
        let retain = ScopedHoldEdit {
            observed_at: Timestamp(10), floor: HoldFloor(Timestamp(5)),
            change: HoldChange::Retain { request: request(), address: PublicationAddress { table: 9, iid: Iid([8; 16]) } },
        };
        assert_eq!(ScopedHoldEdit::try_decode(&retain.encode().unwrap()).unwrap(), retain);
        assert_eq!(retain.command(), ScopedHoldCommand::Retain(request()));
        let release = ScopedHoldEdit { observed_at: Timestamp(20), floor: HoldFloor(Timestamp(50)), change: HoldChange::Release { id: [1; 16], owner: [2; 32] } };
        assert_eq!(ScopedHoldEdit::try_decode(&release.encode().unwrap()).unwrap(), release);
        let bare = proto::ScopedHoldEdit { observed_at: Some(1), floor: Some(1), command: None };
        assert!(ScopedHoldEdit::try_decode(&bare.encode_to_vec()).is_err());
    }

    #[test]
    fn a_retain_without_the_carrying_write_s_catalog_faults() {
        let refused = ScopedHoldEdit::resolve(&ScopedHoldCommand::Retain(request()), Timestamp(10), HoldFloor(Timestamp(5)), None).unwrap_err();
        assert_eq!(refused.code, crate::history::limits::unaddressed().code);
        let release = ScopedHoldCommand::Release { id: [1; 16], owner: [2; 32] };
        assert_eq!(ScopedHoldEdit::resolve(&release, Timestamp(10), HoldFloor(Timestamp(5)), None).unwrap().command(), release);
    }
}
