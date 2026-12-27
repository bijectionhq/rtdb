//! The last word on an erase of an ended issuer whose receipt can not be made ([`UnprovenErase`]).
//!
//! It stands beside the receipts ([`crate::purge_archive`]) and outlives the issuer as they do. The first one that is stored
//! stays. The receipt is given up at its own register before ([`crate::purge_archive::PurgeArchive::give_up`]), so an erase
//! has a receipt or this record and never both.

use std::collections::BTreeSet;


use rtdb_register_schema::register::{GrantClass, RegisterFamily, RegisterKey, WriteDiscipline};

const FAMILY: RegisterFamily = RegisterFamily::new(
    GrantClass::DomainMutable, WriteDiscipline::CreateOnly, rtdb_register_schema::register_owner!(), "erase-unproven", 1,
);

use rtdb_store::register::{RegisterStore, unsettled};
use rtdb_typed_model::purge::MissingLine;
use rtdb_value::{coord::{DatabaseId, TimedCut}, error::{Anomaly, Code, FaultKind, Kind, Result}, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const UNPROVEN_ERASE: Code = Code::new("rtdb.erasure/unproven-erase", Kind::Fault(FaultKind::CorruptObject));

/// What is kept of an erase that was carried out and can not be proved.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnprovenErase {
    pub erased: TimedCut,
    pub requested_at: Option<Timestamp>,
    pub target: Timestamp,
    pub erase_by: Timestamp,
    pub erase_ordinals: BTreeSet<u32>,
    /// How many copies the erase made in `rtdb.held`.
    pub retained_copies: u64,
    /// Never empty.
    pub missing: BTreeSet<MissingLine>,
}

impl UnprovenErase {
    fn check(&self, issuer: Uuid, position: u64) -> Result<()> {
        if !crate::finished::unproven_erase_valid(
            self.erased.basis.database_id() == DatabaseId::from_uuid(issuer).0,
            self.erased.basis.position() == position,
            !self.missing.is_empty(),
        ) {
            return Err(Anomaly::from_code(UNPROVEN_ERASE, "The record of an unproven erase names another erase or no missing line"));
        }
        Ok(())
    }
}

/// Passive access to the records. Each is written once.
pub struct UnprovenErases<'a> {
    registers: &'a RegisterStore,
    domain: &'a str,
}

impl<'a> UnprovenErases<'a> {
    pub(crate) fn new(registers: &'a RegisterStore, domain: &'a str) -> Self { Self { registers, domain } }

    fn key(&self, issuer: Uuid, position: u64) -> Result<RegisterKey> {
        FAMILY.key(self.domain, &[&issuer.simple().to_string(), &format!("{position:016x}")])
    }

    pub async fn read(&self, issuer: Uuid, position: u64) -> Result<Option<UnprovenErase>> {
        let Some(record) = self.registers.family::<UnprovenErase>(FAMILY).read(&self.key(issuer, position)?).await? else { return Ok(None) };
        record.value.check(issuer, position)?;
        Ok(Some(record.value))
    }

    /// Stores `erase` where nothing stands. A record that stands already stays as it is.
    pub async fn record(&self, issuer: Uuid, position: u64, erase: &UnprovenErase) -> Result<()> {
        erase.check(issuer, position)?;
        let key = self.key(issuer, position)?;
        if self.registers.family::<UnprovenErase>(FAMILY).create(&key, erase).await?.applied().is_some() || self.read(issuer, position).await?.is_some() {
            return Ok(());
        }
        Err(unsettled(key.as_str()))
    }
}
