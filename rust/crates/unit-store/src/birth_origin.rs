//! Birth record storage and family origin reads, below `lineage` and `birth_records`.

use rtdb_unit_contract::{error::Error as StorageError, key::ObjectKey};
use rtdb_store::ObjectRead;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use crate::{
    passthrough::{Passthrough, unframed},
    unit_store::UnitStore,
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stored;

pub(crate) const FAMILY_FORMAT: u8 = 3;

#[derive(Clone, Copy)]
pub(crate) enum FamilyBirth {
    Root(Uuid),
    Member(Uuid),
}

impl FamilyBirth {
    pub(crate) fn founder(self) -> Uuid {
        match self { Self::Root(founder) | Self::Member(founder) => founder }
    }

    pub(crate) fn encode(self) -> Vec<u8> {
        rtdb_value::codec::image(&match self {
            Self::Member(founder) => stored::FamilyBirth::Member(founder.into_bytes()),
            Self::Root(founder) => stored::FamilyBirth::Root(founder.into_bytes()),
        })
    }

    pub(crate) fn decode(body: &[u8]) -> Option<Self> {
        Some(match rtdb_value::codec::read_image(body).ok()? {
            stored::FamilyBirth::Member(founder) => Self::Member(Uuid::from_bytes(founder)),
            stored::FamilyBirth::Root(founder) => Self::Root(Uuid::from_bytes(founder)),
        })
    }
}

/// How a database came into this storage domain, by its birth record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Origin {
    Founder,
    /// It inherits a fork family founded in another Cell: a regional replacement, or a successor that reads the imported
    /// catalog of one and lists it among its ancestors.
    Abroad,
    /// Another database of this storage domain bore it.
    Member,
}

pub(crate) fn record(database: Uuid) -> Result<Passthrough> {
    Ok(Passthrough::birth_record(database)?)
}

pub(crate) fn record_key(database: Uuid) -> Result<ObjectKey> {
    Ok(record(database)?.key().clone())
}

pub async fn has_birth(store: &UnitStore, database: Uuid) -> Result<bool> {
    match store.head_fresh(&record_key(database)?).await {
        Ok(_) => Ok(true),
        Err(StorageError::MissingObject(_)) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(crate) async fn read_birth(store: &UnitStore, database: Uuid) -> Result<Option<FamilyBirth>> {
    match store.read_object(&record_key(database)?, ObjectRead::Fresh).await {
        Ok(bytes) => {
            let body = unframed(&bytes, FAMILY_FORMAT, rtdb_unit_contract::errors::BIRTH_RECORD_FORMAT, "A family birth record")?;
            FamilyBirth::decode(body).map(Some)
                .ok_or_else(|| Anomaly::from_code(rtdb_unit_contract::errors::BIRTH_RECORD, format!("The birth record of {database} is malformed")))
        }
        Err(StorageError::MissingObject(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// `None` for a database that was never born here, or whose disposal removed the record.
pub(crate) async fn origin(store: &UnitStore, database: Uuid) -> Result<Option<Origin>> {
    Ok(read_birth(store, database).await?.map(|birth| match birth {
        FamilyBirth::Root(founder) if database == founder => Origin::Founder,
        FamilyBirth::Root(_) => Origin::Abroad,
        FamilyBirth::Member(_) => Origin::Member,
    }))
}

pub(crate) async fn delete_birth_record(store: &UnitStore, database: Uuid) -> Result<()> {
    crate::passthrough::delete_missing_ok(store, &record_key(database)?).await
}
