use rtdb_catalog::Decision;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, id::TableRef};

/// A decision at the paged catalog boundary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BoundedCatalogDecision {
    Table(Decision),
    /// A physical allocation limit, never an unchanged replay decision.
    PageSpaceExhausted,
    /// The table's leaf pages must be loaded with `BoundedCatalog::tries` before deciding.
    NotResident(TableRef),
    /// No transaction registered the table.
    Unregistered(TableRef),
    /// The registry holds no table for this oid.
    UnregisteredOid(u32),
    /// The catalog holds no pending or composed merge for this place.
    MergeNotPending(Version),
    MergeConflict(Version),
}

impl From<Decision> for BoundedCatalogDecision {
    fn from(decision: Decision) -> Self {
        Self::Table(decision)
    }
}

impl BoundedCatalogDecision {
    pub(super) fn into_table(self) -> Result<Decision> {
        match self {
            Self::Table(decision) => Ok(decision),
            Self::PageSpaceExhausted => Err(PageLimit.into()),
            Self::NotResident(table) => Err(Anomaly::from_code(crate::errors::CATALOG_NOT_RESIDENT,
                format!("The catalog has not loaded the leaf pages for {table:?}"))),
            Self::Unregistered(table) => Err(Anomaly::from_code(crate::errors::UNREGISTERED_TABLE,
                format!("The catalog has no registration for {table:?}"))),
            Self::UnregisteredOid(oid) => Err(Anomaly::from_code(crate::errors::UNREGISTERED_TABLE,
                format!("The catalog has no table for oid {oid}"))),
            Self::MergeConflict(place) => Err(Anomaly::from_code(crate::errors::MERGE_COMPOSE,
                format!("The merge at {place:?} conflicts with its frozen source"))),
            Self::MergeNotPending(place) => Err(Anomaly::from_code(crate::errors::MERGE_COMPOSE,
                format!("The catalog has no pending merge for {place:?}"))),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogRefusal(pub BoundedCatalogDecision);

#[derive(Debug)]
pub(super) struct PageLimit;

pub(super) type PageAllocation<T> = std::result::Result<T, PageLimit>;

impl From<PageLimit> for CatalogRefusal {
    fn from(_: PageLimit) -> Self { Self(BoundedCatalogDecision::PageSpaceExhausted) }
}

impl From<PageLimit> for Anomaly {
    fn from(_: PageLimit) -> Self {
        Self::from_code(crate::errors::PAGE_NUMBERS, "The catalog has exhausted its 62-bit page number space")
    }
}

impl From<Decision> for CatalogRefusal {
    fn from(decision: Decision) -> Self {
        Self(decision.into())
    }
}

impl From<rtdb_catalog::CatalogRefusal> for CatalogRefusal {
    fn from(refusal: rtdb_catalog::CatalogRefusal) -> Self {
        refusal.0.into()
    }
}
