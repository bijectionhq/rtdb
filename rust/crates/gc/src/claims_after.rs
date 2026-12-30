//! The upload claims of a database, listed after the time reading that judges their leases.
//!
//! A job moves the end of its lease only while the former end is still ahead, and only after every upload has its claim to the
//! new end. So a listing that began after a reading found the former end passed names the new claims, or no job can count on
//! them. In the other order a claim written between the listing and the reading would be missed, and an upload that a job is
//! about to name would be deleted. [`ClaimsAfter::list`] takes the reading before it asks for the list, and nothing else
//! makes one, so no caller can judge a lease by a later reading.

use std::{collections::BTreeMap, ops::Deref};

use rtdb_blob::Listing;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_reclaim_ledger::collection::{Claim, CollectionRecords};
use {rtdb_value::error::Result, rtdb_domain::lapse::WitnessedLower};
use uuid::Uuid;

type Claims = Listing<BTreeMap<ObjectKey, Vec<Claim>>>;

pub struct ClaimsAfter {
    lower: Option<WitnessedLower>,
    claims: Claims,
}

impl ClaimsAfter {
    /// The claims of `database`, asked for after `lower` was read. Without a reading no lease counts as lapsed.
    pub async fn list(records: &CollectionRecords<'_>, database: Uuid, lower: Option<WitnessedLower>) -> Result<Self> {
        let claims = records.claims_listing(database).await?;
        Ok(Self { lower, claims })
    }

    /// The reading that the claims were listed after. Only it may judge their leases.
    pub fn lower(&self) -> Option<WitnessedLower> { self.lower }
}

impl Deref for ClaimsAfter {
    type Target = Claims;
    fn deref(&self) -> &Claims { &self.claims }
}
