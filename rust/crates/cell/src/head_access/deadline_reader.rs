//! Whose row deadlines a capability may list.

use std::collections::BTreeMap;

use logkeeper_effects::WallTime;
use rtdb_domain::tenant::TenantMember;
use rtdb_trust::{capability::AccessTarget, rights::Right, trust_roots::AdmittedCapability};
use rtdb_value::error::Result;

use super::{ArmedDueGate, Db, FiredDue, FiredDueGate, HeadAccess};

/// Lists a due only where the capability reads the feed of its database, which covers every table and purpose there.
pub struct DeadlineReader<'a> {
    access: &'a HeadAccess,
    capability: &'a AdmittedCapability,
    member: Option<TenantMember<'a>>,
    now: WallTime,
    readable: BTreeMap<Db, bool>,
}

impl HeadAccess {
    /// The gate of one listing for `capability`, held by `member` of its tenant, which judges every database at `now` and once.
    pub fn deadline_reader<'a>(
        &'a self, capability: &'a AdmittedCapability, member: Option<TenantMember<'a>>, now: WallTime,
    ) -> DeadlineReader<'a> {
        DeadlineReader { access: self, capability, member, now, readable: BTreeMap::new() }
    }
}

impl DeadlineReader<'_> {
    async fn reads(&mut self, db: Db) -> Result<bool> {
        if let Some(&known) = self.readable.get(&db) { return Ok(known); }
        let birth_key = self.access.admitted_birth_feed_key(db.0, self.member).await?;
        let reads = match &birth_key {
            Some((_, birth_key)) => self.capability.rights_on(AccessTarget::FeedOf { id: *db.0.as_bytes(), birth_key }, self.now)?.contains(Right::Read),
            None => false,
        };
        self.readable.insert(db, reads);
        Ok(reads)
    }
}

#[async_trait::async_trait]
impl FiredDueGate for DeadlineReader<'_> {
    // Read authority for the due's table is the same feed right as for an exact selection.
    async fn admits(&mut self, due: &FiredDue) -> Result<bool> { self.reads(due.db).await }

    async fn admits_database(&mut self, db: Db) -> Result<bool> { self.reads(db).await }
}

#[async_trait::async_trait]
impl ArmedDueGate for DeadlineReader<'_> {
    async fn admits(&mut self, db: Db) -> Result<bool> { self.reads(db).await }
}
