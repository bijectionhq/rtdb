//! A pool node's view of the cell's principal-scoped key bindings: the private Control birth-claim frames, called on
//! behalf of the node's authenticated principal before a name-only keyed request (Native Transact/TxStatus or a SQL
//! commit under a client key) constructs its receipt identity.

use std::sync::Arc;

use rtdb_auth::{Principal, Right, RightSet};
use rtdb_tx::transaction_api::request::Anchor;
use rtdb_value::{coord::DatabaseId, labels::ReaderScope, error::{Kind, UnavailableKind}};
use rtdb_writer::{DatabaseOpener, opener::ReceiptDirectory};
use rtdb_cell::peer::control_client::ControlLifecycleClient;
use rtdb_cell_records::records::{ControlRecords, ReceiptBirth};
use rtdb_session::key_births::{KeyBirths, KeyOrigin, OriginalReceipt};
use rtdb_store::register::{Cell, Db};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

pub(crate) struct ControlKeyBirths {
    control: Arc<ControlLifecycleClient>,
    records: ControlRecords,
    cell: Cell,
    opener: DatabaseOpener,
    log: rtdb_log::PoolLog,
    wall: Arc<dyn rtdb_effects::WallClock>,
}

impl ControlKeyBirths {
    pub(crate) fn new(control: Arc<ControlLifecycleClient>, records: ControlRecords, cell: Cell,
        opener: DatabaseOpener, log: rtdb_log::PoolLog, wall: Arc<dyn rtdb_effects::WallClock>,
    ) -> Self {
        Self { control, records, cell, opener, log, wall }
    }

    async fn directory(&self, database: Db) -> Result<ReceiptDirectory> {
        let route = self.records.read_route(&self.cell, database).await?.ok_or_else(unknown)?;
        if route.value.pool.as_str() != self.log.scope.pool.name.as_str() { return Err(unknown()); }
        self.opener.receipt_directory(self.log.database(database.0)).await
    }

    async fn current(
        &self, principal: &Principal, database: Db, not_after: Option<Timestamp>, anchor: Option<&Anchor>,
    ) -> Result<ReceiptBirth> {
        let named = self.records.named(&self.cell, database).await?.ok_or_else(unknown)?;
        let feed = rtdb_log::feed_key::at_birth(&named.value.feed_key, database.0);
        // The principal's stable actor alone fixes the namespace, so a binding made under another grant, label set or
        // credential of the same actor names this one.
        let namespace = principal.receipt_namespace();
        let (position, place) = if let Some(anchor) = anchor {
            let directory = self.directory(database).await?;
            (directory.position(), directory.anchor(Some(anchor)))
        } else {
            let probe = rtdb_log::FreshProbe::new(self.log.database(database.0));
            (probe.cut().await?.position().0, rtdb_value::id::Place::Home)
        };
        ReceiptBirth::new(database, feed, not_after, position, namespace.into_bytes(), place)
    }

    /// The live binding of `key` that this principal's incarnation made, retiring one past its horizon first. A live
    /// binding of another incarnation of the name is refused as unknown here, before its database is compared, so no
    /// caller can be routed to its receipt.
    async fn active(&self, principal: &Principal, key: &[u8]) -> Result<Option<ReceiptBirth>> {
        let birth = self.unretired(principal, key).await?;
        if let Some(birth) = &birth { require_incarnation(birth, principal.receipt_namespace().into_bytes())?; }
        Ok(birth)
    }

    async fn unretired(&self, principal: &Principal, key: &[u8]) -> Result<Option<ReceiptBirth>> {
        let actor = principal.tenant_member().ok_or_else(unbindable)?;
        let Some(birth) = self.control.original_receipt_birth(actor, key).await? else { return Ok(None) };
        if birth.not_after().is_some() {
            let directory = self.directory(birth.database()).await.map_err(|_| unknown())?;
            require_floor(&birth, directory.position())?;
            if let Some(lower) = directory.lower()
                && birth.retired(directory.position(), lower)
            {
                let named = self.records.named(&self.cell, birth.database()).await.map_err(|_| unknown())?.ok_or_else(unknown)?;
                if birth.feed_key() != rtdb_log::feed_key::at_birth(&named.value.feed_key, birth.database().0) {
                    return Err(unknown());
                }
                return self.control.retire_original_receipt_birth(actor, key, birth, directory.position(), lower).await;
            }
        }
        Ok(Some(birth))
    }

    async fn disclosure(&self, principal: &Principal, birth: &ReceiptBirth) -> Result<ReaderScope> {
        let db = birth.database();
        let binding = self.records.binding(&self.cell, db).await?.ok_or_else(unknown)?;
        if !binding.access.admits(principal.tenant_member())
            || birth.feed_key() != rtdb_log::feed_key::at_birth(&binding.birth.feed_key, db.0)
        {
            return Err(unknown());
        }
        if let Some(capability) = principal.capability() {
            let permit = capability.authorize_database(
                self.log.scope.pool.name.as_str(), db.0.into_bytes(), birth.feed_key(), binding.access.explicit_ceilings(),
                RightSet::only(Right::Write), self.wall.now(),
            )?;
            Ok(permit.reader_scope().clone())
        } else {
            principal.authorize_scoped(binding.birth.name.as_deref().ok_or_else(unknown)?, Right::Write)
        }
    }
}

fn unknown() -> Anomaly {
    Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(),
        "The original receipt directory cannot establish the key's outcome").with_prior_use_unknown()
}

fn absence_retained(birth: &ReceiptBirth, lower: Option<Timestamp>) -> bool {
    birth.not_after().is_none_or(|end| lower.is_some_and(|at| rtdb_tx::ledger::receipt_retained(at, end)))
}

fn require_floor(birth: &ReceiptBirth, position: u64) -> Result<()> {
    if position < birth.first_claim() { return Err(unknown()); }
    Ok(())
}

/// Control keys a binding by the actor's name selector and records the namespace of the incarnation that bound it. A
/// credential change keeps the namespace; a mismatch is a local name given to another person retrying its
/// predecessor's key, or a corrupt binding. Either way the original outcome is not this principal's to learn and its
/// absence is not proven: unknown, never a receipt and never absent.
fn require_incarnation(birth: &ReceiptBirth, namespace: [u8; 32]) -> Result<()> {
    if birth.namespace() != namespace { return Err(unknown()); }
    Ok(())
}

/// A principal without a stable actor (a named development account) owns no key namespace Control can bind, so a
/// name-only keyed request from it is refused before any effect rather than admitted unbound.
fn unbindable() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "A keyed request requires a stable authenticated actor")
}

fn origin(original: Option<&ReceiptBirth>, database: Db, feed_key: Option<&[u8]>) -> KeyOrigin {
    match original {
        None => KeyOrigin::Unbound,
        Some(original) if original.database() == database && feed_key.is_none_or(|key| original.feed_key() == key) => KeyOrigin::Current,
        Some(original) => KeyOrigin::Rebound { original: DatabaseId::from_uuid(original.database().0) },
    }
}

#[async_trait::async_trait]
impl KeyBirths for ControlKeyBirths {
    async fn bind(&self, principal: &Principal, key: &[u8], database: [u8; 16], not_after: Option<Timestamp>, anchor: Option<&Anchor>) -> Result<KeyOrigin> {
        let actor = principal.tenant_member().ok_or_else(unbindable)?;
        let database = Db(Uuid::from_bytes(database));
        let existing = self.active(principal, key).await?;
        if existing.as_ref().is_some_and(|birth| birth.database() != database) {
            return Ok(origin(existing.as_ref(), database, None));
        }
        let current = self.current(principal, database, not_after, anchor).await.map_err(|_| unknown())?;
        let original = self.control.bind_original_receipt_birth(actor, key, current.clone()).await?;
        // A concurrent bind can install another incarnation's birth after the read above.
        require_incarnation(&original, current.namespace())?;
        if original.database() == database && original.feed_key() == current.feed_key()
        {
            if original.anchor() != current.anchor() {
                return Err(unknown());
            }
            // A changed retry cutoff can reach the writer's retained fingerprint comparison only
            // when the original slot already holds a decision under the first cutoff.
            if original.not_after() != current.not_after() {
                let directory = self.directory(database).await.map_err(|_| unknown())?;
                require_floor(&original, directory.position())?;
                let recorded = directory.lookup(key, original.namespace(), original.anchor(), None).await
                    .map_err(|_| unknown())?.ok_or_else(unknown)?;
                if recorded.not_after != original.not_after() { return Err(unknown()); }
            }
        }
        Ok(origin(Some(&original), database, Some(current.feed_key())))
    }

    async fn resolve(&self, principal: &Principal, key: &[u8], database: [u8; 16]) -> Result<KeyOrigin> {
        let original = self.active(principal, key).await?;
        let db = Db(Uuid::from_bytes(database));
        let named = self.records.named(&self.cell, db).await?.ok_or_else(unknown)?;
        let feed = rtdb_log::feed_key::at_birth(&named.value.feed_key, db.0);
        Ok(origin(original.as_ref(), db, Some(&feed)))
    }

    async fn original_receipt(&self, principal: &Principal, key: &[u8], original: DatabaseId) -> Result<OriginalReceipt> {
        let actor = principal.tenant_member().ok_or_else(unbindable)?;
        let birth = self.control.original_receipt_birth(actor, key).await?.ok_or_else(unknown)?;
        require_incarnation(&birth, principal.receipt_namespace().into_bytes())?;
        if birth.database().0 != original.uuid() { return Err(unknown()); }
        let scope = self.disclosure(principal, &birth).await?;
        let directory = self.directory(birth.database()).await?;
        require_floor(&birth, directory.position())?;
        if directory.lower().is_some_and(|lower| birth.retired(directory.position(), lower)) { return Err(unknown()); }
        let public = rtdb_value::labels::LabelScope::default();
        let labels = match &scope {
            ReaderScope::Unrestricted => None,
            ReaderScope::Scoped { labels } => Some(labels),
            ReaderScope::PublicOnly => Some(&public),
        };
        let result = directory.lookup(key, birth.namespace(), birth.anchor(), labels).await?;
        if result.is_none() && !absence_retained(&birth, directory.lower()) { return Err(unknown()); }
        if self.control.original_receipt_birth(actor, key).await?.as_ref() != Some(&birth)
            || self.disclosure(principal, &birth).await? != scope
        {
            return Err(unknown());
        }
        Ok(match result {
            Some(receipt) => OriginalReceipt::Recorded(receipt.into()),
            None => OriginalReceipt::Absent,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_miss_at_the_collection_boundary_is_not_proof_of_absence() -> Result<()> {
        let birth = ReceiptBirth::new(Db(Uuid::from_u128(1)), vec![1], Some(Timestamp(10)), 7, [1; 32], rtdb_value::id::Place::Home)?;
        assert!(!absence_retained(&birth, None));
        assert!(absence_retained(&birth, Some(Timestamp(9))));
        assert!(!absence_retained(&birth, Some(Timestamp(10))));
        Ok(())
    }

    #[test]
    fn a_stale_original_directory_cannot_prove_absence() -> Result<()> {
        let birth = ReceiptBirth::new(Db(Uuid::from_u128(1)), vec![1], None, 7, [1; 32], rtdb_value::id::Place::Home)?;
        let stale = require_floor(&birth, 6).unwrap_err();
        assert!(stale.prior_use_unknown());
        assert_eq!(stale.kind, Kind::Unavailable(UnavailableKind::Unavailable));
        require_floor(&birth, 7)
    }

    #[test]
    fn another_incarnations_binding_is_unknown_and_never_absent() -> Result<()> {
        let birth = ReceiptBirth::new(Db(Uuid::from_u128(1)), vec![1], None, 7, [1; 32], rtdb_value::id::Place::Home)?;
        require_incarnation(&birth, [1; 32])?;
        let other = require_incarnation(&birth, [2; 32]).unwrap_err();
        assert!(other.prior_use_unknown());
        assert_eq!(other.kind, Kind::Unavailable(UnavailableKind::Unavailable));
        Ok(())
    }

    #[test]
    fn a_key_bound_to_another_birth_of_the_name_is_rebound_and_an_absent_binding_is_unbound() -> Result<()> {
        let here = Db(Uuid::from_bytes([1; 16]));
        let there = Db(Uuid::from_bytes([2; 16]));
        let birth = ReceiptBirth::new(here, vec![1; 16], None, 7, [1; 32], rtdb_value::id::Place::Home)?;
        assert_eq!(origin(None, here, None), KeyOrigin::Unbound);
        assert_eq!(origin(Some(&birth), here, None), KeyOrigin::Current);
        assert_eq!(origin(Some(&birth), here, Some(&[1; 16])), KeyOrigin::Current);
        assert_eq!(origin(Some(&birth), here, Some(&[9; 16])), KeyOrigin::Rebound { original: DatabaseId::from_uuid(here.0) });
        assert_eq!(origin(Some(&birth), there, None), KeyOrigin::Rebound { original: DatabaseId::from_uuid(here.0) });
        Ok(())
    }
}
