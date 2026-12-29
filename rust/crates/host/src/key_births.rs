//! A pool node's view of the cell's principal-scoped key bindings: the private Control birth-claim frames, called on
//! behalf of the node's authenticated principal before a name-only keyed request (Native Transact/TxStatus or a SQL
//! commit under a client key) constructs its receipt identity.

use std::sync::Arc;

use rtdb_auth::{Principal, Right, RightSet};
use rtdb_tx_contract::transaction_api::request::Anchor;
use {rtdb_storage_encoding::coord::DatabaseId, rtdb_value::error::{Kind, UnavailableKind}, rtdb_domain::{scope::ScopeFilter, retry_identity::RetryIdentity}};
use rtdb_writer::{DatabaseOpener, opener::ReceiptDirectory};
use rtdb_cell::{lifecycle::key_holder::KeyCaller, peer::control_client::{ControlLifecycleClient, Unserved}};
use rtdb_cell::standings::CellStandings;
use rtdb_domain::names::CellName;
use rtdb_log::StorageRefusal;
use rtdb_reclaim_ledger::collection::ContinuedLoss;
use rtdb_writer_retention::standing::{End, Phase, Standings};
use rtdb_cell_registers::{pool_logs::ScopedLog, records::{ControlRecords, ReceiptBirth}};
use rtdb_session::key_births::{History, KeyBirths, KeyOrigin, Original, OriginalReceipt, another_place, history_read};
use rtdb_store::register::{Cell, Db};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod births_step;

pub(crate) struct ControlKeyBirths {
    control: Arc<ControlLifecycleClient>,
    records: ControlRecords,
    cell: Cell,
    opener: DatabaseOpener,
    log: ScopedLog,
    wall: Arc<dyn bijection_effects::WallClock>,
}

impl ControlKeyBirths {
    pub(crate) fn new(control: Arc<ControlLifecycleClient>, records: ControlRecords, cell: Cell,
        opener: DatabaseOpener, log: ScopedLog, wall: Arc<dyn bijection_effects::WallClock>,
    ) -> Self {
        Self { control, records, cell, opener, log, wall }
    }

    async fn directory(&self, database: Db) -> Result<ReceiptDirectory> {
        let route = self.records.read_route(&self.cell, database).await?;
        let here = route.map(|route| route.value.pool.as_str() == self.log.scope.pool.name.as_str());
        if !births_step::is_confirmed(here) { return Err(unknown()); }
        self.opener.receipt_directory(database.0).await
    }

    /// The receipts of the database that a key was first used at. One that has ended has no route any more, and its log
    /// in this pool says so.
    async fn original_directory(&self, database: Db) -> Result<ReceiptDirectory> {
        match self.opener.ended_receipt_directory(database.0).await? {
            Some(ended) => Ok(ended),
            None => self.directory(database).await,
        }
    }

    async fn current(
        &self, principal: &Principal, database: Db, anchor: Option<&Anchor>,
    ) -> Result<ReceiptBirth> {
        let named = self.records.named(&self.cell, database).await?.ok_or_else(unknown)?;
        let feed = rtdb_domain::feed_key::at_birth(&named.value.feed_key, database.0);
        // The principal's stable actor alone fixes the namespace, so a binding made under another grant, label set or
        // credential of the same actor names this one.
        let namespace = principal.receipt_owner();
        let (position, place) = if let Some(anchor) = anchor {
            let directory = self.directory(database).await?;
            (directory.position(), directory.anchor(Some(anchor))?)
        } else {
            let tip = self.log.log.tip(DatabaseId::from(database.0)).await.map_err(StorageRefusal::anomaly)?;
            (tip.0, rtdb_storage_encoding::id::Place::Home)
        };
        ReceiptBirth::new(database, feed, position, namespace.into_bytes(), place)
    }

    /// The principal as Control is to know it.
    fn caller(&self, principal: &Principal) -> Result<KeyCaller> {
        let realm = CellName::try_from(self.cell.as_str().to_owned())?;
        principal.tenant_member().and_then(|member| KeyCaller::of(&realm, member, principal.role_session())).ok_or_else(unbindable)
    }

    /// The binding of `key` that this principal made. Control keys it by the whole stable actor, so a local name given to
    /// another person meets no binding of its predecessor's. A key past its horizon keeps its binding, and the bound
    /// database refuses it.
    async fn bound(&self, principal: &Principal, key: &RetryIdentity) -> std::result::Result<Option<ReceiptBirth>, Unserved> {
        let birth = self.control.original_receipt_birth(self.caller(principal)?, key).await?;
        if let Some(birth) = &birth { require_incarnation(birth, principal.receipt_owner().into_bytes())?; }
        Ok(birth)
    }

    async fn disclosure(&self, principal: &Principal, birth: &ReceiptBirth) -> Result<ScopeFilter> {
        let db = birth.database();
        let binding = self.records.binding(&self.cell, db).await?.ok_or_else(unknown)?;
        let feed = rtdb_domain::feed_key::at_birth(&binding.birth.feed_key, db.0);
        let same_birth = births_step::same_bytes(birth.feed_key(), &feed);
        if !births_step::may_tell(binding.access.admits(principal.tenant_member()), same_birth) { return Err(unknown()); }
        if let Some(capability) = principal.role_session() {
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

impl ControlKeyBirths {
    /// A receipt of the lost birth is served by the database that continues it, so the principal must still be admitted
    /// there, and under the same reader scope.
    async fn require_successor_access(&self, principal: &Principal, successor: Db, scope: &ScopeFilter) -> Result<()> {
        let binding = self.records.binding(&self.cell, successor).await?.ok_or_else(unknown)?;
        if !binding.access.admits(principal.tenant_member()) { return Err(unknown()); }
        if let Some(capability) = principal.role_session() {
            let permit = capability.authorize_database(
                self.log.scope.pool.name.as_str(), successor.0.into_bytes(),
                &rtdb_domain::feed_key::at_birth(&binding.birth.feed_key, successor.0), binding.access.explicit_ceilings(),
                RightSet::only(Right::Write), self.wall.now(),
            )?;
            if permit.reader_scope() != scope { return Err(unknown()); }
        }
        Ok(())
    }

    /// The declared losses from `database` to the one that continues its history now. Empty where `database` was not lost.
    /// Its log proves each loss, so a record alone sends no reader to another database.
    async fn losses(&self, database: Db) -> Result<Vec<ContinuedLoss>> {
        let standings = CellStandings::new(self.cell.clone(), self.records.clone());
        let mut losses: Vec<ContinuedLoss> = Vec::new();
        let mut at = database.0;
        while let Some(Phase::Ended(End::Lost { successor, proof })) =
            standings.read(at).await.map_err(StorageRefusal::anomaly)?.map(|standing| standing.phase)
        {
            let cut = self.log.log.verify_loss(DatabaseId::from(at), &proof).map_err(StorageRefusal::anomaly)?;
            let loss = ContinuedLoss::new(&cut, successor)?;
            // Every successor is a later birth, so a chain that comes back to a database is no history.
            if losses.iter().any(|earlier| births_step::revisits(earlier.database().as_u128(), successor.as_u128())) { return Err(unknown()); }
            losses.push(loss);
            at = successor;
        }
        Ok(losses)
    }

    /// A receipt is told only where the key still has the binding that it was read under, and the principal the same scope,
    /// also at the `successor` of a lost birth.
    async fn require_unchanged(
        &self, principal: &Principal, key: &RetryIdentity, birth: &ReceiptBirth, successor: Option<Db>, scope: &ScopeFilter,
    ) -> Result<()> {
        let again = self.control.original_receipt_birth(self.caller(principal)?, key).await?;
        if !births_step::is_confirmed(again.map(|again| again == *birth)) { return Err(unknown()); }
        if self.disclosure(principal, birth).await? != *scope { return Err(unknown()); }
        if let Some(successor) = successor { self.require_successor_access(principal, successor, scope).await?; }
        Ok(())
    }
}

fn unknown() -> Anomaly {
    Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(),
        "The original receipt directory cannot establish the key's outcome").with_prior_use_unknown()
}

/// The part of the birth's history that a directory at `position` read. One older than the key's first use read none.
fn require_history(original: Original, position: u64, birth: &ReceiptBirth) -> Result<History> {
    history_read(original, position, birth.first_claim()).ok_or_else(unknown)
}

/// Control keys a binding by the stable actor and records the namespace that actor decides under. Both name the same
/// actor and neither reads its credential, grants or labels, so a mismatch is a corrupt binding: its outcome is unknown,
/// never a receipt and never absent.
fn require_incarnation(birth: &ReceiptBirth, namespace: [u8; 32]) -> Result<()> {
    if birth.namespace() != namespace { return Err(unknown()); }
    Ok(())
}

/// A key is settled only at the anchor it was bound under.
fn require_anchor(birth: &ReceiptBirth, anchor: rtdb_storage_encoding::id::Place) -> Result<()> {
    if birth.anchor() != anchor { return Err(another_place()); }
    Ok(())
}

/// A principal without a stable actor (a named development account) owns no key namespace Control can bind, so a
/// name-only keyed request from it is refused before any effect rather than admitted unbound.
fn unbindable() -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "A keyed request requires a stable authenticated actor")
}

fn origin(original: Option<&ReceiptBirth>, database: Db, feed_key: Option<&[u8]>) -> KeyOrigin {
    match original {
        None => KeyOrigin::Unbound,
        Some(original) if births_step::current_birth(
            original.database() == database, original.feed_key(), feed_key,
        ) => KeyOrigin::Current,
        Some(original) => KeyOrigin::Rebound { original: DatabaseId::from_uuid(original.database().0) },
    }
}

/// What Control said, or that it said nothing. A refusal stays one, whatever the database's own log holds.
fn answered(asked: std::result::Result<KeyOrigin, Unserved>) -> Result<KeyOrigin> {
    match asked {
        Ok(origin) => Ok(origin),
        Err(Unserved::Refused(error)) => Err(error),
        Err(Unserved::Unanswered(error)) => {
            tracing::debug!(code = %error.code.name, "Control does not say where a key is bound");
            Ok(KeyOrigin::Unanswered)
        }
    }
}

impl ControlKeyBirths {
    async fn bind_at_control(
        &self, principal: &Principal, key: &RetryIdentity, database: [u8; 16], anchor: Option<&Anchor>,
    ) -> std::result::Result<KeyOrigin, Unserved> {
        let database = Db(Uuid::from_bytes(database));
        let existing = self.bound(principal, key).await?;
        if births_step::differs(existing.as_ref().map(|birth| birth.database() == database)) {
            return Ok(origin(existing.as_ref(), database, None));
        }
        // Control judges it again. Here the lookup has just shown that no request ran under this key, so the refusal is definite.
        if let Some(horizon) = births_step::judged_horizon(existing.is_some(), key.horizon().map(|horizon| horizon.0)) {
            rtdb_domain::retry_key::admit_binding(
                rtdb_value::timestamp::Timestamp(horizon), rtdb_value::timestamp::Timestamp(self.wall.now().as_micros()),
            )?;
        }
        let current = self.current(principal, database, anchor).await.map_err(|_| unknown())?;
        let original = self.control.bind_original_receipt_birth(self.caller(principal)?, key, current.clone()).await?;
        require_incarnation(&original, current.namespace())?;
        let same_feed = births_step::same_bytes(original.feed_key(), current.feed_key());
        if births_step::binds_here(original.database() == database, same_feed) {
            require_anchor(&original, current.anchor())?;
        }
        Ok(origin(Some(&original), database, Some(current.feed_key())))
    }

    async fn resolve_at_control(
        &self, principal: &Principal, key: &RetryIdentity, database: [u8; 16], anchor: Option<&Anchor>,
    ) -> std::result::Result<KeyOrigin, Unserved> {
        let original = self.bound(principal, key).await?;
        let db = Db(Uuid::from_bytes(database));
        let named = self.records.named(&self.cell, db).await?.ok_or_else(unknown)?;
        let feed = rtdb_domain::feed_key::at_birth(&named.value.feed_key, db.0);
        let origin = origin(original.as_ref(), db, Some(&feed));
        if let (KeyOrigin::Current, Some(birth)) = (origin, &original) {
            let place = match anchor {
                Some(anchor) => self.directory(db).await.and_then(|directory| directory.anchor(Some(anchor))).map_err(|_| unknown())?,
                None => rtdb_storage_encoding::id::Place::Home,
            };
            require_anchor(birth, place)?;
        }
        Ok(origin)
    }
}

#[async_trait::async_trait]
impl KeyBirths for ControlKeyBirths {
    async fn bind(&self, principal: &Principal, key: &RetryIdentity, database: [u8; 16], anchor: Option<&Anchor>) -> Result<KeyOrigin> {
        answered(self.bind_at_control(principal, key, database, anchor).await)
    }

    async fn resolve(
        &self, principal: &Principal, key: &RetryIdentity, database: [u8; 16], anchor: Option<&Anchor>,
    ) -> Result<KeyOrigin> {
        answered(self.resolve_at_control(principal, key, database, anchor).await)
    }

    async fn original_receipt(&self, principal: &Principal, key: &RetryIdentity, original: DatabaseId) -> Result<OriginalReceipt> {
        let birth = self.control.original_receipt_birth(self.caller(principal)?, key).await?.ok_or_else(unknown)?;
        require_incarnation(&birth, principal.receipt_owner().into_bytes())?;
        if birth.database().0 != original.uuid() { return Err(unknown()); }
        let scope = self.disclosure(principal, &birth).await?;
        let losses = self.losses(birth.database()).await?;
        // The directory judges the key against its witnessed time before it reads the row, so an expired key is refused
        // here and a miss is never a collected receipt.
        let successor = losses.last().map(|loss| Db(loss.successor()));
        let (history, found) = if let Some(successor) = successor {
            // The surviving cut can lie below the recorded first claim, so the claim is no floor for the successor. The
            // chain and the successor's own lineage say what it inherited.
            self.require_successor_access(principal, successor, &scope).await?;
            let directory = self.directory(successor).await?;
            let history = require_history(Original::Lost, directory.position(), &birth)?;
            (history, directory.inherited(&losses, key, birth.namespace(), birth.anchor()).await?)
        } else {
            let directory = self.original_directory(birth.database()).await?;
            let original = if directory.ended() { Original::Ended } else { Original::Live };
            let history = require_history(original, directory.position(), &birth)?;
            (history, directory.lookup(key, birth.namespace(), birth.anchor()).await?)
        };
        self.require_unchanged(principal, key, &birth, successor, &scope).await?;
        Ok(match found {
            Some(receipt) => OriginalReceipt::Recorded(receipt),
            None => OriginalReceipt::Missed(history),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stale_original_directory_cannot_prove_absence() -> Result<()> {
        let birth = ReceiptBirth::new(Db(Uuid::from_u128(1)), vec![1], 7, [1; 32], rtdb_storage_encoding::id::Place::Home)?;
        let stale = require_history(Original::Live, 6, &birth).unwrap_err();
        assert!(stale.prior_use_unknown());
        assert_eq!(stale.kind, Kind::Unavailable(UnavailableKind::Unavailable));
        assert_eq!(require_history(Original::Live, 7, &birth)?, History::SoFar);
        assert!(require_history(Original::Ended, 6, &birth).is_err());
        assert_eq!(require_history(Original::Ended, 7, &birth)?, History::Whole);
        assert_eq!(require_history(Original::Lost, 6, &birth)?, History::Survived);
        Ok(())
    }

    #[test]
    fn only_silence_of_control_lets_the_named_database_answer() {
        let refused = || Anomaly::from_code(rtdb_cell_registers::errors::ACCESS_DENIED, "revoked");
        assert_eq!(answered(Err(Unserved::Unanswered(unknown()))).unwrap(), KeyOrigin::Unanswered);
        assert_eq!(answered(Err(Unserved::Refused(refused()))).unwrap_err().code, refused().code);
        assert!(answered(Err(unknown().into())).is_err(), "a failure of this node itself is no silence of Control");
        assert_eq!(answered(Ok(KeyOrigin::Unbound)).unwrap(), KeyOrigin::Unbound);
    }

    #[test]
    fn another_incarnations_binding_is_unknown_and_never_absent() -> Result<()> {
        let birth = ReceiptBirth::new(Db(Uuid::from_u128(1)), vec![1], 7, [1; 32], rtdb_storage_encoding::id::Place::Home)?;
        require_incarnation(&birth, [1; 32])?;
        let other = require_incarnation(&birth, [2; 32]).unwrap_err();
        assert!(other.prior_use_unknown());
        assert_eq!(other.kind, Kind::Unavailable(UnavailableKind::Unavailable));
        Ok(())
    }

    #[test]
    fn a_key_bound_at_one_anchor_is_refused_at_every_other() -> Result<()> {
        use rtdb_storage_encoding::id::Place;
        use rtdb_value::error::ConflictKind;
        let at = Place::At([1, 2, 3, 4]);
        let birth = ReceiptBirth::new(Db(Uuid::from_u128(1)), vec![1], 7, [1; 32], at)?;
        require_anchor(&birth, at)?;
        for other in [Place::Home, Place::At([1, 2, 3, 5])] {
            let refused = require_anchor(&birth, other).unwrap_err();
            assert_eq!(refused.kind, Kind::Conflict(ConflictKind::RetryAnotherPlace));
            assert!(refused.prior_use_unknown());
        }
        Ok(())
    }

    #[test]
    fn a_key_bound_to_another_birth_of_the_name_is_rebound_and_an_absent_binding_is_unbound() -> Result<()> {
        let here = Db(Uuid::from_bytes([1; 16]));
        let there = Db(Uuid::from_bytes([2; 16]));
        let birth = ReceiptBirth::new(here, vec![1; 16], 7, [1; 32], rtdb_storage_encoding::id::Place::Home)?;
        assert_eq!(origin(None, here, None), KeyOrigin::Unbound);
        assert_eq!(origin(Some(&birth), here, None), KeyOrigin::Current);
        assert_eq!(origin(Some(&birth), here, Some(&[1; 16])), KeyOrigin::Current);
        assert_eq!(origin(Some(&birth), here, Some(&[9; 16])), KeyOrigin::Rebound { original: DatabaseId::from_uuid(here.0) });
        assert_eq!(origin(Some(&birth), there, None), KeyOrigin::Rebound { original: DatabaseId::from_uuid(here.0) });
        Ok(())
    }
}
