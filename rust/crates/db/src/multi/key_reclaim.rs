//! Destroys key material nothing needs any more, under grants the holder commits to its key ledgers: a revoked
//! custody group's key, and the generation the last rotation retired.
//!
//! Every pass recomputes from the folded state and the ledgers, so a pass a crash cut short is finished by the next.

use std::sync::Arc;

use rtdb_format::journal::{GrantAnchor, GrantKey, Record};
use rtdb_index::fold_meta::FoldMetaEffect;
use rtdb_storage::reclaim::key_ledger::{Condemnation, Condemned, ErasureAuthority, GrantSignature, KeyLedger, SignedGrant};
use rtdb_types::{AnomalyCategory, Result, Timestamp, kernel::{Incarnation, KeyName}};

use super::{MultiDatabase, Tenure, no_writer};
use crate::domain::{Ledgers, check_grant, grant_digest};

type Sign<'a> = &'a (dyn Fn(&[u8]) -> Result<GrantSignature> + Send + Sync);

/// What one pass destroyed.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReclaimedKeys {
    pub custody_groups: Vec<[u8; 16]>,
    pub retired_generation: Option<u64>,
    /// The incarnations whose roots still named a key its erasure deadline destroyed.
    pub forced_unreadable: Vec<uuid::Uuid>,
}

/// Told of every erasure deadline that destroyed a key generation some incarnation's roots still named, whichever pass
/// (an admin reclaim or the one after a flush) destroyed it.
pub trait ErasureObserver: Send + Sync {
    fn forced_unreadable(&self, database: uuid::Uuid, generation: u64, incarnations: &[uuid::Uuid]);

    /// Told when `holder`, a database outside `eraser`'s family, still reaches `object`, an ancestor's copy `eraser`'s
    /// erase superseded, at or after its destroy time.
    fn copy_retained(&self, _eraser: uuid::Uuid, _object: &str, _holder: uuid::Uuid, _retention: CopyRetention) {}
}

/// Why a database outside an eraser's family still holds a copy the erase superseded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CopyRetention {
    /// A live database holds it through its own registered, pinned or tombstoned roots: the copy is that database's,
    /// and only a family-wide erase would reach it.
    Expected,
    /// Nothing the erase scope admits explains it: the holder has been disposed, or no root its registry records for it
    /// names the copy's generation, as when only a lease the registry no longer backs reaches it.
    Miss,
}

impl MultiDatabase {
    /// One reclaim pass: applies the erasure notices of this incarnation's ancestors, then reclaims keys.
    pub async fn reclaim_keys(&mut self) -> Result<ReclaimedKeys> {
        Box::pin(async move {
            let reclaimed = async {
                self.apply_erasure_notices().await?;
                self.settle_fork_caps().await?;
                self.wake_laggards().await?;
                self.reclaim_generations().await
            }.await;
            self.arm_obligations().await;
            reclaimed
        }).await
    }

    /// Destroys the custody groups and the retired generation that are due; a flush runs this after each cut.
    pub(super) async fn reclaim_generations(&mut self) -> Result<ReclaimedKeys> {
        Box::pin(async move {
            let tenure = self.authority()?;
            let ledgers = Arc::clone(&self.options.ledgers);
            let Ledgers::Holder(ledgers) = ledgers.as_ref() else { return Err(no_writer()); };
            let signer = Arc::clone(&ledgers.signer);
            let sign = move |message: &[u8]| crate::domain::sign_grant(signer.as_ref(), message);
            let producer = crate::head::incarnation(self.options.database);
            let now = (self.clock)();
            let mut reclaimed = ReclaimedKeys::default();
            self.release_forks(tenure).await?;
            // An idle database flushes nothing, so only this names a published rewrite or moves its pages along.
            self.announce_catalog(tenure).await?;

            let head = self.state().transactions.head().clone();
            let floor = self.oldest_needed_root(now).await?;
            let vault = self.tokens.custody_vault().with_origins(head.meta.custody_origins());
            let erase_by: std::collections::BTreeMap<_, _> = head.meta.custody_erase_by().collect();
            for (group, revoked) in head.meta.custody_revocations() {
                // An inherited group's key is its ancestor's: this revocation drops only this incarnation's copies.
                if !vault.owns(group) {
                    continue;
                }
                if let Some(unreadable_by) = erase_by.get(&group) {
                    ledgers.database.cap_leases(vault.generation(group), *unreadable_by).await?;
                }
                // A root from before the revocation still reads the group's rows with its key.
                let clean = head.meta.custody_releases_drained(group) && floor.is_none_or(|floor| floor >= revoked.position());
                let forced = erase_by.get(&group).is_some_and(|by| now >= rtdb_index::fold_meta::destroy_by(*by));
                if !clean && !forced {
                    continue;
                }
                let key = vault.generation(group);
                let condemnation = if forced { Condemnation::AtDeadline } else { Condemnation::Clean };
                let mut namers = std::collections::BTreeSet::new();
                if forced {
                    if !clean || ledgers.database.named(key, now).await? { namers.insert(self.options.database); }
                    // A child whose basis is only pinned has no registered root of its own yet.
                    namers.extend(self.state().transactions.head().meta.fork_pins().map(|(child, _)| uuid::Uuid::from_bytes(child)));
                    let cache = super::page_cache(self.options.cache_bytes, &self.options.memory);
                    namers.extend(crate::domain::custody_readers(&self.store, self.options.domain_storage.lineage_secrets(), cache, self.options.database, group).await?);
                }
                let Some(signed) = skip_busy(self.condemn_anchored(tenure, &ledgers.database, key, producer, now, &sign, condemnation, ErasureAuthority::Tenure(tenure.epoch.0)).await)?
                    .flatten() else { continue };
                vault.destroy(group, &signed.grant).await?;
                self.options.units.forget_custody(*self.options.database.as_bytes(), group);
                ledgers.database.settle(&signed.grant).await?;
                self.settle_anchor(tenure, grant_digest(&signed.message)).await?;
                reclaimed.custody_groups.push(group);
                let namers: Vec<uuid::Uuid> = namers.into_iter().collect();
                self.report_forced_unreadable(key.generation, &namers);
                reclaimed.forced_unreadable.extend(namers);
            }

            // A notice applied after its erase's rotation recorded its deadline lowers that deadline here.
            let armed = match self.writer.as_ref().ok_or_else(no_writer)?.rotation {
                Some(armed) => Some(armed.capped(self.legal_cap(armed.cut())?)),
                None => None,
            };
            if let (Some(armed), Some(writer)) = (armed, self.writer.as_mut()) { writer.rotation = Some(armed); }
            let grace = i64::try_from(ledgers.grace.as_micros()).unwrap_or(i64::MAX);
            let legal = match armed { Some(armed) => self.legal_cap(armed.cut())?, None => None };
            // The erasure deadline, the earlier of the retirement deadline plus the grace and the legal deadline.
            let unreadable_by = armed.and_then(|armed| armed.pending_destruction_at()).map(|deadline| {
                let erasure = deadline.saturating_add(grace);
                Timestamp(legal.map_or(erasure, |legal| legal.min(erasure)))
            });
            if let (Some(armed), Some(unreadable_by)) = (armed, unreadable_by) {
                ledgers.domain.cap_leases(armed.retired_generation(), unreadable_by).await?;
            }
            let reached = armed.filter(|armed| armed.pending_destruction_at().is_some_and(|deadline| now.0 >= deadline));
            // At the destroy time rewrites and notices had from the rotation until now, and whatever still names the
            // generation, or has not applied a notice it seals, is made unreadable rather than postponing destruction.
            let forced = unreadable_by.is_some_and(|unreadable_by| now >= rtdb_index::fold_meta::destroy_by(unreadable_by));
            if let Some(armed) = reached {
                self.reannounce_past(tenure, armed.retired_generation()).await?;
            }
            // Between the retirement deadline and the erasure deadline the generation goes only cleanly: unnamed by any
            // root or live session, and with every descendant's notices applied.
            let clean = match reached {
                Some(armed) => skip_busy(self.require_retired_unnamed(armed).await)?.is_some()
                    && !ledgers.database.named(armed.retired_generation(), now).await?,
                None => false,
            };
            if let Some(armed) = reached.filter(|_| clean || forced) {
                let old = armed.retired_generation();
                let mut namers = std::collections::BTreeSet::new();
                if !clean {
                    namers.extend(crate::domain::generation_namers(self.store.as_ref()).await?.remove(&old).unwrap_or_default());
                    // A child whose basis is only pinned has no registered root of its own yet.
                    namers.extend(self.state().transactions.head().meta.fork_pins().map(|(child, _)| uuid::Uuid::from_bytes(child)));
                    namers.extend(self.notice_laggards(Some(old.generation)).await?);
                }
                let namers: Vec<uuid::Uuid> = namers.into_iter().collect();
                let condemnation = if forced { Condemnation::AtDeadline } else { Condemnation::Clean };
                if let Some(signed) = skip_busy(self.condemn_anchored(tenure, &ledgers.domain, old, producer, now, &sign, condemnation, ErasureAuthority::Tenure(tenure.epoch.0)).await)?.flatten() {
                    self.force_destroy_retired_generation(&signed.grant).await?;
                    ledgers.domain.settle(&signed.grant).await?;
                    self.settle_anchor(tenure, grant_digest(&signed.message)).await?;
                    self.report_forced_unreadable(old.generation, &namers);
                    reclaimed.retired_generation = Some(old.generation);
                    reclaimed.forced_unreadable.extend(namers);
                }
            }
            self.erase_ancestor_copies(tenure, &ledgers.domain, producer, now, &sign).await?;
            Ok(reclaimed)
        }).await
    }

    /// Deletes the ancestor copies this database's erasure rewrites superseded that are past their destroy time, then
    /// destroys each ancestor generation only those copies needed.
    async fn erase_ancestor_copies(
        &mut self, tenure: Tenure, ledger: &KeyLedger, producer: Incarnation, now: Timestamp, sign: Sign<'_>,
    ) -> Result<()> {
        let storage = self.options.domain_storage.clone();
        storage.erase_condemned(Some(self.options.database)).await?;
        for (generation, _) in storage.ancestor_generations_due(self.options.database, producer).await? {
            let destroyed: Result<()> = async {
                let condemned = self.condemn_anchored(tenure, ledger, generation, producer, now, sign, Condemnation::AtDeadline,
                    ErasureAuthority::Descendant).await?;
                let Some(signed) = condemned else { return Ok(()) };
                self.stream.keys.service().destroy(&signed.grant).await?;
                self.options.units.forget_generation(generation);
                ledger.settle(&signed.grant).await?;
                self.settle_anchor(tenure, grant_digest(&signed.message)).await
            }.await;
            match destroyed {
                Ok(()) => tracing::info!(database = %self.options.database, ancestor = ?generation.domain, generation = generation.generation,
                    "Destroyed an ancestor generation that only this database's erased copies needed"),
                Err(error) => {
                    tracing::error!(
                        metric = "rtdb_erasure_ancestor_generation_refused", database = %self.options.database,
                        ancestor = ?generation.domain, generation = generation.generation, code = %error.code, %error,
                        "An ended ancestor's generation could not be destroyed by its erase's destroy time; it stays owed",
                    );
                    storage.mark_destroy_refused(self.options.database, generation).await?;
                }
            }
        }
        storage.forget_settled_copies().await
    }

    fn report_forced_unreadable(&self, generation: u64, namers: &[uuid::Uuid]) {
        for inc in namers {
            tracing::error!(
                metric = "rtdb_erasure_forced_unreadable", inc = %inc, generation,
                "The erasure deadline destroyed a key generation this incarnation's roots still name; its reads of those units refuse rtdb/unit-erased",
            );
        }
        if !namers.is_empty() && let Some(observer) = &self.options.erasure_observer {
            observer.forced_unreadable(self.options.database, generation, namers);
        }
    }

    /// Condemns `key` in `ledger` once the fold anchors its grant, appending the anchor first unless a pass a crash cut
    /// short already did. The grant is returned only once it passes `check_grant`; `None` where the key was settled
    /// earlier, whose anchor is then settled too.
    #[allow(clippy::too_many_arguments)]
    async fn condemn_anchored(
        &mut self, tenure: Tenure, ledger: &KeyLedger, key: KeyName, producer: Incarnation, now: Timestamp, sign: Sign<'_>,
        condemnation: Condemnation, authority: ErasureAuthority,
    ) -> Result<Option<SignedGrant>> {
        let digest = grant_digest(&ledger.grant_message(key));
        if !self.state().transactions.head().meta.grant_anchored(&digest) {
            let anchor = GrantAnchor::Issued {
                ledger: ledger.name().to_owned(), key: GrantKey { domain: key.domain.0, generation: key.generation }, digest,
            };
            self.append_anchor(tenure, anchor).await?;
        }
        match ledger.condemn_under(condemnation, authority, producer, key, now, sign).await? {
            Condemned::Grant(signed) => {
                check_grant(&self.state().transactions.head().meta, &signed)?;
                Ok(Some(signed))
            }
            Condemned::Settled => {
                self.settle_anchor(tenure, digest).await?;
                Ok(None)
            }
        }
    }

    async fn settle_anchor(&mut self, tenure: Tenure, digest: [u8; 32]) -> Result<()> {
        if self.state().transactions.head().meta.grant_anchored(&digest) {
            self.append_anchor(tenure, GrantAnchor::Settled { digest }).await?;
        }
        Ok(())
    }

    /// Appends `anchor` once its effect folds: a full grant set refuses `Busy` here, rather than wedge every replay on a
    /// record that cannot fold.
    async fn append_anchor(&mut self, tenure: Tenure, anchor: GrantAnchor) -> Result<()> {
        self.state().transactions.head().meta.apply(FoldMetaEffect::from(&anchor))?;
        self.append_control(tenure, Record::GrantAnchor(anchor)).await
    }

    /// The oldest position a retained root, a fork child's pin or a live session lease of this database still reads
    /// at; `None` when nothing does.
    async fn oldest_needed_root(&self, now: Timestamp) -> Result<Option<u64>> {
        let database = self.options.database;
        let announced = self.state().announces.iter()
            .flat_map(|(previous, newest)| previous.iter().chain([newest]))
            .map(|announced| announced.announce.through.0);
        let pinned = self.state().transactions.head().meta.fork_pins().map(|(_, pin)| pin.at).collect::<Vec<_>>();
        let Ledgers::Holder(ledgers) = self.options.ledgers.as_ref() else { return Err(no_writer()); };
        // part 4: keyring puncture replaces the key ledger's sessions; nothing writes a leased root any more.
        let leased = ledgers.database.leased_roots(now).await?.into_iter()
            .filter(|root| root.inc == database)
            .map(|root| root.through);
        Ok(announced.chain(pinned).chain(leased).min())
    }
}

/// A key something still needs is skipped until a later pass, rather than failing the others.
fn skip_busy<T>(result: Result<T>) -> Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.category == AnomalyCategory::Busy => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use rtdb_types::{Anomaly, AnomalyCategory};

    use super::skip_busy;

    #[test]
    fn a_pending_key_is_skipped_and_a_destroyed_unit_fails_the_pass() {
        let pending = Anomaly::new(AnomalyCategory::Busy, "rtdb/erasure-pending", "pending");
        assert_eq!(skip_busy::<()>(Err(pending)).unwrap(), None);
        let erased = rtdb_types::Anomaly::from(rtdb_storage::Error::UnitErased { key: "k".into(), generation: 1 });
        assert_eq!(skip_busy::<()>(Err(erased)).unwrap_err().code, "rtdb/unit-erased");
    }
}
