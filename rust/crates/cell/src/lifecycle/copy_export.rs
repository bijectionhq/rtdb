#[path = "copy_export_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod copy_export_step;

use std::sync::Arc;

use bijection_effects::{Monotonic, Tick, WallClock, WallTime};
use rtdb_cell_records::standing::ReceiptKey;
use rtdb_trust::{
    actor::{self, Purpose},
    capability::{Chain, PoolCeiling, PoolRoots, RootRegisterRead},
    copy_publication::CopyPublication,
    trust_roots::{CapabilityProofClock, TrustRootFreshness},
};
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::admission::{WriteAdmission};
use rtdb_domain::{
    names::CellName,
    tenant::{ExplicitCeilings, TenantMember, TenantSelector, TenantSelectors},
};

use serde::{Deserialize, Serialize};

use rtdb_cell_records::{grant_roots::{GrantRootRegisters, GrantRoots, GrantSource}, name::DatabaseName, records::{Cell, ControlRecords, Db, ExportedSource, ForkRetryKey}};

use super::desk::LifecycleDesk;

/// A live certified ingress relays the client's verification inputs and its signed consent to this exact publication
/// ([`rtdb_trust::copy_publication::CopyPublication`]). Control opens the consent with `subject_public_key`, then verifies
/// the chain under the source's roots for that key.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CopyExportProof {
    pub actor: TenantSelector,
    /// The DER SubjectPublicKeyInfo of the key the chain names.
    pub subject_public_key: Vec<u8>,
    pub signed_chain: Vec<u8>,
    /// The COSE_Sign1 consent that key signed.
    pub signed_consent: Vec<u8>,
}

/// A checked fresh-audience publication for one prepared child and reservation, which the client consented to.
pub(crate) struct CopyAttachPermit {
    child: Db,
    child_birth_key: Vec<u8>,
    name: Option<DatabaseName>,
    reservation: ReceiptKey,
    audience: TenantSelectors,
    ceilings: ExplicitCeilings,
    source: ExportedSource,
    pools: PoolCeiling,
    wall: Arc<dyn WallClock>,
    monotonic: Arc<dyn Monotonic>,
    expires_at: WallTime,
    fresh_until: Tick,
    revocations: [[u8; 32]; 2],
    roots: GrantSource,
    root_snapshot: Arc<PoolRoots>,
    /// The observation `root_snapshot` came from: a host suspend ends it though `fresh_until` has not come.
    current: Arc<TrustRootFreshness>,
}

impl CopyAttachPermit {
    /// The pools that the caller's chain covers.
    pub(crate) fn pools(&self) -> &PoolCeiling { &self.pools }

    pub(crate) fn source(
        &self, child: Db, name: Option<&DatabaseName>, reservation: &ReceiptKey, audience: &TenantSelectors, ceilings: &ExplicitCeilings,
    ) -> Result<&ExportedSource> {
        if !copy_export_step::same_target(
            self.child == child, self.name.as_ref() == name, self.reservation == *reservation,
            self.audience == *audience, self.ceilings == *ceilings,
        ) {
            return Err(not_admitted());
        }
        Ok(&self.source)
    }

    pub(crate) fn child_birth_key(&self) -> &[u8] { &self.child_birth_key }

    pub(crate) async fn claim(self, records: &ControlRecords, cell: &Cell) -> Result<ExportedSource> {
        if self.roots.current().await.map_err(|_| not_admitted())? != *self.root_snapshot {
            return Err(not_admitted());
        }
        records.claim_with_terminal_revocations(cell, |snapshot| {
            let within = copy_export_step::before_expiry(self.wall.now().as_micros(), self.expires_at.as_micros())
                && copy_export_step::proof_fresh(0, self.fresh_until.saturating_duration_since(self.monotonic.now()).as_nanos());
            let live = copy_export_step::observation_live(within, within && self.current.observed().is_err());
            let revoked = live && self.revocations.iter().any(|digest| snapshot.get(digest).is_some());
            if !copy_export_step::may_publish(live, revoked) {
                return Err(not_admitted());
            }
            Ok(self.source)
        }).await.map_err(|_| not_admitted())
    }
}

impl LifecycleDesk {
    /// Admits a relayed fresh-audience publication. The client's consent, signed by the key its chain names, must be
    /// to exactly this cell, child, fork reservation, name, audience and ceiling extensions, so the relaying host can
    /// neither retarget the chain nor change what the copy publishes; the chain is then verified for that key.
    pub(crate) async fn copy_export(
        &self,
        child: Db,
        name: Option<&DatabaseName>,
        reservation: &ReceiptKey,
        audience: &TenantSelectors,
        ceilings: &ExplicitCeilings,
        proof: CopyExportProof,
        wall: &Arc<dyn WallClock>,
        monotonic: &Arc<dyn Monotonic>,
        grant_roots: &GrantRoots,
        proof_clock: &Arc<CapabilityProofClock>,
    ) -> Result<CopyAttachPermit> {
        let records = self.records();
        let cell = self.cell();
        let realm = CellName::try_from(cell.as_str().to_owned()).map_err(|_| not_admitted())?;
        let fork_retry_key = ForkRetryKey::of_reservation(reservation).ok_or_else(not_admitted)?;
        let prepared = records.named(cell, child).await.map_err(|_| not_admitted())?.map(|row| row.value).ok_or_else(not_admitted)?;
        let source = prepared.fork_source.ok_or_else(not_admitted)?;
        if !copy_export_step::has_birth(prepared.feed_key.len()) { return Err(not_admitted()); }
        let subject_key = CopyPublication {
            cell: realm.clone(), child: child.0.into_bytes(), fork_retry_key: fork_retry_key.wire_bytes(),
            parent: source.parent.0.into_bytes(), position: source.cut.position,
            time_micros: source.cut.time_micros.ok_or_else(not_admitted)?, feed_key: prepared.feed_key.clone(),
            name: name.map(|name| name.as_str().to_owned()), audience: audience.clone(), ceilings: ceilings.clone(),
        }.open(&proof.subject_public_key, &proof.signed_consent).map_err(|_| not_admitted())?;
        let member = proof.actor.member_in(&realm).ok_or_else(not_admitted)?;
        let incarnation = records.active_authority_incarnation(cell).await.map_err(|_| not_admitted())?;

        let binding = records.binding(cell, source.parent).await.map_err(|_| not_admitted())?.ok_or_else(not_admitted)?;
        if !binding.access.admits(Some(member)) { return Err(not_admitted()); }
        let pool = records.read_route(cell, source.parent).await.map_err(|_| not_admitted())?
            .map(|route| route.value.pool).ok_or_else(not_admitted)?;
        let monotonic = Arc::clone(monotonic);
        let observed_at = rtdb_effects::HeldSince::now(&monotonic);
        let roots = grant_roots.for_pool(pool.clone());
        let observed = roots.current().await.map_err(|_| not_admitted())?;
        let current = Arc::new(TrustRootFreshness::with_proof_clock(Arc::clone(proof_clock)));
        current.install(observed, observed_at);
        let root_snapshot = current.observed().map_err(|_| not_admitted())?;
        let chain = Chain::decode_cbor(&proof.signed_chain).map_err(|_| not_admitted())?;
        let now = wall.now();
        let capability = current.admit(&chain, subject_key, now).map_err(|_| not_admitted())?;
        let assigned = capability.tenant_member_key().ok_or_else(not_admitted)?;
        let key = match member {
            TenantMember::CapabilityKey { key_digest, .. } => Some(assigned == key_digest),
            TenantMember::Local { .. } | TenantMember::Oidc { .. } => None,
        };
        if !copy_export_step::actor_agrees(reservation.principal == actor::lifecycle_principal(assigned, &proof.actor), key) {
            return Err(not_admitted());
        }
        let permit = capability.authorize_copy_export(pool.as_str(), source.parent.0.into_bytes(), &binding.birth.feed_key,
            binding.access.explicit_ceilings(), proof.actor.clone(), now)
            .map_err(|_| not_admitted())?;
        let expiry = capability.expires_at();
        let fresh_until = permit.fresh_until();
        let provenance = permit.record_copy_export().map_err(|_| not_admitted())?;
        if *provenance.position().source() != GrantRootRegisters::stream(cell)? || *provenance.position().incarnation() != incarnation.into_bytes() {
            return Err(not_admitted());
        }
        let revocations = [actor::digest(Purpose::TerminalRevocation, &proof.actor), actor::authority_revocation(&realm, provenance.origin())];

        records.claim_with_terminal_revocations(cell, |snapshot| {
            let within = copy_export_step::before_expiry(wall.now().as_micros(), expiry.as_micros())
                && copy_export_step::proof_fresh(0, fresh_until.saturating_duration_since(monotonic.now()).as_nanos());
            let live = copy_export_step::observation_live(within, within && current.observed().is_err());
            let revoked = live && revocations.iter().any(|digest| snapshot.get(digest).is_some());
            if !copy_export_step::may_publish(live, revoked) {
                return Err(not_admitted());
            }
            let provenance = rtdb_wire::admission::encode_write_admission(&WriteAdmission { provenance, client_tag: None });
            Ok(CopyAttachPermit {
                child, child_birth_key: prepared.feed_key, name: name.cloned(), reservation: reservation.clone(), audience: audience.clone(),
                ceilings: ceilings.clone(),
                source: ExportedSource { source, birth_key: binding.birth.feed_key, pool, provenance },
                pools: capability.pool_ceiling().clone(),
                wall: Arc::clone(wall), monotonic, expires_at: expiry, fresh_until, revocations,
                roots, root_snapshot, current,
            })
        }).await.map_err(|_| not_admitted())
    }
}

fn not_admitted() -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::ACCESS_DENIED, "The requested copy source cannot admit publication")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rtdb_effects::{manual::FixedWall, system};
    use rtdb_value::coord::TerminalCut;
    use uuid::Uuid;

    use rtdb_cell_records::{records::{ForkSource, Pool}, registers::Registers};

    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_copy_claim_cannot_be_retargeted_or_survive_a_terminal_revocation() {
        let wall = FixedWall::at_micros(1_000_000);
        let monotonic = system::monotonic();
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let cell = Cell::new("cell");
        let pool = Pool::new("pool");
        let roots = GrantSource::new(registers.shared().clone(), cell.clone(), pool.clone());
        let observed_at = rtdb_effects::HeldSince::now(&monotonic);
        let current = Arc::new(TrustRootFreshness::new(Arc::clone(&monotonic)));
        current.install(roots.current().await.unwrap(), observed_at);
        let root_snapshot = current.observed().unwrap();
        let child = Db(Uuid::from_u128(31));
        let name = DatabaseName::parse("copy").unwrap();
        let other_name = DatabaseName::parse("unrequested").unwrap();
        let reservation = ReceiptKey { issued_at_millis: 9, principal: "assigned:member".into(), key: "copy".into() };
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let audience = TenantSelectors::for_local(realm.clone(), "recipient", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap();
        let other = TenantSelectors::for_local(realm, "other", rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]), None).unwrap();
        let source = ExportedSource {
            source: ForkSource { parent: Db(Uuid::from_u128(29)), cut: TerminalCut { position: 7, time_micros: None } },
            birth_key: vec![27], pool, provenance: vec![1, 2, 3],
        };
        let create = || CopyAttachPermit {
            child, child_birth_key: vec![28], name: Some(name.clone()), reservation: reservation.clone(), audience: audience.clone(),
            ceilings: ExplicitCeilings::NONE,
            source: source.clone(), pools: PoolCeiling::CellWide, wall: Arc::clone(&wall), monotonic: Arc::clone(&monotonic),
            expires_at: WallTime::from_micros(wall.now().as_micros() + 1_000_000), fresh_until: monotonic.now().saturating_add(Duration::from_secs(1)),
            revocations: [[4; 32], [5; 32]], roots: GrantSource::new(registers.shared().clone(), cell.clone(), source.pool.clone()),
            root_snapshot: Arc::clone(&root_snapshot), current: Arc::clone(&current),
        };
        let permit = create();
        let none = ExplicitCeilings::NONE;
        let key = rtdb_domain::tenant::TenantSelector::CapabilityKey { cell: CellName::try_from("cell".to_owned()).unwrap(), key_digest: [6; 32] };
        let keyed = TenantSelectors::try_from(std::collections::BTreeSet::from([key.clone()])).unwrap();
        let widened = ExplicitCeilings::declared(vec![rtdb_domain::tenant::ExplicitCeiling {
            identity: key, rights: rtdb_domain::tenant::ExtendedRights { erase: false, export: true },
        }], &keyed).unwrap();
        let other_receipt = ReceiptKey { key: "another".into(), ..reservation.clone() };
        assert!(permit.source(child, Some(&name), &other_receipt, &audience, &none).is_err());
        assert!(permit.source(child, Some(&name), &reservation, &audience, &widened).is_err());
        assert!(permit.source(child, Some(&other_name), &reservation, &audience, &none).is_err());
        assert!(permit.source(child, Some(&name), &reservation, &other, &none).is_err());
        assert!(permit.source(Db(Uuid::from_u128(32)), Some(&name), &reservation, &audience, &none).is_err());
        assert_eq!(permit.source(child, Some(&name), &reservation, &audience, &none).unwrap(), &source);
        assert_eq!(permit.claim(&records, &cell).await.unwrap(), source);

        let mut expired = create();
        expired.expires_at = wall.now();
        assert_eq!(expired.claim(&records, &cell).await.unwrap_err().code, rtdb_cell_records::errors::ACCESS_DENIED);
        let mut stale = create();
        stale.fresh_until = monotonic.now();
        assert_eq!(stale.claim(&records, &cell).await.unwrap_err().code, rtdb_cell_records::errors::ACCESS_DENIED);
        let queued = create();
        records.revoke_principal(&cell, [5; 32]).await.unwrap();
        assert_eq!(queued.claim(&records, &cell).await.unwrap_err().code, rtdb_cell_records::errors::ACCESS_DENIED);
    }
}
