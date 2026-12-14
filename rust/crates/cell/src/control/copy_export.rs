use std::sync::Arc;

use rtdb_effects::{Monotonic, Tick, WallClock, WallTime};
use rtdb_standing::ReceiptKey;
use rtdb_trust::{
    access::AccessVerb,
    actor::{self, Purpose},
    capability::{Chain, PoolRoots, RootRegisterRead},
    trust_roots::TrustRootFreshness,
};
use rtdb_value::{
    admission::{AuthorityPosition, WriteAdmission},
    error::{Anomaly, Result},
    names::CellName,
    tenant::{TenantMember, TenantSelector, TenantSelectors},
};
use sha2::{Digest, Sha256};

use crate::{grant_roots::{GrantRootRegisters, GrantSource}, name::DatabaseName, records::{Cell, ControlRecords, Db, ExportedSource}};

use super::{ControlPlane, CopyExportProof};

/// A checked fresh-audience publication for one prepared child and reservation.
pub(crate) struct CopyAttachPermit {
    child: Db,
    child_birth_key: Vec<u8>,
    name: Option<DatabaseName>,
    reservation: ReceiptKey,
    audience: TenantSelectors,
    source: ExportedSource,
    wall: Arc<dyn WallClock>,
    monotonic: Arc<dyn Monotonic>,
    expires_at: WallTime,
    fresh_until: Tick,
    revocations: [[u8; 32]; 2],
    roots: GrantSource,
    root_snapshot: Arc<PoolRoots>,
}

impl CopyAttachPermit {
    pub(crate) fn source(&self, child: Db, name: Option<&DatabaseName>, reservation: &ReceiptKey, audience: &TenantSelectors) -> Result<&ExportedSource> {
        if self.child != child || self.name.as_ref() != name || self.reservation != *reservation || self.audience != *audience {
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
            if self.wall.now() >= self.expires_at || self.monotonic.now() >= self.fresh_until
                || self.revocations.iter().any(|digest| snapshot.get(digest).is_some())
            {
                return Err(not_admitted());
            }
            Ok(self.source)
        }).await.map_err(|_| not_admitted())
    }
}

impl ControlPlane {
    pub(super) async fn copy_export(
        &self, child: Db, name: Option<&DatabaseName>, reservation: &ReceiptKey, audience: &TenantSelectors, proof: CopyExportProof,
    ) -> Result<CopyAttachPermit> {
        let records = self.desk.records();
        let cell = self.desk.cell();
        let realm = CellName::try_from(cell.as_str().to_owned()).map_err(|_| not_admitted())?;
        let member = proof.actor.member_in(&realm).ok_or_else(not_admitted)?;
        let incarnation = records.active_authority_incarnation(cell).await.map_err(|_| not_admitted())?;

        let prepared = records.named(cell, child).await.map_err(|_| not_admitted())?.map(|row| row.value).ok_or_else(not_admitted)?;
        let source = prepared.fork_source.ok_or_else(not_admitted)?;
        if prepared.feed_key.is_empty() { return Err(not_admitted()); }
        let binding = records.binding(cell, source.parent).await.map_err(|_| not_admitted())?.ok_or_else(not_admitted)?;
        if !binding.access.admits(Some(member)) { return Err(not_admitted()); }
        let pool = records.read_route(cell, source.parent).await.map_err(|_| not_admitted())?
            .map(|route| route.value.pool).ok_or_else(not_admitted)?;
        let monotonic = Arc::clone(self.dialer.monotonic());
        let observed_at = monotonic.now();
        let roots = self.grant_roots.for_pool(pool.clone());
        let observed = roots.current().await.map_err(|_| not_admitted())?;
        let current = Arc::new(TrustRootFreshness::with_proof_clock(Arc::clone(&self.proof_clock)));
        current.install(observed, observed_at);
        let root_snapshot = current.observed().map_err(|_| not_admitted())?;
        let chain = Chain::decode_cbor(&proof.signed_chain).map_err(|_| not_admitted())?;
        let now = self.wall.now();
        let capability = current.admit(&chain, proof.subject_key, now).map_err(|_| not_admitted())?;
        let assigned = capability.tenant_member_key().ok_or_else(not_admitted)?;
        if reservation.principal != actor::lifecycle_principal(assigned, &proof.actor)
            || !capability.admits_lifecycle(AccessVerb::Fork, now).map_err(|_| not_admitted())?
            || matches!(member, TenantMember::CapabilityKey { key_digest, .. } if assigned != key_digest)
        {
            return Err(not_admitted());
        }
        let permit = capability.authorize_copy_export(pool.as_str(), source.parent.0.into_bytes(), &binding.birth.feed_key, proof.actor.clone(), now)
            .map_err(|_| not_admitted())?;
        let stream = Sha256::new_with_prefix(b"rtdb.authz/grant-root-source/v1\0").chain_update(GrantRootRegisters::key(cell)?.as_bytes())
            .finalize().into();
        let position = AuthorityPosition::from_coordinates(1, stream, incarnation.into_bytes(), permit.observed_cell_version())?;
        let expiry = capability.expires_at();
        let fresh_until = permit.fresh_until();
        let provenance = permit.record_copy_export(position).map_err(|_| not_admitted())?;
        let revocations = [actor::digest(Purpose::TerminalRevocation, &proof.actor), actor::authority_revocation(&realm, provenance.origin())];

        records.claim_with_terminal_revocations(cell, |snapshot| {
            if self.wall.now() >= expiry || monotonic.now() >= fresh_until
                || revocations.iter().any(|digest| snapshot.get(digest).is_some())
            {
                return Err(not_admitted());
            }
            let provenance = rtdb_wire::admission::encode_write_admission(&WriteAdmission { provenance, client_tag: None });
            Ok(CopyAttachPermit {
                child, child_birth_key: prepared.feed_key, name: name.cloned(), reservation: reservation.clone(), audience: audience.clone(),
                source: ExportedSource { source, birth_key: binding.birth.feed_key, pool, provenance },
                wall: Arc::clone(&self.wall), monotonic, expires_at: expiry, fresh_until, revocations,
                roots, root_snapshot,
            })
        }).await.map_err(|_| not_admitted())
    }
}

fn not_admitted() -> Anomaly {
    Anomaly::from_code(crate::errors::ACCESS_DENIED, "The requested copy source cannot admit publication")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_value::coord::TerminalCut;
    use uuid::Uuid;

    use crate::{records::{ForkSource, Pool}, registers::Registers};

    use super::*;

    #[tokio::test]
    async fn a_copy_claim_cannot_be_retargeted_or_survive_a_terminal_revocation() {
        let clocks = DeterministicEffects::new(Seed(47), FaultPlan::empty()).unwrap();
        let wall = Arc::clone(clocks.effects().wall());
        let monotonic = Arc::clone(clocks.effects().monotonic());
        let registers = Registers::in_memory();
        let records = registers.control_records();
        let cell = Cell::new("cell");
        let pool = Pool::new("pool");
        let roots = GrantSource::new(registers.shared().clone(), cell.clone(), pool.clone());
        let root_snapshot = Arc::new(roots.current().await.unwrap());
        let child = Db(Uuid::from_u128(31));
        let name = DatabaseName::parse("copy").unwrap();
        let other_name = DatabaseName::parse("unrequested").unwrap();
        let reservation = ReceiptKey { issued_at_millis: 9, principal: "assigned:member".into(), key: "copy".into() };
        let realm = CellName::try_from("cell".to_owned()).unwrap();
        let audience = TenantSelectors::for_local(realm.clone(), "recipient", None).unwrap();
        let other = TenantSelectors::for_local(realm, "other", None).unwrap();
        let source = ExportedSource {
            source: ForkSource { parent: Db(Uuid::from_u128(29)), cut: TerminalCut { position: 7, time_micros: None } },
            birth_key: vec![27], pool, provenance: vec![1, 2, 3],
        };
        let create = || CopyAttachPermit {
            child, child_birth_key: vec![28], name: Some(name.clone()), reservation: reservation.clone(), audience: audience.clone(),
            source: source.clone(), wall: Arc::clone(&wall), monotonic: Arc::clone(&monotonic),
            expires_at: WallTime::from_micros(wall.now().as_micros() + 1_000_000), fresh_until: monotonic.now().saturating_add(Duration::from_secs(1)),
            revocations: [[4; 32], [5; 32]], roots: GrantSource::new(registers.shared().clone(), cell.clone(), source.pool.clone()),
            root_snapshot: Arc::clone(&root_snapshot),
        };
        let permit = create();
        assert!(permit.source(child, Some(&other_name), &reservation, &audience).is_err());
        assert!(permit.source(child, Some(&name), &reservation, &other).is_err());
        assert!(permit.source(Db(Uuid::from_u128(32)), Some(&name), &reservation, &audience).is_err());
        assert_eq!(permit.source(child, Some(&name), &reservation, &audience).unwrap(), &source);
        assert_eq!(permit.claim(&records, &cell).await.unwrap(), source);

        let queued = create();
        records.revoke_principal(&cell, [5; 32]).await.unwrap();
        assert_eq!(queued.claim(&records, &cell).await.unwrap_err().code, crate::errors::ACCESS_DENIED);
    }
}
