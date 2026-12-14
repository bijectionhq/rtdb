//! The signed per-founder authority, outside the replayable database roots.

use std::num::NonZeroU64;

use rtdb_identity::{NodeIdentity, PoolRole, Trust};
use rtdb_tx::founder_authority::{FounderAuthority, FounderEdit, FounderEditOutcome, StaleWorkBound, signing_bytes};
use rtdb_unit_store::{crypt::lineage_secrets, unit_store::UnitStore};
use rtdb_value::{error::{ConflictKind, Kind}, names::CellName};
use serde::{Deserialize, Serialize};

use rtdb_standing::ReceiptKey;
use super::{check_receipt_admission, Anomaly, CasOutcome, Cell, ControlFamily, ControlRecords, DEFAULT_CAS_BUDGET, Db, Pool, Register, Result};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SignedFounder {
    canonical_body: Vec<u8>,
    control_signature: Vec<u8>,
    control_certificate_chain: Vec<Vec<u8>>,
    signer_spki: Vec<u8>,
}

impl SignedFounder {
    fn sign(value: &FounderAuthority, control: &NodeIdentity) -> Result<Self> {
        let scope = control.scope();
        if !scope.is_control() || &scope.cell != value.cell() || control.role() != rtdb_identity::PoolRole::Member {
            return Err(Anomaly::from_code(crate::errors::CONTROL_POOL, "Founder authority requires the same cell's Control identity"));
        }
        let signer = control.signer();
        let canonical_body = value.canonical_body();
        Ok(Self {
            control_signature: signer.sign(&signing_bytes(&canonical_body))?,
            control_certificate_chain: control.chain().iter().map(|der| der.as_ref().to_vec()).collect(),
            signer_spki: signer.spki(),
            canonical_body,
        })
    }

    fn verify(&self, cell: &Cell, db: Db, trust: &Trust) -> Result<FounderAuthority> {
        let chain: Vec<_> = self.control_certificate_chain.iter()
            .map(|der| rustls::pki_types::CertificateDer::from(der.as_slice()))
            .collect();
        let signer = trust.historical_client(&chain)?;
        let key = rtdb_crypto::PublicKey::from_spki(&self.signer_spki)?;
        if !signer.scope.is_control() || signer.scope.cell.as_str() != cell.as_str()
            || signer.role != PoolRole::Member || signer.key != key.digest()
            || !key.verify_der_signature(&signing_bytes(&self.canonical_body), &self.control_signature)
        {
            return Err(unavailable("Unable to verify the Control-signed founder entry"));
        }
        let value = FounderAuthority::from_canonical_body(&self.canonical_body)?;
        if value.cell().as_str() != cell.as_str() || value.founder() != *db.0.as_bytes() {
            return Err(unavailable("The signed founder entry disagrees with its authenticated register key"));
        }
        Ok(value)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FounderRegister {
    authority: SignedFounder,
    receipt_pool: Pool,
    decisions: Vec<FounderDecision>,
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FounderRaise {
    pub expected_revision: NonZeroU64,
    pub bound_micros: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FounderDecision {
    key: ReceiptKey,
    request: FounderRaise,
    outcome: FounderOutcome,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FounderOutcome {
    Accepted(SignedFounder),
    RevisionConflict,
    BoundLowered,
}

impl FounderOutcome {
    fn open(&self, cell: &Cell, db: Db, trust: &Trust) -> Result<FounderAuthority> {
        match self {
            Self::Accepted(signed) => signed.verify(cell, db, trust),
            Self::RevisionConflict => Err(Anomaly::from_code(Kind::Conflict(ConflictKind::OptimisticConflict).code(),
                "The founder entry no longer has the expected revision")),
            Self::BoundLowered => Err(Anomaly::from_code(crate::errors::STALE_WORK_BOUND_LOWERED,
                "A founder's declared stale-work bound cannot be lowered")),
        }
    }
}

impl ControlRecords {
    fn founders(&self) -> Register<FounderRegister> {
        self.store().family(ControlFamily::FounderAuthority.declaration())
    }

    pub(crate) async fn create_founder_authority(
        &self, cell: &Cell, db: Db, pool: &Pool, initial_bound: StaleWorkBound, control: &NodeIdentity,
    ) -> Result<()> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&db.to_string()])?;
        let value = FounderAuthority::birth(CellName::try_from(cell.as_str().to_owned())?, *db.0.as_bytes(), initial_bound)?;
        let fresh = FounderRegister {
            authority: SignedFounder::sign(&value, control)?,
            receipt_pool: pool.clone(),
            decisions: Vec::new(),
        };
        if let CasOutcome::Conflict = register.create(&key, &fresh).await? {
            let existing = register.read(&key).await?
                .ok_or_else(|| unavailable("The founder authority disappeared after its create"))?;
            existing.value.authority.verify(cell, db, control.trust())?;
            if &existing.value.receipt_pool != pool {
                return Err(unavailable("The founder authority belongs to a different commissioning pool"));
            }
        }
        Ok(())
    }

    /// Opens a committed founder entry under the cell's configured regional trust.
    pub async fn founder_authority(&self, cell: &Cell, db: Db, trust: &Trust) -> Result<FounderAuthority> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&db.to_string()])?;
        let record = register.read(&key).await?.ok_or_else(|| unavailable("The founder entry is unavailable"))?;
        record.value.authority.verify(cell, db, trust)
    }

    /// Reads the current declaration of the founder named by a member's immutable birth record.
    pub(crate) async fn member_founder_authority(
        &self, cell: &Cell, domain: &UnitStore, member: Db, trust: &Trust,
    ) -> Result<FounderAuthority> {
        let founder = lineage_secrets::lineage_of(domain, member.0).await?;
        self.founder_authority(cell, Db(founder), trust).await
    }

    /// Commits the keyed decision and the signed authority under the same register tag.
    pub(crate) async fn raise_stale_work_bound(
        &self, cell: &Cell, db: Db, request: FounderRaise, receipt: &ReceiptKey,
        now_millis: i64, max_future_skew_millis: i64, control: &NodeIdentity,
    ) -> Result<FounderAuthority> {
        let register = self.founders();
        let key = register.key(cell.as_str(), &[&db.to_string()])?;
        let mut observed: Option<(FounderAuthority, Pool)> = None;
        for _ in 0..DEFAULT_CAS_BUDGET {
            let record = register.read(&key).await?.ok_or_else(|| unavailable("The founder entry is unavailable"))?;
            let mut next = record.value;
            let current = next.authority.verify(cell, db, control.trust())?;
            if let Some((previous, pool)) = &observed
                && (current.entry_revision() < previous.entry_revision()
                    || (current.entry_revision() == previous.entry_revision() && &current != previous)
                    || &next.receipt_pool != pool)
            {
                return Err(unavailable("The founder entry regressed or equivocated during replacement"));
            }

            let watermark = self.founder_receipt_watermark(&next.receipt_pool).await?;
            check_receipt_admission(receipt, now_millis, max_future_skew_millis, watermark)?;
            if let Some(decision) = next.decisions.iter().find(|decision| &decision.key == receipt) {
                if decision.request != request {
                    return Err(Anomaly::from_code(crate::errors::RETRY_CONFLICT, "Retry key was already used for a different founder raise"));
                }
                return decision.outcome.open(cell, db, control.trust());
            }

            let outcome = if current.entry_revision() == request.expected_revision {
                match FounderEdit::RaiseStaleWorkBound(request.bound_micros).apply(&current)? {
                    FounderEditOutcome::Raised(raised) => {
                        next.authority = SignedFounder::sign(&raised, control)?;
                        FounderOutcome::Accepted(next.authority.clone())
                    }
                    FounderEditOutcome::Unchanged => FounderOutcome::Accepted(next.authority.clone()),
                    FounderEditOutcome::Lowered => FounderOutcome::BoundLowered,
                }
            } else {
                FounderOutcome::RevisionConflict
            };
            next.decisions.retain(|decision| decision.key.issued_at_millis > watermark);
            next.decisions.push(FounderDecision { key: receipt.clone(), request, outcome });
            if let CasOutcome::Applied(_) = register.cas(&key, Some(&record.tag), &next).await? {
                return next.decisions.last().expect("the installed decision").outcome.open(cell, db, control.trust());
            }
            observed = Some((current, next.receipt_pool));
        }
        Err(unavailable("Unable to settle the founder entry replacement"))
    }

    async fn founder_receipt_watermark(&self, pool: &Pool) -> Result<i64> {
        Ok(self.receipt_watermarks().read(&self.receipt_watermark_key(pool)?).await?
            .map_or(i64::MIN, |record| record.value))
    }
}

fn unavailable(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, message)
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use rtdb_blob::{StorageRoot, faulty::Faulty, memory::MemoryBlobStore};
    use rtdb_effects::deterministic::{CallFault, CallRule, DeterministicEffects, FaultPlan, Occurrence, ProcessIdentity, Seed};
    use rtdb_identity::{NodeSubject, PoolAddress, UrnSubjectCodec, local::LocalAuthority};
    use rtdb_store::register::RegisterStore;
    use rtdb_value::{error::{OutcomeEffect, Retry}, names::NodeId};
    use uuid::Uuid;

    use super::*;
    use crate::test_support::receipt_watermark::advance_after_write;

    async fn control_identity(effects: &DeterministicEffects) -> NodeIdentity {
        let ports = effects.effects();
        let wall = ports.wall();
        let authority = LocalAuthority::new(Arc::clone(wall), Duration::from_secs(60), UrnSubjectCodec::rtdb()).unwrap();
        let subject = NodeSubject::member(NodeId::new(Uuid::from_u128(1)).unwrap(), PoolAddress::control("c1").unwrap());
        NodeIdentity::obtain(&authority.caller(subject), authority.trust(), wall.now().to_system_time().unwrap()).await.unwrap()
    }

    #[test]
    fn founder_authority_requires_a_trusted_control_certificate_for_the_signing_key() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        effects.block_on(async {
            let control = control_identity(&effects).await;
            let foreign_control = control_identity(&effects).await;
            let cell = Cell::new("c1");
            let founder = Db(Uuid::from_u128(2));
            let value = FounderAuthority::birth(CellName::try_from("c1".to_owned()).unwrap(), *founder.0.as_bytes(), StaleWorkBound::Undeclared).unwrap();
            let signed = SignedFounder::sign(&value, &control).unwrap();
            assert_eq!(signed.verify(&cell, founder, control.trust()).unwrap(), value);
            assert!(signed.verify(&cell, founder, foreign_control.trust()).is_err());
            assert!(signed.verify(&cell, Db(Uuid::from_u128(3)), control.trust()).is_err());

            let mut substituted_key = signed;
            let other_signer = foreign_control.signer();
            substituted_key.signer_spki = other_signer.spki();
            substituted_key.control_signature = other_signer
                .sign(&signing_bytes(&substituted_key.canonical_body)).unwrap();
            assert!(substituted_key.verify(&cell, founder, control.trust()).is_err());
        });
    }

    #[test]
    fn a_loss_successor_reads_the_live_founder_bound_after_its_parent_is_disposed() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let (opened, _) = MemoryBlobStore::new("founder-inheritance")
            .open_with_retirement(&StorageRoot::root()).unwrap();
        let records = ControlRecords::new(opened.registers);
        effects.block_on(async {
            let identity = control_identity(&effects).await;
            let [founder, child, successor] = [2, 3, 4].map(|id| Db(Uuid::from_u128(id)));
            let cell = Cell::new("c1");
            let pool = Pool::new("commissioning");
            let domain = rtdb_unit_store::memory::units();
            let initial = StaleWorkBound::Declared(5);
            records.create_founder_authority(&cell, founder, &pool, initial, &identity).await.unwrap();
            lineage_secrets::write_birth(&domain, founder.0, founder.0).await.unwrap();
            lineage_secrets::write_birth(&domain, child.0, founder.0).await.unwrap();
            lineage_secrets::write_birth(&domain, successor.0, child.0).await.unwrap();

            let read = |member| records.member_founder_authority(&cell, &domain, member, identity.trust());
            let inherited = read(child).await.unwrap();
            assert_eq!(inherited.founder(), *founder.0.as_bytes());
            assert_eq!(inherited.stale_work_bound(), initial);
            assert_eq!(inherited.entry_revision(), NonZeroU64::MIN);

            lineage_secrets::forget_birth(&domain, child.0).await.unwrap();
            assert!(read(child).await.is_err());
            let retry = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: "raise".into() };
            let request = FounderRaise { expected_revision: inherited.entry_revision(), bound_micros: 10 };
            let raised = records.raise_stale_work_bound(&cell, founder, request, &retry, 102, 1_000, &identity).await.unwrap();
            records.create_founder_authority(&cell, founder, &pool, initial, &identity).await.unwrap();
            assert_eq!(read(successor).await.unwrap(), raised);
            assert_eq!(raised.stale_work_bound(), StaleWorkBound::Declared(10));
        });
    }

    #[test]
    fn a_founder_raise_returns_its_installed_outcome_when_the_watermark_overtakes_its_cas() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let blob = MemoryBlobStore::new("founder-watermark-race");
        let (opened, _) = blob.open_with_retirement(&StorageRoot::root()).unwrap();
        let plain = ControlRecords::new(opened.registers);
        effects.block_on(async {
            let identity = control_identity(&effects).await;
            let cell = Cell::new("c1");
            let founder = Db(Uuid::from_u128(2));
            let pool = Pool::new("commissioning");
            plain.create_founder_authority(&cell, founder, &pool, StaleWorkBound::Undeclared, &identity).await.unwrap();

            let retry = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: "raise".into() };
            let request = FounderRaise { expected_revision: NonZeroU64::MIN, bound_micros: 10 };
            let register = plain.founders().key(cell.as_str(), &[&founder.to_string()]).unwrap();
            let records = advance_after_write(&blob, &register, pool.clone(), retry.issued_at_millis);
            let raised = records.raise_stale_work_bound(&cell, founder, request, &retry, 102, 1_000, &identity).await.unwrap();

            assert_eq!(raised.stale_work_bound(), StaleWorkBound::Declared(10));
            assert_eq!(raised.entry_revision().get(), 2);
            assert_eq!(plain.founder_authority(&cell, founder, identity.trust()).await.unwrap(), raised);
            assert_eq!(plain.founder_receipt_watermark(&pool).await.unwrap(), retry.issued_at_millis);
            let error = records.raise_stale_work_bound(&cell, founder, request, &retry, 103, 1_000, &identity).await.unwrap_err();
            assert_eq!(error.code, crate::errors::RECEIPT_EXPIRED);
            assert_eq!(error.effect(), OutcomeEffect::MayHaveApplied);
            assert_eq!(error.retry(), Retry::ResolveFirst);
        });
    }

    #[test]
    fn a_founder_retry_recovers_the_first_raise_after_lost_ack_and_a_second_raise() {
        let faults = FaultPlan::empty().with_call_rule(CallRule {
            process: None,
            domain: "blob".into(),
            operation: Some("replace".into()),
            detail: None,
            occurrence: Occurrence::At(0),
            fault: CallFault::LoseAck,
        });
        let effects = DeterministicEffects::new(Seed(1), faults).unwrap();
        let (opened, _) = MemoryBlobStore::new("founder-authority")
            .open_decorated(&StorageRoot::root(), |inner| {
                Arc::new(Faulty::new(inner, effects.consultation(), ProcessIdentity::new("control")))
            }).unwrap();
        let records = ControlRecords::on(RegisterStore::new(opened.registers));
        effects.block_on(async {
            let identity = control_identity(&effects).await;
            let cell = Cell::new("c1");
            let founder = Db(Uuid::from_u128(2));
            let pool = Pool::new("commissioning");
            records.create_founder_authority(&cell, founder, &pool, StaleWorkBound::Undeclared, &identity).await.unwrap();

            let retry = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: "first".into() };
            let first = FounderRaise { expected_revision: NonZeroU64::MIN, bound_micros: 10 };
            let raise = |key, request| records.raise_stale_work_bound(&cell, founder, request, key, 102, 1_000, &identity);
            assert_eq!(raise(&retry, first).await.unwrap_err().code, rtdb_store::errors::OUTCOME_UNKNOWN);
            let original = records.founder_authority(&cell, founder, identity.trust()).await.unwrap();
            assert_eq!(original.stale_work_bound(), StaleWorkBound::Declared(10));

            let second_key = ReceiptKey { issued_at_millis: 101, key: "second".into(), ..retry.clone() };
            let second = FounderRaise { expected_revision: original.entry_revision(), bound_micros: 20 };
            let latest = raise(&second_key, second).await.unwrap();
            assert_eq!(latest.stale_work_bound(), StaleWorkBound::Declared(20));
            assert_eq!(latest.entry_revision().get(), 3);

            records.advance_receipt_watermark(&Pool::new("another-pool"), retry.issued_at_millis).await.unwrap();
            assert_eq!(raise(&retry, first).await.unwrap(), original);
            assert_eq!(raise(&retry, second).await.unwrap_err().code, crate::errors::RETRY_CONFLICT);
            assert_eq!(records.founder_authority(&cell, founder, identity.trust()).await.unwrap(), latest);

            records.advance_receipt_watermark(&pool, retry.issued_at_millis).await.unwrap();
            assert_eq!(raise(&retry, first).await.unwrap_err().code, crate::errors::RECEIPT_EXPIRED);
            let equal_key = ReceiptKey { issued_at_millis: 102, key: "equal".into(), ..retry.clone() };
            let equal = FounderRaise { expected_revision: latest.entry_revision(), bound_micros: 20 };
            assert_eq!(raise(&equal_key, equal).await.unwrap(), latest);
            assert_eq!(raise(&second_key, second).await.unwrap(), latest);

            let register = records.founders();
            let key = register.key(cell.as_str(), &[&founder.to_string()]).unwrap();
            let retained = register.read(&key).await.unwrap().unwrap().value.decisions;
            assert!(retained.iter().map(|decision| &decision.key).eq([&second_key, &equal_key]));
        });
    }

    #[test]
    fn lowering_a_declared_bound_replays_its_typed_refusal_after_a_later_raise() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let (opened, _) = MemoryBlobStore::new("founder-lowering")
            .open_with_retirement(&StorageRoot::root()).unwrap();
        let records = ControlRecords::new(opened.registers);
        effects.block_on(async {
            let control = control_identity(&effects).await;
            let cell = Cell::new("c1");
            let founder = Db(Uuid::from_u128(2));
            let pool = Pool::new("commissioning");
            records.create_founder_authority(&cell, founder, &pool, StaleWorkBound::Undeclared, &control).await.unwrap();

            let raise = |key: &'static str, expected_revision, bound_micros| {
                let receipt = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: key.into() };
                let request = FounderRaise { expected_revision, bound_micros };
                let records = &records;
                let cell = &cell;
                let control = &control;
                async move {
                    records.raise_stale_work_bound(cell, founder, request, &receipt, 102, 1_000, control).await
                }
            };
            let initial = raise("declare", NonZeroU64::MIN, 20).await.unwrap();
            let refuse = || raise("lower", initial.entry_revision(), 10);
            assert_eq!(refuse().await.unwrap_err().code, crate::errors::STALE_WORK_BOUND_LOWERED);
            assert_eq!(records.founder_authority(&cell, founder, control.trust()).await.unwrap(), initial);

            let latest = raise("higher", initial.entry_revision(), 30).await.unwrap();
            assert_eq!(refuse().await.unwrap_err().code, crate::errors::STALE_WORK_BOUND_LOWERED);
            assert_eq!(records.founder_authority(&cell, founder, control.trust()).await.unwrap(), latest);
        });
    }
}
