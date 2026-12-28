//! The founder authority of a family member, whose birth record alone names its founder.

#[cfg(feature = "founder")]
use rtdb_cell_registers::records::ControlRecords;
use rtdb_unit_store::birth_records;
use rtdb_register_schema::register::Db;
#[cfg(feature = "founder")]
use rtdb_register_schema::register::Cell;
#[cfg(feature = "founder")]
use rtdb_cell_registers::founder_declaration::FounderAuthority;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;

/// Resolves the founder from the member's immutable birth record, including inherited families.
pub async fn member_founder(domain: &UnitStore, member: Db) -> Result<Db> {
    birth_records::lineage_of(domain, member.0).await.map(Db)
}

#[cfg(feature = "founder")]
/// Reads the current declaration of the founder named by a member's immutable birth record.
pub async fn member_founder_authority(
    records: &ControlRecords, cell: &Cell, domain: &UnitStore, member: Db,
) -> Result<FounderAuthority> {
    records.founder_authority(cell, member_founder(domain, member).await?).await
}

#[cfg(test)]
mod tests {
    use rtdb_value::error::public;
    use std::{num::NonZeroU64, sync::Arc, time::Duration};

    use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
    use rtdb_cell_registers::{records::FounderRaise, standing::ReceiptKey};
    use rtdb_domain::names::NodeId;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_identity::{NodeIdentity, UrnSubjectCodec, local::LocalAuthority};
    use rtdb_identity_records::{NodeSubject, PoolAddress, SubjectCodec};
    use rtdb_register_schema::register::Pool;
    use rtdb_domain::stale_work::StaleWorkBound;
    use rtdb_value::error::{OutcomeEffect, Retry};
    use uuid::Uuid;

    use super::*;

    async fn control_identity(effects: &DeterministicEffects) -> NodeIdentity {
        let ports = effects.effects();
        let wall = ports.wall();
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), Arc::clone(wall), Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
        let subject = NodeSubject::member(NodeId::new(Uuid::from_u128(1)).unwrap(), PoolAddress::control("c1").unwrap());
        NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), wall.now().to_system_time().unwrap()).await.unwrap()
    }

    #[test]
    fn a_loss_successor_reads_the_live_founder_bound_after_its_parent_is_disposed() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let (opened, _) = MemoryBlobStore::new("founder-inheritance")
            .open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let records = ControlRecords::new(opened.registers);
        effects.block_on(async {
            let identity = control_identity(&effects).await;
            let [founder, child, successor] = [2, 3, 4].map(|id| Db(Uuid::from_u128(id)));
            let cell = Cell::new("c1");
            let pool = Pool::new("commissioning");
            let domain = rtdb_unit_store::memory::units();
            let initial = StaleWorkBound::Declared(5);
            records.create_founder_authority(&cell, founder, &pool, initial, &identity).await.unwrap();
            birth_records::write_birth(&domain, founder.0, founder.0).await.unwrap();
            birth_records::write_birth(&domain, child.0, founder.0).await.unwrap();
            birth_records::write_birth(&domain, successor.0, child.0).await.unwrap();
            assert_eq!(member_founder(&domain, successor).await.unwrap(), founder);
            let mut successor_birth = rtdb_cell_registers::records::NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()));
            successor_birth.succeeds = Some(child);
            records.create_named(&cell, successor, &successor_birth).await.unwrap();

            let retry = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: "raise".into() };
            let request = FounderRaise { expected_revision: NonZeroU64::MIN, bound_micros: 10 };
            let not_a_founder = public::NOT_A_FOUNDER;
            assert!(records.founder_authority(&cell, successor).await.unwrap_err().has_detail(not_a_founder));
            let rejected = records.raise_stale_work_bound(&cell, successor, request, &retry, 102, 1_000, &identity)
                .await.unwrap_err();
            assert!(rejected.has_detail(not_a_founder));
            assert_eq!(rejected.retry(), Retry::Never);
            assert_eq!(rejected.effect(), OutcomeEffect::NotApplied);
            assert!(records.create_founder_authority(&cell, successor, &pool, initial, &identity).await
                .unwrap_err().has_detail(not_a_founder));

            let read = |member| member_founder_authority(&records, &cell, &domain, member);
            let inherited = read(child).await.unwrap();
            assert_eq!(inherited.founder(), *founder.0.as_bytes());
            assert_eq!(inherited.stale_work_bound(), initial);
            assert_eq!(inherited.entry_revision(), NonZeroU64::MIN);

            birth_records::forget_birth(&domain, child.0).await.unwrap();
            assert!(read(child).await.is_err());
            let raised = records.raise_stale_work_bound(&cell, founder, request, &retry, 102, 1_000, &identity).await.unwrap();
            records.create_founder_authority(&cell, founder, &pool, initial, &identity).await.unwrap();
            assert_eq!(read(successor).await.unwrap(), raised);
            assert_eq!(raised.stale_work_bound(), StaleWorkBound::Declared(10));
        });
    }

    #[test]
    fn an_inherited_family_reads_and_raises_its_founder_bound_in_the_partner_cell() {
        let effects = DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap();
        let (opened, _) = MemoryBlobStore::new("founder-inherited")
            .open_with_retirement(rtdb_effects::system::monotonic(), rtdb_effects::system::entropy(), &StorageRoot::root()).unwrap();
        let records = ControlRecords::new(opened.registers);
        effects.block_on(async {
            let identity = control_identity(&effects).await;
            // The founder lived in the lost Cell; only its replacement member is named here.
            let [founder, replacement] = [2, 20].map(|id| Db(Uuid::from_u128(id)));
            let cell = Cell::new("c1");
            let pool = Pool::new("partner");
            let domain = rtdb_unit_store::memory::units();
            let region = rtdb_recovery_proof::replaced::ReplacedRegion::new("east-cell", Uuid::from_u128(0xe1), "east", rtdb_value::timestamp::Timestamp(17), rtdb_value::timestamp::Timestamp(17)).unwrap();
            let region = rtdb_recovery_proof::replaced::ReplacedRegions::default().followed_by(region).unwrap();
            birth_records::inherit_birth(&domain, replacement.0, founder.0, &region).await.unwrap();
            let mut birth = rtdb_cell_registers::records::NamedRecord::at_birth(None, Some(rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap()));
            birth.succeeds = Some(Db(Uuid::from_u128(1)));
            records.create_named(&cell, replacement, &birth).await.unwrap();
            assert!(member_founder_authority(&records, &cell, &domain, replacement).await.unwrap_err()
                .has_detail(public::FOUNDER_UNDECLARED));

            let certified = StaleWorkBound::Declared(5);
            let inherited = records.inherit_founder_authority(&cell, founder, &pool, certified, &identity).await.unwrap();
            assert_eq!(inherited.stale_work_bound(), certified);
            assert_eq!(inherited.entry_revision(), NonZeroU64::MIN);
            assert_eq!(records.inherit_founder_authority(&cell, founder, &pool, certified, &identity).await.unwrap(), inherited);
            assert_eq!(member_founder_authority(&records, &cell, &domain, replacement).await.unwrap(), inherited);
            assert_eq!(records.founder_authority(&cell, founder).await.unwrap(), inherited);

            let retry = ReceiptKey { issued_at_millis: 100, principal: "operator".into(), key: "raise".into() };
            let request = FounderRaise { expected_revision: NonZeroU64::MIN, bound_micros: 10 };
            let raised = records.raise_stale_work_bound(&cell, founder, request, &retry, 102, 1_000, &identity).await.unwrap();
            assert_eq!(raised.stale_work_bound(), StaleWorkBound::Declared(10));
            // A sibling import certified at a lower bound never lowers the held entry, and a higher one raises it.
            assert_eq!(records.inherit_founder_authority(&cell, founder, &pool, certified, &identity).await.unwrap(), raised);
            let higher = records.inherit_founder_authority(&cell, founder, &Pool::new("other"), StaleWorkBound::Declared(20), &identity)
                .await.unwrap();
            assert_eq!(higher.stale_work_bound(), StaleWorkBound::Declared(20));
            assert_eq!(member_founder_authority(&records, &cell, &domain, replacement).await.unwrap(), higher);

            let not_a_founder = public::NOT_A_FOUNDER;
            assert!(records.inherit_founder_authority(&cell, replacement, &pool, certified, &identity).await
                .unwrap_err().has_detail(not_a_founder));
        });
    }
}
