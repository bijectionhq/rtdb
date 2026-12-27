use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

use parking_lot::Mutex;

use super::*;
use super::erase_seal::{
    AppendGroup, EraseActivation, FamilyErase, SealMaterial, SealPoint, SealPreparation, SealRefusal, SourceIssuance, StandingErase,
    TargetClosure, TargetEvidence,
    activation_for_test,
};
use rtdb_value::{coord::{DatabaseId, LogId, Lsn, Version, WriterEpoch}, timestamp::Timestamp, key_id::KeyId};
use std::collections::BTreeSet;

use super::recovery::family_state::{FamilyEraseEffect, FamilyHeads, RegionalFamilyMaterial, RegionalMedium};

struct Journal {
    family: FamilyAddress,
    entries: Mutex<Vec<HeadIdentity>>,
    unavailable: AtomicBool,
    lose_reply: AtomicBool,
}

#[async_trait]
impl FamilyWitnessRead for Journal {
    async fn read_index(&self, family: &FamilyAddress) -> Result<Option<HeadIdentity>> {
        assert_eq!(family, &self.family);
        if self.unavailable.load(SeqCst) {
            return Err(Anomaly::from_code(KEY_HOME, "No witness quorum"));
        }
        Ok(self.entries.lock().last().copied())
    }

    async fn committed_at(&self, family: &FamilyAddress, revision: u64) -> Result<HeadIdentity> {
        assert_eq!(family, &self.family);
        Ok(self.entries.lock()[(revision - 1) as usize])
    }
}

#[async_trait]
impl FamilyWitness for Journal {
    async fn compare_and_advance(
        &self, family: &FamilyAddress, expected: Option<HeadIdentity>, successor: HeadIdentity,
    ) -> Result<()> {
        assert_eq!(family, &self.family);
        let mut entries = self.entries.lock();
        if entries.last().copied() != expected {
            return Err(Anomaly::from_code(KEY_HOME, "Concurrent family advance"));
        }
        entries.push(successor);
        if self.lose_reply.swap(false, SeqCst) {
            self.unavailable.store(true, SeqCst);
            Err(Anomaly::from_code(KEY_HOME, "Family advance reply lost"))
        } else {
            Ok(())
        }
    }
}

struct Region {
    name: &'static str,
    material: Mutex<RegionalMaterial>,
    unavailable: AtomicBool,
    return_other_header: AtomicBool,
    opened: std::sync::atomic::AtomicUsize,
}

#[derive(Default)]
struct RegionalMaterial {
    headers: Vec<FamilyHeader>,
    settled: Vec<(HeadIdentity, AdvanceOutcome)>,
}

#[async_trait]
impl FamilyMaterial for Region {
    async fn registered_shipments(&self) -> Result<Vec<(String, recovery::CertificateBody)>> { unreachable!() }

    async fn prepare(&self, header: &FamilyHeader) -> Result<()> {
        if self.unavailable.load(SeqCst) {
            return Err(Anomaly::from_code(KEY_HOME, "Unavailable region"));
        }
        let mut material = self.material.lock();
        if material.settled.iter().any(|(identity, outcome)| {
            *identity == header.identity() && matches!(outcome, AdvanceOutcome::Superseded { .. })
        }) {
            return Err(Anomaly::from_code(KEY_HOME, "Preparation epoch closed"));
        }
        if !material.headers.contains(header) {
            material.headers.push(header.clone());
        }
        Ok(())
    }

    async fn settle(&self, preparation: &ResolvedPreparation<'_>) -> Result<()> {
        if self.unavailable.load(SeqCst) {
            return Err(Anomaly::from_code(KEY_HOME, "Unavailable region"));
        }
        let header = preparation.header();
        let outcome = preparation.outcome();
        let mut material = self.material.lock();
        let entry = (header.identity(), outcome);
        if !material.settled.contains(&entry) {
            material.settled.push(entry);
        }
        if matches!(outcome, AdvanceOutcome::Superseded { .. }) {
            material.headers.retain(|stored| stored.identity() != header.identity());
        }
        Ok(())
    }
}

#[async_trait]
impl FamilyMaterialRead for Region {
    async fn read_registration(&self, _: &str) -> Result<Vec<u8>> { unreachable!() }

    fn region(&self) -> &str { self.name }

    async fn read_header(&self, family: &FamilyAddress, head: HeadIdentity) -> Result<Vec<u8>> {
        self.opened.fetch_add(1, SeqCst);
        if self.unavailable.load(SeqCst) {
            return Err(Anomaly::from_code(KEY_HOME, "Unavailable region"));
        }
        let return_other_header = self.return_other_header.load(SeqCst);
        self.material.lock().headers.iter()
            .find(|header| return_other_header || (header.family() == family && header.identity() == head))
            .map(FamilyHeader::encode)
            .ok_or_else(|| Anomaly::from_code(KEY_HOME, "Unknown family head"))
    }
}

fn region(name: &'static str) -> Arc<Region> {
    Arc::new(Region {
        name,
        material: Mutex::default(),
        unavailable: AtomicBool::new(false),
        return_other_header: AtomicBool::new(false),
        opened: std::sync::atomic::AtomicUsize::new(0),
    })
}

fn family_head() -> (FamilyHead, Arc<Journal>, Arc<Region>, Arc<Region>) {
    let family = FamilyAddress { domain: StorageDomain::new("test").unwrap(), founder: Uuid::from_u128(42) };
    let journal = Arc::new(Journal {
        family: family.clone(),
        entries: Mutex::default(),
        unavailable: AtomicBool::new(false),
        lose_reply: AtomicBool::new(false),
    });
    let serving = region("serving");
    let recovery = region("recovery");
    let home = FamilyHead::new(family, journal.clone(), serving.clone(), recovery.clone()).unwrap();
    (home, journal, serving, recovery)
}

#[test]
fn regional_placements_compare_the_entire_name() {
    let (home, journal, _, _) = family_head();
    assert!(FamilyHead::new(home.family.clone(), journal.clone(), region("west"), region("west")).is_err());
    assert!(FamilyHead::new(home.family.clone(), journal.clone(), region("west"), region("west-2")).is_ok());
    assert!(FamilyHead::new(home.family, journal, region("west-1"), region("west-2")).is_ok());
}

fn successor(home: &FamilyHead, previous: Option<HeadIdentity>, operation: u8) -> FamilyHeader {
    FamilyHeader::successor(home.family.clone(), previous, [operation; 32], [9; 32]).unwrap()
}

struct EraseMaterial;

/// Counts the units of each standing erase as closed, but not for the group whose own erase it is.
struct ClosesErasedUnits {
    applied: HeadIdentity,
}

#[async_trait]
impl SealMaterial for EraseMaterial {
    async fn open_target(&self, head: &FamilyHeader, _: &AppendGroup, _: Option<&StandingErase>) -> std::result::Result<TargetEvidence, SealRefusal> {
        let operation = head.operation();
        Ok(TargetEvidence {
            retired_through: (operation == [4; 32]).then_some(Timestamp(200)),
            witnessed_lower: (operation != [5; 32]).then_some(Timestamp(100)),
            closure: if operation == [2; 32] { TargetClosure::Closed } else { TargetClosure::Open },
        })
    }

    async fn prepare_sources(
        &self, head: &FamilyHeader, _: &AppendGroup, _: &BTreeSet<SourceIssuance>, _: Option<&StandingErase>,
    ) -> std::result::Result<[u8; 32], SealRefusal> {
        if head.operation() == [3; 32] { return Err(SealRefusal::SourceUnproven); }
        Ok([7; 32])
    }
}

impl ClosesErasedUnits {
    fn own(&self, standing: Option<&StandingErase>) -> bool { standing.is_some_and(|erase| erase.applied == self.applied) }
}

#[async_trait]
impl SealMaterial for ClosesErasedUnits {
    async fn open_target(
        &self, _: &FamilyHeader, _: &AppendGroup, standing: Option<&StandingErase>,
    ) -> std::result::Result<TargetEvidence, SealRefusal> {
        Ok(TargetEvidence {
            retired_through: None, witnessed_lower: Some(Timestamp(100)),
            closure: if self.own(standing) { TargetClosure::Open } else { TargetClosure::Closed },
        })
    }

    async fn prepare_sources(
        &self, _: &FamilyHeader, _: &AppendGroup, _: &BTreeSet<SourceIssuance>, standing: Option<&StandingErase>,
    ) -> std::result::Result<[u8; 32], SealRefusal> {
        if self.own(standing) { Ok([8; 32]) } else { Err(SealRefusal::SourceUnproven) }
    }
}

fn erase_group() -> AppendGroup {
    let database = DatabaseId([4; 16]);
    AppendGroup {
        database, log: LogId::of(database), tenure: WriterEpoch(10), first: Lsn(20), end_exclusive: Lsn(23),
        admit_before: Timestamp(200), effect: [42; 32], units: BTreeSet::from([KeyId([50; 32])]),
    }
}

fn source_issuance() -> SourceIssuance {
    let database = DatabaseId([5; 16]);
    SourceIssuance {
        database, log: LogId::of(database), position: Version(11), effect: [80; 32], proof: [81; 32],
        unit: KeyId([50; 32]),
    }
}

fn erase_heads() -> (FamilyHeads, Arc<Journal>, Arc<RegionalFamilyMaterial>) {
    let (_, journal, _, _) = family_head();
    let material = |region: &str| Arc::new(RegionalFamilyMaterial::new(
        RegionalMedium::new(region.to_owned(), Arc::new(rtdb_keys::register_media::RegisterMedia::memory(region))).unwrap(),
    ));
    let recovery = material("recovery");
    let heads = FamilyHeads::new(journal.clone(), material("serving"), recovery.clone()).unwrap();
    (heads, journal, recovery)
}

#[tokio::test]
async fn erase_seal_admission_uses_the_quorum_selected_closure() {
    assert!(EraseActivation::require().is_err());
    let active = activation_for_test();
    let (heads, journal, _) = erase_heads();
    let family = &journal.family;
    let (_, start) = heads.founded(family).await.unwrap();
    let group = erase_group();
    let result = heads.prepare_erase_seal(&active, family, &EraseMaterial, group.clone(), BTreeSet::new(), None)
        .await.unwrap();
    let SealPreparation::Sealed(seal) = result else { panic!("ordinary group needs only a head read") };
    assert_eq!(seal.family(), family);
    assert_eq!(seal.group(), &group);
    assert_eq!(seal.point(), SealPoint::Target { observed: start.identity() });
    assert_eq!(journal.entries.lock().len(), 1);

    heads.advance(family, [2; 32], vec![], vec![]).await.unwrap();
    assert!(matches!(
        heads.prepare_erase_seal(&active, family, &EraseMaterial, group.clone(), BTreeSet::new(), None).await,
        Err(SealRefusal::Closed)
    ));
    journal.unavailable.store(true, SeqCst);
    assert!(matches!(
        heads.prepare_erase_seal(&active, family, &EraseMaterial, group, BTreeSet::new(), None).await,
        Err(SealRefusal::AuthorityUnavailable(_))
    ));
}

#[tokio::test]
async fn erase_seal_rejects_expiry_at_the_committed_retirement_floor() {
    let active = activation_for_test();
    let (heads, journal, _) = erase_heads();
    let family = &journal.family;
    heads.advance(family, [4; 32], vec![], vec![]).await.unwrap();
    let group = erase_group();
    let sources = BTreeSet::from([source_issuance()]);
    assert!(matches!(
        heads.prepare_erase_seal(&active, family, &EraseMaterial, group.clone(), BTreeSet::new(), None).await,
        Err(SealRefusal::Expired)
    ));
    assert!(matches!(
        heads.prepare_erase_seal(&active, family, &EraseMaterial, group.clone(), sources, None).await,
        Err(SealRefusal::Expired)
    ));
    let live = AppendGroup { admit_before: Timestamp(201), ..group };
    assert!(matches!(
        heads.prepare_erase_seal(&active, family, &EraseMaterial, live.clone(), BTreeSet::new(), None).await,
        Ok(SealPreparation::Sealed(_))
    ));
    heads.advance(family, [5; 32], vec![], vec![]).await.unwrap();
    assert!(matches!(
        heads.prepare_erase_seal(&active, family, &EraseMaterial, live, BTreeSet::new(), None).await,
        Err(SealRefusal::AuthorityUnavailable(_))
    ));
    assert_eq!(journal.entries.lock().len(), 3);
}

#[tokio::test]
async fn source_seal_recovers_the_exact_registration_after_a_lost_reply_and_later_close() {
    let active = activation_for_test();
    let (heads, journal, _) = erase_heads();
    let family = &journal.family;
    let (home, start) = heads.founded(family).await.unwrap();
    let group = erase_group();
    let source = source_issuance();
    let result = heads.prepare_erase_seal(&active, family, &EraseMaterial, group.clone(), BTreeSet::from([source.clone()]), None)
        .await.unwrap();
    let SealPreparation::Commit(prepared) = result else { panic!("source registration must precede sealing") };
    assert_eq!(home.read().await.unwrap(), start);

    let changed = SourceIssuance { proof: [82; 32], ..source };
    let result = heads.prepare_erase_seal(&active, family, &EraseMaterial, group.clone(), BTreeSet::from([changed]), None)
        .await.unwrap();
    let SealPreparation::Commit(other) = result else { panic!("expected a distinct registration") };
    assert_ne!(other.header().identity(), prepared.header().identity());

    journal.lose_reply.store(true, SeqCst);
    assert!(matches!(heads.commit_erase_seal(&active, &prepared).await, Err(SealRefusal::AuthorityUnavailable(_))));
    journal.unavailable.store(false, SeqCst);
    let identity = prepared.header().identity();
    let committed = home.read().await.unwrap();
    assert_eq!(heads.committed_state(&committed).await.unwrap().source_registration(), Some([7; 32]));
    heads.advance(family, [2; 32], vec![], vec![]).await.unwrap();
    let seal = heads.commit_erase_seal(&active, &prepared).await.unwrap();
    assert_eq!(seal.group(), &group);
    assert_eq!(seal.point(), SealPoint::Committed { predecessor: start.identity(), committed: identity });
    assert!(matches!(
        heads.commit_erase_seal(&active, &other).await,
        Err(SealRefusal::HeadMoved { winner }) if winner == identity
    ));
}

#[tokio::test]
async fn earlier_source_disposal_supersedes_a_preparation_and_blocks_a_fresh_seal() {
    let active = activation_for_test();
    let (heads, journal, _) = erase_heads();
    let family = &journal.family;
    let group = erase_group();
    let sources = BTreeSet::from([source_issuance()]);
    let result = heads.prepare_erase_seal(&active, family, &EraseMaterial, group.clone(), sources.clone(), None)
        .await.unwrap();
    let SealPreparation::Commit(prepared) = result else { panic!("expected an uncommitted registration") };

    let AdvanceOutcome::Committed(disposal) = heads.advance(family, [3; 32], vec![], vec![]).await.unwrap()
    else { panic!("source disposal must commit") };
    assert!(matches!(
        heads.commit_erase_seal(&active, &prepared).await,
        Err(SealRefusal::HeadMoved { winner }) if winner == disposal
    ));
    assert!(matches!(
        heads.prepare_erase_seal(&active, family, &EraseMaterial, group, sources, None).await,
        Err(SealRefusal::SourceUnproven)
    ));
    assert_eq!(journal.entries.lock().len(), 2);
}

#[tokio::test]
async fn family_erase_seal_commits_the_issuer_position_and_recovers_the_original_winner() {
    let active = activation_for_test();
    let (heads, journal, recovery) = erase_heads();
    let family = &journal.family;
    let (home, start) = heads.founded(family).await.unwrap();
    let group = erase_group();
    let issuer = group.database.uuid();
    let effect = FamilyEraseEffect { t_e: Timestamp(120), erase_by: Timestamp(180), inflight_micros: 10, units: [[50; 32]].into() };
    let erase = || FamilyErase { position: Version(31), effect: effect.clone() };
    let sources = BTreeSet::from([source_issuance()]);
    let result = heads.prepare_erase_seal(&active, family, &EraseMaterial, group.clone(), sources.clone(), Some(erase()))
        .await.unwrap();
    let SealPreparation::Commit(prepared) = result else { panic!("the family closure has to commit") };
    assert_eq!(home.read().await.unwrap(), start);

    journal.lose_reply.store(true, SeqCst);
    assert!(matches!(heads.commit_erase_seal(&active, &prepared).await, Err(SealRefusal::AuthorityUnavailable(_))));
    journal.unavailable.store(false, SeqCst);
    let committed = home.read().await.unwrap();
    let state = heads.committed_state(&committed).await.unwrap();
    let mark = state.issuer_marks()[0];
    assert_eq!((mark.issuer, mark.position), (issuer, 31));
    assert_eq!(state.source_registration(), Some([7; 32]));
    assert_eq!(state.closures().len(), 1);
    let closure = &state.closures()[0];
    let replay = recovery.closure_interval(closure.link().before, mark).await.unwrap();
    assert_eq!(&replay[0].link, closure.link());
    assert_eq!(FamilyEraseEffect::decode(&replay[0].effect).unwrap(), effect);

    heads.advance(family, [2; 32], vec![], vec![]).await.unwrap();
    let expected = SealPoint::Committed { predecessor: start.identity(), committed: committed.identity() };
    assert_eq!(heads.commit_erase_seal(&active, &prepared).await.unwrap().point(), expected);
    let retry = heads.prepare_erase_seal(&active, family, &EraseMaterial, group.clone(), sources.clone(), Some(erase()))
        .await.unwrap();
    let SealPreparation::Sealed(seal) = retry else { panic!("the exact closure is already settled") };
    assert_eq!(seal.point(), expected);

    // Another erase at the position stays closed.
    let other = || FamilyErase { position: Version(31), effect: FamilyEraseEffect { erase_by: Timestamp(181), ..effect.clone() } };
    assert!(matches!(
        heads.prepare_erase_seal(&active, family, &EraseMaterial, group, sources, Some(other())).await,
        Err(SealRefusal::Closed)
    ));
    assert_eq!(journal.entries.lock().len(), 3);
}

/// A writer that lost its place builds the group again at other log positions. Its erase stands, so only the new group and
/// its sources are judged, and the erase's own closure does not refuse them.
#[tokio::test]
async fn a_rebuilt_group_is_sealed_over_its_own_standing_erase() {
    let active = activation_for_test();
    let (heads, journal, _) = erase_heads();
    let family = &journal.family;
    let erase = || FamilyErase {
        position: Version(31),
        effect: FamilyEraseEffect { t_e: Timestamp(120), erase_by: Timestamp(180), inflight_micros: 10, units: [[50; 32]].into() },
    };
    let prepare = async |material: &dyn SealMaterial, group: &AppendGroup, sources: &[SourceIssuance], erase| {
        heads.prepare_erase_seal(&active, family, material, group.clone(), sources.iter().cloned().collect(), erase).await
    };
    let group = erase_group();
    let Ok(SealPreparation::Commit(prepared)) = prepare(&EraseMaterial, &group, &[], Some(erase())).await else { panic!("the erase has to commit") };
    let applied = prepared.header().identity();
    heads.commit_erase_seal(&active, &prepared).await.unwrap();

    let material = ClosesErasedUnits { applied };
    let rebuilt = AppendGroup { first: Lsn(40), end_exclusive: Lsn(43), ..group };
    let Ok(SealPreparation::Sealed(seal)) = prepare(&material, &rebuilt, &[], Some(erase())).await else { panic!("the erase stands") };
    assert_eq!((seal.group(), seal.point()), (&rebuilt, SealPoint::Target { observed: applied }));
    assert!(matches!(prepare(&material, &rebuilt, &[], None).await, Err(SealRefusal::Closed)), "a group without the erase is another one");

    let sources = [source_issuance()];
    let Ok(SealPreparation::Commit(registration)) = prepare(&material, &rebuilt, &sources, Some(erase())).await else {
        panic!("the sources of the rebuilt group are registered")
    };
    let registered = registration.header().identity();
    let seal = heads.commit_erase_seal(&active, &registration).await.unwrap();
    assert_eq!(seal.point(), SealPoint::Committed { predecessor: applied, committed: registered });
    let Ok(SealPreparation::Sealed(seal)) = prepare(&material, &rebuilt, &sources, Some(erase())).await else {
        panic!("the head holds the erase and the registration")
    };
    assert_eq!(seal.point(), SealPoint::Target { observed: registered });
    assert_eq!(journal.entries.lock().len(), 3);
}

#[tokio::test]
async fn replica_settlement_requires_the_committed_frozen_inventory_and_its_exact_buckets() {
    use std::num::NonZeroU64;
    use rtdb_recovery_proof::Generation;
    use rtdb_recovery_proof::{Bucket, CertificateBody, Object, RegionalKey};
    use crate::family_head::recovery::{
        BucketSettlement, ErasureAddress, RecoveryCustody, RegionalSettlement, ReplicaJournal, ReplicaSettlement,
        custody::RegionalCustody,
    };

    struct Shipments {
        head: HeadIdentity,
        erase: ErasureAddress,
        frozen: bool,
        late: Mutex<Option<(RegionalCustody, CertificateBody)>>,
        settled: BucketSettlement,
        second: Option<Bucket>,
    }

    #[async_trait]
    impl ReplicaJournal for Shipments {
        async fn shipments_frozen(&self, head: &FamilyHeader, erase: ErasureAddress) -> Result<bool> {
            assert_eq!(head.identity(), self.head);
            Ok(erase == self.erase && self.frozen)
        }

        async fn bucket_settlement(&self, bucket: &Bucket) -> Result<BucketSettlement> {
            let late = self.late.lock().take();
            if let Some((custody, body)) = late {
                custody.register_shipment(&body, "p/late").await?;
            }
            let mut answer = self.settled.clone();
            if self.second.as_ref() == Some(bucket) {
                answer.bucket = bucket.clone();
            }
            Ok(answer)
        }
    }

    let active = recovery::activation_for_test();
    let (_, journal, _, _) = family_head();
    let medium = |region: &str| RegionalMedium::new(region.to_owned(), Arc::new(rtdb_keys::register_media::RegisterMedia::memory(region))).unwrap();
    let east = medium("east");
    let west = medium("west");
    let custody = RegionalCustody::new(east.clone(), west.clone()).unwrap();
    let east_only = RegionalCustody::new(east.clone(), medium("west")).unwrap();
    let west_only = RegionalCustody::new(medium("east"), west.clone()).unwrap();
    let heads = FamilyHeads::new(journal.clone(), Arc::new(RegionalFamilyMaterial::new(east)),
        Arc::new(RegionalFamilyMaterial::new(west))).unwrap();
    let (home, start) = heads.founded(&journal.family).await.unwrap();
    let erase = ErasureAddress { database: DatabaseId([2; 16]), position: NonZeroU64::new(9).unwrap(), ordinal: 7 };
    let database = erase.database.uuid();
    let bucket = Bucket {
        domain: home.family.domain.as_str().to_owned(), database, founder: home.family.founder,
        class: "example".into(), epoch: NonZeroU64::MIN, start: Timestamp(10), expires_at: Timestamp(40),
        regional_keys: [("east", 1), ("west", 2)].map(|(region, number)| RegionalKey {
            region: region.into(), generation: Generation { database, number },
        }),
        escrow: Generation { database, number: 3 },
    };
    let mut shipments = Shipments {
        head: start.identity(), erase, frozen: false, second: None, late: Mutex::new(None),
        settled: BucketSettlement {
            bucket: bucket.clone(), regional: [RegionalSettlement::TombstoneAndIssuedMaterialSettled; 2],
            escrow_irreversibly_expired: true, other_issued_material_settled: true,
        },
    };
    assert_eq!(ReplicaSettlement::for_erase(&active, &home, &shipments, erase).await.unwrap(), ReplicaSettlement::Pending);
    shipments.frozen = true;
    assert_eq!(ReplicaSettlement::for_erase(&active, &home, &shipments, erase).await.unwrap(), ReplicaSettlement::Settled);
    let sibling = ErasureAddress { ordinal: 8, ..erase };
    assert_eq!(ReplicaSettlement::for_erase(&active, &home, &shipments, sibling).await.unwrap(), ReplicaSettlement::Pending);
    let mut body = CertificateBody {
        open_erase: None,
        held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
        bucket: bucket.clone(), writer_epoch: NonZeroU64::MIN, through: 7, through_version: 7,
        through_time: Timestamp(10), bucket_time: Timestamp(10),
        base: Object::describe("p/base".into(), 7, 7, b"old snapshot").unwrap(),
        suffix: vec![], certified: start.identity(),
    };
    // One retained registration in the actual pair, with no certificate.
    east_only.register_shipment(&body, "p/partial").await.unwrap();
    shipments.settled.regional[0] = RegionalSettlement::Pending;
    assert_eq!(ReplicaSettlement::for_erase(&active, &home, &shipments, erase).await.unwrap(), ReplicaSettlement::Pending);
    shipments.settled.regional[0] = RegionalSettlement::TombstoneAndIssuedMaterialSettled;
    custody.register_shipment(&body, "p/certificate").await.unwrap();
    custody.register_shipment(&body, "p/another-root").await.unwrap();
    shipments.settled.regional[1] = RegionalSettlement::Pending;
    assert_eq!(ReplicaSettlement::for_erase(&active, &home, &shipments, erase).await.unwrap(), ReplicaSettlement::Pending);
    shipments.settled.regional[1] = RegionalSettlement::TombstoneAndIssuedMaterialSettled;
    shipments.settled.bucket.escrow.number += 1;
    assert!(ReplicaSettlement::for_erase(&active, &home, &shipments, erase).await.is_err());
    shipments.settled.bucket = bucket;
    *shipments.late.lock() = Some((east_only, body.clone()));
    assert_eq!(ReplicaSettlement::for_erase(&active, &home, &shipments, erase).await.unwrap(), ReplicaSettlement::Pending);
    assert_eq!(ReplicaSettlement::for_erase(&active, &home, &shipments, erase).await.unwrap(), ReplicaSettlement::Settled);
    body.bucket.epoch = NonZeroU64::new(2).unwrap();
    body.bucket.regional_keys[0].generation.number = 4;
    body.bucket.regional_keys[1].generation.number = 5;
    body.bucket.escrow.number = 6;
    custody.register_shipment(&body, "p/independent-snapshot").await.unwrap();
    assert!(ReplicaSettlement::for_erase(&active, &home, &shipments, erase).await.is_err());
    shipments.second = Some(body.bucket.clone());
    assert_eq!(ReplicaSettlement::for_erase(&active, &home, &shipments, erase).await.unwrap(), ReplicaSettlement::Settled);
    // Even when all buckets report settlement, a conflicting partner
    // cannot disappear by claiming a different family at the same address.
    let mut foreign = body.clone();
    foreign.bucket.domain = "foreign".into();
    west_only.register_shipment(&foreign, "p/partial").await.unwrap();
    assert!(ReplicaSettlement::for_erase(&active, &home, &shipments, erase).await.is_err());
    journal.unavailable.store(true, SeqCst);
    assert!(ReplicaSettlement::for_erase(&active, &home, &shipments, erase).await.is_err());
}

#[test]
fn an_advance_reply_cannot_override_the_journal() {
    use recovery::witness::{JournalRead, after_advance, journal_read};

    assert!(matches!(journal_read::<u64>(None, 1, true), JournalRead::Pending));
    assert!(matches!(journal_read(Some((8, 3)), 4, false), JournalRead::Missing));
    assert_eq!(after_advance(Err(7), Some(42)), Ok(42));
    assert_eq!(after_advance::<u64, _>(Err(7), None), Err(Some(7)));
    assert_eq!(after_advance::<u64, u8>(Ok(()), None), Err(None));
}

#[tokio::test]
async fn incomplete_preparation_never_commits_a_family_head() {
    let (home, journal, serving, recovery) = family_head();
    let candidate = successor(&home, None, 1);
    serving.prepare(&candidate).await.unwrap();
    recovery.unavailable.store(true, SeqCst);

    assert!(home.commit(&candidate).await.is_err());
    assert_eq!(serving.material.lock().headers.as_slice(), [candidate.clone()]);
    assert!(journal.entries.lock().is_empty());
    assert!(home.read().await.is_err());

    recovery.unavailable.store(false, SeqCst);
    assert_eq!(home.commit(&candidate).await.unwrap(), AdvanceOutcome::Committed(candidate.identity()));
    assert_eq!(recovery.material.lock().headers.as_slice(), [candidate]);
}

#[tokio::test]
async fn preparation_settlement_uses_the_original_witness_winner_in_both_regions() {
    let (home, journal, serving, recovery) = family_head();
    let winner = successor(&home, None, 1);
    let loser = successor(&home, None, 2);
    serving.prepare(&loser).await.unwrap();
    recovery.prepare(&loser).await.unwrap();
    assert_eq!(home.settle_preparation(&loser).await.unwrap(), None);

    home.commit(&winner).await.unwrap();
    let tip = successor(&home, Some(winner.identity()), 3);
    home.commit(&tip).await.unwrap();
    journal.unavailable.store(true, SeqCst);
    assert!(home.settle_preparation(&loser).await.is_err());
    for region in [&serving, &recovery] {
        assert!(region.material.lock().settled.is_empty());
        assert!(region.material.lock().headers.contains(&loser));
    }

    journal.unavailable.store(false, SeqCst);
    serving.unavailable.store(true, SeqCst);
    assert!(home.settle_preparation(&loser).await.is_err());
    assert!(serving.material.lock().headers.contains(&loser));
    assert!(!recovery.material.lock().headers.contains(&loser));
    serving.unavailable.store(false, SeqCst);
    for _ in 0..2 {
        assert_eq!(
            home.settle_preparation(&loser).await.unwrap(),
            Some(AdvanceOutcome::Superseded { winner: winner.identity() }),
        );
    }
    assert_eq!(
        home.settle_preparation(&winner).await.unwrap(),
        Some(AdvanceOutcome::Committed(winner.identity())),
    );
    for region in [&serving, &recovery] {
        assert!(region.prepare(&loser).await.is_err());
        assert_eq!(region.material.lock().headers.as_slice(), [winner.clone(), tip.clone()]);
        assert_eq!(region.material.lock().settled.len(), 2);
    }
}

#[tokio::test]
async fn competing_preparations_and_lost_reply_resolve_at_the_original_revision() {
    let (home, journal, serving, recovery) = family_head();
    let winner = successor(&home, None, 1);
    let loser = successor(&home, None, 2);
    serving.prepare(&winner).await.unwrap();
    serving.prepare(&loser).await.unwrap();
    recovery.prepare(&loser).await.unwrap();
    recovery.prepare(&winner).await.unwrap();

    journal.lose_reply.store(true, SeqCst);
    assert!(home.commit(&winner).await.is_err());
    journal.unavailable.store(false, SeqCst);
    let later = successor(&home, Some(winner.identity()), 3);
    assert_eq!(home.commit(&later).await.unwrap(), AdvanceOutcome::Committed(later.identity()));

    recovery.unavailable.store(true, SeqCst);
    assert_eq!(home.commit(&winner).await.unwrap(), AdvanceOutcome::Committed(winner.identity()));
    assert_eq!(home.commit(&loser).await.unwrap(), AdvanceOutcome::Superseded { winner: winner.identity() });
    assert_eq!(home.read().await.unwrap(), later);
    assert_eq!(journal.entries.lock().len(), 2);

    journal.entries.lock()[0] = later.identity();
    assert_eq!(home.commit(&winner).await.unwrap_err().code, KEY_HOME_FAULT);
    assert_eq!(home.commit(&loser).await.unwrap_err().code, KEY_HOME_FAULT);
    assert_eq!(journal.entries.lock().len(), 2);
}

#[tokio::test]
async fn family_head_opens_only_the_quorum_selected_digest() {
    let (home, journal, serving, recovery) = family_head();
    let stale = successor(&home, None, 1);
    let current = successor(&home, Some(stale.identity()), 2);
    home.commit(&stale).await.unwrap();
    home.commit(&current).await.unwrap();

    serving.return_other_header.store(true, SeqCst);
    assert_eq!(home.read().await.unwrap(), current);
    recovery.unavailable.store(true, SeqCst);
    assert!(home.read().await.is_err());
    serving.unavailable.store(true, SeqCst);
    recovery.unavailable.store(false, SeqCst);
    assert_eq!(home.read().await.unwrap(), current);

    journal.unavailable.store(true, SeqCst);
    assert!(home.read().await.is_err());
}

#[test]
fn family_header_binds_scope_predecessor_operation_and_root() {
    let (home, _, _, _) = family_head();
    let genesis = successor(&home, None, 1);
    let head = successor(&home, Some(genesis.identity()), 2);
    let mut founder = home.family.clone();
    founder.founder = Uuid::from_u128(43);
    let mut domain = home.family.clone();
    domain.domain = StorageDomain::new("other").unwrap();
    let different_predecessor = successor(&home, None, 3);
    for different in [
        FamilyHeader::successor(founder, head.predecessor(), head.operation(), head.state_root()).unwrap(),
        FamilyHeader::successor(domain, head.predecessor(), head.operation(), head.state_root()).unwrap(),
        successor(&home, Some(different_predecessor.identity()), 2),
        successor(&home, head.predecessor(), 3),
        FamilyHeader::successor(home.family.clone(), head.predecessor(), head.operation(), [8; 32]).unwrap(),
    ] {
        assert_ne!(head.identity().digest, different.identity().digest);
    }
    for revision in [0, u64::MAX] {
        let previous = HeadIdentity { revision, digest: [0; 32] };
        assert!(FamilyHeader::successor(home.family.clone(), Some(previous), [2; 32], [9; 32]).is_err());
    }
    let previous = HeadIdentity { revision: u64::MAX - 1, digest: [7; 32] };
    let last = successor(&home, Some(previous), 2);
    assert_eq!(last.identity().revision, u64::MAX);
    let opened = FamilyHeader::open(&home.family, last.identity(), &last.encode()).unwrap();
    assert_eq!(opened.predecessor(), Some(previous));
    assert!(FamilyHeader::open(&home.family, previous, &last.encode()).is_err());
}

#[test]
fn regional_header_bytes_must_match_the_exact_witness_commitment() {
    let (home, _, _, _) = family_head();
    let genesis = successor(&home, None, 1);
    let head = successor(&home, Some(genesis.identity()), 2);
    for header in [&genesis, &head] {
        let exact = header.encode();
        let previous = header.predecessor().map_or(Vec::new(), |head| head.digest.to_vec());
        assert!(exact.ends_with(&[
            home.family.founder.as_bytes().as_slice(), &header.identity().revision.to_be_bytes(), &previous,
            &header.operation(), &header.state_root(),
        ].concat()));
        let identity = header.identity();
        assert_eq!(<[u8; 32]>::from(Sha256::digest(&exact)), identity.digest);
        assert_eq!(FamilyHeader::open(&home.family, identity, &exact).unwrap(), *header);
        assert!(FamilyHeader::open(&home.family, identity, &exact[..exact.len() - 1]).is_err());
        let mut extended = exact.clone();
        extended.push(0);
        assert!(FamilyHeader::open(&home.family, identity, &extended).is_err());
        let mut wrong_scope = home.family.clone();
        wrong_scope.founder = Uuid::from_u128(43);
        assert!(FamilyHeader::open(&wrong_scope, identity, &exact).is_err());
        for at in [0, exact.len() - 1] {
            let mut corrupted = exact.clone();
            corrupted[at] ^= 1;
            assert!(FamilyHeader::open(&home.family, identity, &corrupted).is_err());
        }
    }
    assert!(FamilyHeader::open(&home.family, head.identity(), &genesis.encode()).is_err());
    let other_genesis = successor(&home, None, 3);
    let other_parent = successor(&home, Some(other_genesis.identity()), 2);
    assert!(FamilyHeader::open(&home.family, head.identity(), &other_parent.encode()).is_err());
}

#[tokio::test]
async fn recovery_chain_opens_the_exact_committed_revision_and_requires_fresh_quorum() {
    let (home, journal, serving, recovery) = family_head();
    let base = successor(&home, None, 1);
    home.commit(&base).await.unwrap();
    let live = successor(&home, Some(base.identity()), 2);
    home.commit(&live).await.unwrap();
    serving.unavailable.store(true, SeqCst);
    let uncommitted = successor(&home, None, 9);
    let regional = recovery::RegionalFamilyRead::new(home.family.clone(), journal.clone(), recovery);
    let chain = regional.recovery_chain(base.identity()).await.unwrap();
    assert_eq!(chain, [base.clone(), live]);
    assert_eq!(serving.opened.load(SeqCst), 0);
    assert!(regional.recovery_chain(uncommitted.identity()).await.is_err());
    journal.unavailable.store(true, SeqCst);
    assert!(regional.recovery_chain(base.identity()).await.is_err());
}
