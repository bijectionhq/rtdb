//! The `Directory` contract suite: every backend runs it.

use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_types::JournalEndpoint;

use crate::{claim, now_ms, park, Cas, DecommissionCertificate, LogkeeperDecommission, DeploymentRecord, Directory, DisposalReceipt, ForkPreparation, Lifecycle, ReplaceOutcome, ServingInventory, LineageChange, LineageRetirement, MemberId, MemberRecord, MemberRole, MemberState};

#[cfg(test)]
pub(crate) async fn replacement_admission(directory: &dyn Directory) {
    let first = DeploymentRecord::new("occupied", "acme", vec![], 0);
    let first = directory.create_deployment(first).await.unwrap();
    let mut vacant = DeploymentRecord::new("vacated", "acme", vec![], 0);
    vacant.lifecycle = Lifecycle::Deleted;
    vacant = directory.create_deployment(vacant).await.unwrap();

    let mut next = vacant.clone();
    next.lifecycle = Lifecycle::Moving;
    let full = directory.admit_replacement(next.clone(), vacant.version, 1).await.refused().unwrap();
    assert_eq!(full.code, "rtdb.multi/cell-full");
    assert_eq!(directory.deployment(&vacant.id).await.unwrap(), Some(vacant.clone()));
    let mut first_deleted = first.clone();
    first_deleted.lifecycle = Lifecycle::Deleted;
    directory.replace_deployment(first_deleted, first.version).await.applied().unwrap();
    let admitted = directory.admit_replacement(next.clone(), vacant.version, 1).await.applied().unwrap();
    assert_eq!(directory.deployment_occupancy().await.unwrap(), 1);
    assert_eq!(directory.admit_replacement(next, vacant.version, 1).await.into_cas().unwrap(), Cas::Conflict(Some(admitted)));
}

/// Panics on the first violation.
/// Uses fresh ids and names, so it can run against a shared, non-empty directory.
pub async fn run(directory: &dyn Directory) {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let name = format!("contract-{suffix}");
    let created = directory.create_deployment(DeploymentRecord::new(&name, "acme", vec![], 0)).await.expect("create");
    assert_eq!(created.version, 1, "a new deployment starts at version 1");
    assert!(directory.create_deployment(DeploymentRecord::new(&name, "acme", vec![], 0)).await.is_err(), "names are unique");
    let installed = DeploymentRecord::new(format!("{name}-installed"), "acme", vec![], 0);
    let id = installed.id.parse().unwrap();
    directory.reserve_installed_journal(id).await.unwrap();
    directory.reserve_installed_journal(id).await.unwrap();
    assert_eq!(directory.create_deployment(installed.clone()).await.unwrap_err().code, "rtdb.directory/exists");
    assert!(matches!(directory.replace_deployment(installed.clone(), 1).await, ReplaceOutcome::Conflict(None)));
    assert!(directory.deployment(&installed.id).await.unwrap().is_none());
    assert!(directory.deployment_by_name(&installed.name).await.unwrap().is_none());
    assert!(directory.deployments().await.unwrap().iter().all(|record| record.id != installed.id));
    assert_eq!(directory.reserve_installed_journal(created.id.parse().unwrap()).await.unwrap_err().code, "rtdb.directory/exists");

    assert_eq!(directory.deployment(&created.id).await.unwrap().as_ref(), Some(&created));
    assert_eq!(directory.deployment_by_name(&name).await.unwrap().as_ref(), Some(&created));
    assert!(directory.deployments().await.unwrap().iter().any(|record| record.id == created.id));

    let holder = MemberId(format!("m-{suffix}"));
    let mut claimed = created.clone();
    claimed.epoch = 1;
    claimed.holder = Some(holder.clone());
    let applied = directory.replace_deployment(claimed.clone(), created.version).await.applied().expect("a replace at the current version applies");
    assert_eq!(applied.version, created.version + 1);
    match directory.replace_deployment(claimed.clone(), created.version).await {
        ReplaceOutcome::Conflict(Some(current)) => assert_eq!(current, applied, "a stale replace sees the current record"),
        other => panic!("a stale replace must conflict: {other:?}"),
    }
    assert!(directory.deployments_held_by(&holder).await.unwrap().iter().any(|record| record.id == created.id));
    let mut renamed = applied.clone();
    renamed.name = format!("{name}-renamed");
    assert!(matches!(directory.replace_deployment(renamed, applied.version).await, ReplaceOutcome::Refused(_)), "a deployment's name never changes");

    local_retirement(directory, &applied).await;
    exact_retirement(directory, &applied, false).await;
    exact_retirement(directory, &applied, true).await;
    let applied = directory.deployment(&applied.id).await.unwrap().unwrap();

    let reserved = format!("{}{id}", super::REFERENCE_REVISION_PREFIX, id = applied.lineage);
    let fake = DeploymentRecord::new(&reserved, &applied.org, vec![], 0);
    assert_eq!(directory.create_deployment(fake).await.unwrap_err().code, "rtdb.directory/name");
    assert!(directory.deployment_by_name(&reserved).await.unwrap().is_none());
    let mut deleting = applied.clone();
    deleting.lifecycle = Lifecycle::Deleting;
    deleting.holder = None;
    deleting.epoch += 1;
    let deleting = directory.replace_deployment(deleting, applied.version).await.applied().unwrap();
    assert!(directory.deployments_held_by(&holder).await.unwrap().is_empty());
    let lineage = &deleting.lineage;
    let previous_generation = directory.lineage_state(lineage).await.unwrap().open_generation().unwrap();
    let permit = directory.begin_reference_disposal(&deleting.id, deleting.version).await.unwrap();
    assert_eq!(directory.begin_reference_disposal(&deleting.id, deleting.version).await.unwrap(), permit);
    assert_eq!(directory.lineage_state(lineage).await.unwrap().open_generation(), None);
    let preparation = ForkPreparation { token: uuid::Uuid::new_v4(), generation: previous_generation + 1 };
    let prepare = LineageChange::PrepareHostedFork { preparation, task: None };
    assert_eq!(directory.change_lineage(lineage, prepare.clone()).await.unwrap_err().code, "rtdb.directory/lineage-changed");

    let mut settled = deleting.clone();
    settled.lifecycle = Lifecycle::Deleted;
    assert!(directory.settle_reference_disposal(&permit, settled.clone(), deleting.version).await.is_err());
    assert_eq!(directory.lineage_state(lineage).await.unwrap().open_generation(), None);
    settled.disposal = Some(Box::new(DisposalReceipt {
        deployment: deleting.id.clone(), incarnation: deleting.incarnation, epoch: deleting.epoch,
        journals: Default::default(), journals_retired_at_ms: 0, key_withdrawn_at_ms: 0,
        serving_prefix_observed_empty_at_ms: 0, serving_inventory: ServingInventory::LocalDirectory,
    }));
    directory.settle_reference_disposal(&permit, settled, deleting.version).await.unwrap().applied().unwrap();
    assert_eq!(directory.lineage_state(lineage).await.unwrap().open_generation(), Some(previous_generation + 1));
    directory.change_lineage(lineage, prepare).await.unwrap();
    directory.change_lineage(lineage, LineageChange::ReleaseFork { preparation }).await.unwrap();

    let member = MemberRecord { id: MemberId(format!("member-{suffix}")), role: MemberRole::Node, address: "127.0.0.1:1".into(), control_address: Some("127.0.0.1:2".into()),
        availability_zone: "a".into(), engine_version: "0".into(), lease_expires_at_ms: 10, state: MemberState::Joining, drain_target_engine: None, pool: Default::default(), storage_namespaces: None, decommission: None, eligibility_epoch: 0, version: 0 };
    let registered = directory.register_member(member.clone()).await.unwrap();
    assert_eq!(registered.version, 1);
    assert!(directory.register_member(member).await.is_err(), "member ids are unique");
    let mut renewed = registered.clone();
    renewed.lease_expires_at_ms = 20;
    renewed.state = MemberState::Eligible;
    let unnumbered = directory.replace_member(renewed.clone(), registered.version).await.unwrap_err();
    assert_eq!(unnumbered.code, "rtdb.directory/eligibility-epoch", "a state change moves the eligibility epoch on");
    renewed.follow(&registered);
    assert_eq!(renewed.eligibility_epoch, registered.eligibility_epoch + 1);
    let renewed = directory.replace_member(renewed, registered.version).await.unwrap().applied().expect("lease renewal applies");
    assert!(matches!(directory.replace_member(renewed.clone(), registered.version).await.unwrap(), Cas::Conflict(Some(_))));
    assert_eq!(directory.member(&renewed.id).await.unwrap().as_ref(), Some(&renewed));
    assert!(directory.members().await.unwrap().iter().any(|member| member.id == renewed.id));

    let missing = DeploymentRecord::new(format!("missing-{suffix}"), "acme", vec![], 0);
    assert!(matches!(directory.replace_deployment(missing, 1).await, ReplaceOutcome::Conflict(None)), "replacing an absent record conflicts");

    journal_references_are_fenced(directory, &suffix).await;
}

/// `JournalReferenceRequiresCurrentEligibility`: once a logkeeper is certified for decommission, no deployment write newly names it.
async fn journal_references_are_fenced(directory: &dyn Directory, suffix: &str) {
    let journal = MemberRecord { id: MemberId::fresh(), role: MemberRole::Logkeeper, address: format!("journal-{suffix}:7000"), control_address: None,
        availability_zone: "a".into(), engine_version: "0".into(), lease_expires_at_ms: i64::MAX, state: MemberState::Draining, drain_target_engine: None,
        pool: Default::default(), storage_namespaces: None, decommission: None, eligibility_epoch: 0, version: 0 };
    let journal = directory.register_member(journal).await.unwrap();
    let endpoint = JournalEndpoint { address: journal.address.clone(), journal: journal.id.0.clone() };
    let named = directory.create_deployment(DeploymentRecord::new(format!("fenced-{suffix}"), "acme", vec![journal.id.clone()], 0)).await
        .expect("a draining journal that is not certified still accepts references");
    let unnamed = directory.create_deployment(DeploymentRecord::new(format!("unfenced-{suffix}"), "acme", vec![], 0)).await.unwrap();

    let mut certified = journal.clone();
    certified.decommission = Some(LogkeeperDecommission::Certified(DecommissionCertificate {
        journal: journal.id.clone(), address: journal.address.clone(), deployments_sha256: [0; 32], deployments_checked: 0, certified_at_ms: 1,
    }));
    certified.follow(&journal);
    directory.replace_member(certified, journal.version).await.unwrap().applied().expect("certification applies");

    let refused = directory.create_deployment(DeploymentRecord::new(format!("late-{suffix}"), "acme", vec![journal.id.clone()], 0)).await.unwrap_err();
    assert_eq!(refused.code, "rtdb.directory/journal-retiring", "a new record cannot name a certified journal");
    let mut gaining = unnamed.clone();
    gaining.replica_journals.insert(JournalEndpoint { address: "rerouted:7000".into(), journal: journal.id.0.clone() });
    let refused = directory.replace_deployment(gaining, unnamed.version).await.refused().expect("retiring journal is definitely refused");
    assert_eq!(refused.code, "rtdb.directory/journal-retiring", "a record cannot gain a certified journal under a new route");

    let mut reused_route = unnamed.clone();
    reused_route.replica_journals.insert(JournalEndpoint { address: journal.address.clone(), journal: MemberId::fresh().0 });
    directory.replace_deployment(reused_route, unnamed.version).await.applied().expect("address reuse does not name the previous journal");

    let mut kept = named.clone();
    kept.read_width += 1;
    kept.replica_journals.insert(endpoint);
    directory.replace_deployment(kept, named.version).await.applied().expect("a record that already names the journal may still change");
}

async fn local_retirement(directory: &dyn Directory, parent: &DeploymentRecord) {
    let lineage = &parent.lineage;
    let local_volume = [3; 32];
    let initial = directory.lineage_state(lineage).await.unwrap();
    let generation = initial.retirement_generation();
    let preparation = ForkPreparation { token: uuid::Uuid::new_v4(), generation };
    let prepare = LineageChange::PrepareFork { preparation, local_volume };
    let retirement = LineageRetirement { token: uuid::Uuid::new_v4(), source: parent.storage_prefix(), work: crate::RetirementWork::Local { local_volume } };
    let reserve = LineageChange::ReserveRetirement {
        retirement: retirement.clone(), observed_references: initial.reference_revision(), generation,
    };
    directory.change_lineage(lineage, prepare.clone()).await.unwrap();
    assert_eq!(directory.change_lineage(lineage, reserve.clone()).await.unwrap_err().code, "rtdb.directory/lineage-changed");

    let released = directory.change_lineage(lineage, LineageChange::ReleaseFork { preparation }).await.unwrap();
    assert!(released.local_preparations(local_volume).next().is_none());
    directory.change_lineage(lineage, reserve).await.unwrap();
    let current = ForkPreparation { token: uuid::Uuid::new_v4(), generation: generation + 1 };
    let next_prepare = LineageChange::PrepareFork { preparation: current, local_volume };
    assert_eq!(directory.change_lineage(lineage, next_prepare.clone()).await.unwrap_err().code, "rtdb.directory/lineage-changed");
    directory.change_lineage(lineage, LineageChange::SettleRetirement { retirement }).await.unwrap();
    assert_eq!(directory.change_lineage(lineage, prepare).await.unwrap_err().code, "rtdb.directory/lineage-changed");
    directory.change_lineage(lineage, next_prepare).await.unwrap();
    directory.change_lineage(lineage, LineageChange::ReleaseFork { preparation: current }).await.unwrap();
}

async fn exact_retirement(directory: &dyn Directory, parent: &DeploymentRecord, tombstones: bool) {
    use rtdb_types::{PhysicalObjectVersion, S3ObjectNamespace, S3TombstoneCondition, S3TombstoneTarget};

    let lineage = &parent.lineage;
    let state = directory.lineage_state(lineage).await.unwrap();
    let scope = parent.storage_prefix();
    let target = format!("{scope}/v06/payload");
    let release = format!("{scope}/v06/~garbage/release");
    let namespace = S3ObjectNamespace { bucket: "cell".into(), endpoint: None, region: None };
    let physical_key = |logical: &str| format!("cell/{}", logical.replace('~', "%7E"));
    let version = |key: &str, version: &str| PhysicalObjectVersion {
        namespace: namespace.clone(), key: physical_key(key), version: version.to_owned(),
    };
    let tombstone = |key: &str, tag: &str| S3TombstoneTarget {
        namespace: namespace.clone(), key: physical_key(key), condition: S3TombstoneCondition::Matches(tag.to_owned()),
    };
    let work = if tombstones {
        crate::RetirementWork::Tombstones {
            deployment: parent.id.clone(), target: target.clone(), release: release.clone(),
            data_tombstone: tombstone(&target, "\"original\""), release_tombstone: tombstone(&release, "\"record\""),
            unit: None,
            packed_slots: None,
        }
    } else {
        crate::RetirementWork::S3 {
            deployment: parent.id.clone(), target: target.clone(), release: release.clone(),
            version: version(&target, "original"), release_version: version(&release, "record"),
            unit: None,
            packed_slots: None,
        }
    };
    let retirement = LineageRetirement { token: uuid::Uuid::new_v4(), source: scope, work };
    let reserve = LineageChange::ReserveRetirement {
        retirement: retirement.clone(), observed_references: state.reference_revision(), generation: state.retirement_generation(),
    };
    let reserved = directory.change_lineage(lineage, reserve).await.unwrap();
    let settle = LineageChange::SettleRetirement { retirement: retirement.clone() };
    assert_eq!(directory.change_lineage(lineage, settle.clone()).await.unwrap_err().code, "rtdb.directory/lineage-changed");
    let attempted = ForkPreparation { token: uuid::Uuid::new_v4(), generation: reserved.retirement_generation() };
    assert_eq!(directory.change_lineage(lineage, LineageChange::PrepareHostedFork { preparation: attempted, task: None }).await.unwrap_err().code,
        "rtdb.directory/lineage-changed");

    let owner = directory.deployment(&parent.id).await.unwrap().unwrap();
    assert!(directory.authorize_owned_retirement(&owner.id, owner.version, retirement.clone()).await.is_err());
    let mut partial = owner.clone();
    partial.storage_regions.insert(retirement.token, crate::StorageRegion::ExactRetirement { object: target.clone(), release: None });
    let partial = directory.replace_deployment(partial, owner.version).await.applied().unwrap();
    assert!(directory.authorize_owned_retirement(&owner.id, partial.version, retirement.clone()).await.is_err());
    let mut fenced = partial.clone();
    fenced.storage_regions.insert(retirement.token, crate::StorageRegion::ExactRetirement { object: target, release: Some(release) });
    let fenced = directory.replace_deployment(fenced, partial.version).await.applied().unwrap();
    assert!(directory.authorize_owned_retirement(&owner.id, partial.version, retirement.clone()).await.is_err());
    assert!(!directory.lineage_state(lineage).await.unwrap().exact_erasure_authorized());
    assert!(directory.settle_owned_version(&owner.id, fenced.version, retirement.clone()).await.is_err());

    let current = directory.authorize_owned_retirement(&owner.id, fenced.version, retirement.clone()).await.unwrap();
    assert!(current.exact_erasure_authorized());
    assert_eq!(current.retirement(), Some(&retirement));
    assert_eq!(directory.authorize_owned_retirement(&owner.id, fenced.version, retirement.clone()).await.unwrap(), current);
    assert_eq!(directory.change_lineage(lineage, LineageChange::AbandonExactRetirement { retirement: retirement.clone() }).await.unwrap_err().code,
        "rtdb.directory/lineage-changed");
    assert!(directory.change_lineage(lineage, settle).await.is_err());
    if tombstones {
        let target = format!("{}/v06/payload", retirement.source);
        let change = |key: &str, upload: &str| LineageChange::AdmitTombstoneUpload {
            retirement: retirement.token, key: key.to_owned(), upload: upload.to_owned(),
        };
        assert!(directory.change_lineage(lineage, change("outside", "one")).await.is_err());
        let uploaded = directory.change_lineage(lineage, change(&target, "one")).await.unwrap();
        assert_eq!(uploaded.tombstone_upload(retirement.token, &target).unwrap(), Some("one"));
        assert_eq!(directory.change_lineage(lineage, change(&target, "one")).await.unwrap(), uploaded);
        assert!(directory.change_lineage(lineage, change(&target, "two")).await.is_err());
        assert!(directory.settle_owned_version(&owner.id, fenced.version, retirement.clone()).await.is_err());
        let drained = |upload: &str| LineageChange::SettleTombstoneUpload {
            retirement: retirement.token, key: target.clone(), upload: upload.to_owned(),
        };
        assert!(directory.change_lineage(lineage, drained("two")).await.is_err());
        let state = directory.change_lineage(lineage, drained("one")).await.unwrap();
        assert_eq!(state.tombstone_upload(retirement.token, &target).unwrap(), None);
    }
    let wrong = directory.settle_owned_version(&owner.id, partial.version, retirement.clone()).await.unwrap();
    assert!(matches!(wrong, Cas::Conflict(Some(_))));
    let settled = directory.settle_owned_version(&owner.id, fenced.version, retirement.clone()).await.unwrap().applied().unwrap();
    assert!(!settled.storage_regions.contains_key(&retirement.token));
    assert!(directory.lineage_state(lineage).await.unwrap().retirement().is_none());
    directory.change_lineage(lineage, LineageChange::PrepareHostedFork { preparation: attempted, task: None }).await.unwrap();
    directory.change_lineage(lineage, LineageChange::ReleaseFork { preparation: attempted }).await.unwrap();
}

/// `EveryEpochHasOneClaimant` under contention: in each round, every claimant reads the deployment and races its claim through one of `directories`, and exactly one wins.
/// The winner then parks, so the next round races for the next epoch.
/// `directories` may be distinct clients of one shared directory.
pub async fn concurrent_claims(directories: &[Arc<dyn Directory>], claimants: usize, rounds: usize) {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let admin = &directories[0];
    let lease = now_ms() + 3_600_000;
    let mut members = BTreeMap::new();
    for index in 0..claimants {
        let member = MemberRecord { id: MemberId(format!("claimant-{index}-{suffix}")), role: MemberRole::Node, address: String::new(), control_address: None,
            availability_zone: "a".into(), engine_version: "0".into(), lease_expires_at_ms: lease, state: MemberState::Eligible, drain_target_engine: None, pool: Default::default(), storage_namespaces: None, decommission: None, eligibility_epoch: 0, version: 0 };
        let registered = admin.register_member(member).await.expect("register claimant");
        members.insert(registered.id.clone(), registered);
    }
    let members = Arc::new(members);
    let id = admin.create_deployment(DeploymentRecord::new(format!("race-{suffix}"), "acme", vec![], 0)).await.expect("create").id;

    let mut last_epoch = 0;
    for round in 0..rounds {
        let mut attempts = tokio::task::JoinSet::new();
        for (index, claimant) in members.keys().cloned().enumerate() {
            let directory = directories[index % directories.len()].clone();
            let (members, id) = (members.clone(), id.clone());
            attempts.spawn(async move {
                let current = directory.deployment(&id).await.expect("read").expect("the deployment exists");
                let next = claim(&current, &claimant, &members, now_ms())?;
                directory.replace_deployment(next, current.version).await.into_cas().expect("replace").applied()
            });
        }
        let mut winners = Vec::new();
        while let Some(attempt) = attempts.join_next().await {
            winners.extend(attempt.expect("claimant task"));
        }
        assert_eq!(winners.len(), 1, "round {round}: exactly one claimant wins, not {winners:?}");
        let won = winners.pop().unwrap();
        assert!(won.epoch > last_epoch, "EpochsOnlyRise: {} after {last_epoch}", won.epoch);
        let holder = won.holder.clone().expect("a claim names its holder");
        let parked = park(&won, &holder, won.epoch).expect("the winner may park");
        last_epoch = admin.replace_deployment(parked, won.version).await.into_cas().expect("park").applied().expect("nobody else writes a held deployment").epoch;
    }
}
