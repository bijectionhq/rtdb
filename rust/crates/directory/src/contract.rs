//! The `Directory` contract suite: every backend runs it.

use std::collections::BTreeMap;
use std::sync::Arc;

use rtdb_types::JournalEndpoint;

use crate::{claim, now_ms, park, Cas, DecommissionCertificate, LogkeeperDecommission, DeploymentRecord, Directory, Lifecycle, ReplaceOutcome, MemberId, MemberRecord, MemberRole, MemberState};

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
