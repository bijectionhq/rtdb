//! The `Directory` contract suite: every backend runs it.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::{claim, now_ms, park, Cas, DeploymentRecord, Directory, Lifecycle, ReplaceOutcome, MemberId, MemberRecord, MemberRole, MemberState};

#[cfg(test)]
pub(crate) async fn replacement_admission(directory: &dyn Directory) {
    let first = DeploymentRecord::new("occupied", "acme", 0);
    let first = directory.create_deployment(first).await.unwrap();
    let mut vacant = DeploymentRecord::new("vacated", "acme", 0);
    vacant.lifecycle = Lifecycle::Deleted;
    vacant = directory.create_deployment(vacant).await.unwrap();

    let mut next = vacant.clone();
    next.lifecycle = Lifecycle::Restoring;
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
    let created = directory.create_deployment(DeploymentRecord::new(&name, "acme", 0)).await.expect("create");
    assert_eq!(created.version, 1, "a new deployment starts at version 1");
    assert!(directory.create_deployment(DeploymentRecord::new(&name, "acme", 0)).await.is_err(), "names are unique");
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

    let mut different_attempt = applied.clone();
    different_attempt.install_attempt = Some(std::num::NonZeroU64::MIN);
    let refused = directory.replace_deployment(different_attempt, applied.version).await.refused().unwrap();
    assert_eq!(refused.code, "rtdb.directory/install-attempt");

    let reserved = super::OCCUPANCY_KEY;
    let fake = DeploymentRecord::new(reserved, &applied.org, 0);
    assert_eq!(directory.create_deployment(fake).await.unwrap_err().code, "rtdb.directory/name");
    assert!(directory.deployment_by_name(reserved).await.unwrap().is_none());
    let mut deleting = applied.clone();
    deleting.lifecycle = Lifecycle::Deleting;
    deleting.holder = None;
    deleting.epoch += 1;
    let deleting = directory.replace_deployment(deleting, applied.version).await.applied().unwrap();
    assert!(directory.deployments_held_by(&holder).await.unwrap().is_empty());
    let member = MemberRecord { assigned_writer: None, id: MemberId(format!("member-{suffix}")), role: MemberRole::Node, address: "127.0.0.1:1".into(), control_address: Some("127.0.0.1:2".into()),
        availability_zone: "a".into(), engine_version: "0".into(), lease_expires_at_ms: 10, state: MemberState::Joining, drain_target_engine: None, pool: Default::default(), storage_namespaces: None, version: 0 };
    let registered = directory.register_member(member.clone()).await.unwrap();
    assert_eq!(registered.version, 1);
    assert!(directory.register_member(member).await.is_err(), "member ids are unique");
    let mut renewed = registered.clone();
    renewed.lease_expires_at_ms = 20;
    renewed.state = MemberState::Eligible;
    let renewed = directory.replace_member(renewed, registered.version).await.unwrap().applied().expect("lease renewal applies");
    assert!(matches!(directory.replace_member(renewed.clone(), registered.version).await.unwrap(), Cas::Conflict(Some(_))));
    assert_eq!(directory.member(&renewed.id).await.unwrap().as_ref(), Some(&renewed));
    assert!(directory.members().await.unwrap().iter().any(|member| member.id == renewed.id));

    let missing = DeploymentRecord::new(format!("missing-{suffix}"), "acme", 0);
    assert!(matches!(directory.replace_deployment(missing, 1).await, ReplaceOutcome::Conflict(None)), "replacing an absent record conflicts");
}
