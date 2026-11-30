//! The `Directory` contract suite: every backend runs it.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::{claim, now_ms, park, Cas, DeploymentRecord, Directory, Lifecycle, ReplaceOutcome, MemberId, MemberRecord, MemberRole, MemberState};

#[cfg(test)]
pub(crate) async fn installed_writer_handoff_pin(directory: &dyn Directory) {
    use crate::WriterHandoffPin;
    let pin = WriterHandoffPin {
        operation: uuid::Uuid::new_v4(), source: MemberId::fresh(), source_epoch: 1,
        target: MemberId::fresh(), target_epoch: 3, hold: [1; 16],
    };
    let target = directory.register_member(MemberRecord {
        id: pin.target.clone(), assigned_writer: None, role: MemberRole::Node,
        address: "127.0.0.1:1".into(), control_address: None, availability_zone: "local-a".into(),
        engine_version: "0".into(), lease_expires_at_ms: now_ms() + 60_000, state: MemberState::Eligible,
        drain_target_engine: None, pool: Default::default(), storage_namespaces: None, version: 0,
    }).await.unwrap();
    let created = directory.create_deployment(DeploymentRecord::new(format!("pinned-{}", pin.operation), "acme", 0)).await.unwrap();
    let mut serving = created.clone();
    serving.holder = Some(pin.target.clone());
    serving.epoch = pin.target_epoch;
    let serving = directory.replace_deployment(serving, created.version).await.applied().unwrap();
    let mut pinned = serving.clone();
    pinned.writer_handoff_pin = Some(pin.clone());
    let pinned = directory.replace_deployment(pinned, serving.version).await.applied().unwrap();

    assert!(pinned.has_current_writer_handoff_pin());
    assert!(park(&pinned, &pin.target, pin.target_epoch).is_none());
    let mut removed = pinned.clone();
    removed.writer_handoff_pin = None;
    assert_eq!(directory.replace_deployment(removed, pinned.version).await.refused().unwrap().code, "rtdb.directory/writer-handoff-pin");
    let mut dropped_holder = pinned.clone();
    dropped_holder.holder = None;
    dropped_holder.epoch += 1;
    assert_eq!(directory.replace_deployment(dropped_holder, pinned.version).await.refused().unwrap().code, "rtdb.directory/writer-handoff-pin");

    let mut replacement = pinned.clone();
    replacement.holder = Some(MemberId::fresh());
    replacement.epoch += 1;
    assert_eq!(directory.replace_deployment(replacement.clone(), pinned.version).await.refused().unwrap().code, "rtdb.directory/writer-handoff-pin");
    let mut dead = target.clone();
    dead.state = MemberState::Dead;
    directory.replace_member(dead, target.version).await.unwrap().applied().unwrap();
    let replacement = directory.replace_deployment(replacement, pinned.version).await.applied().unwrap();
    assert_eq!(replacement.writer_handoff_pin.as_ref(), Some(&pin));
    assert!(!replacement.has_current_writer_handoff_pin());
    let mut recovered = pin.clone();
    recovered.target = replacement.holder.clone().unwrap();
    recovered.target_epoch = replacement.epoch;
    let mut wrong = recovered.clone();
    wrong.hold = [2; 16];
    assert!(directory.repin_writer_handoff(&replacement.id, replacement.version, &pin, &wrong).await.refused().is_some());
    let repinned = directory.repin_writer_handoff(&replacement.id, replacement.version, &pin, &recovered).await.applied().unwrap();
    assert!(repinned.has_current_writer_handoff_pin());
    assert!(directory.clear_writer_handoff_pin(&repinned.id, repinned.version, &pin).await.refused().is_some());
    let released = directory.clear_writer_handoff_pin(&repinned.id, repinned.version, &recovered).await.applied().unwrap();
    assert_eq!(released.writer_handoff_pin, None);
    assert_eq!(released.holder, replacement.holder);
}

#[cfg(test)]
pub(crate) async fn atomic_owned_writer_claim(directory: &dyn Directory) {
    use crate::{AssignedWriter, WriterAdmission, WriterAssignment};
    use uuid::Uuid;

    let writer = WriterAssignment {
        authority: Uuid::new_v4(),
        control_connection_sha256: [1; 32],
        cell: Uuid::new_v4(),
        service_arn: "arn:aws:ecs:local:123456789012:service/cell/rtdb-node".into(),
        owner_configuration: [2; 32],
        slot: Uuid::new_v4(),
        attempt: Uuid::new_v4(),
        task_arn: format!("arn:aws:ecs:local:123456789012:task/cell/{}", Uuid::new_v4().simple()),
        zone: "local-a".into(),
    };
    let member = directory.register_member(MemberRecord {
        id: writer.member(),
        assigned_writer: Some(AssignedWriter { assignment: writer.clone(), admission: WriterAdmission::Unused }),
        role: MemberRole::Node, address: "127.0.0.1:1".into(), control_address: Some("127.0.0.1:2".into()),
        availability_zone: writer.zone.clone(), engine_version: "0".into(), lease_expires_at_ms: now_ms() + 60_000,
        state: MemberState::Eligible, drain_target_engine: None, pool: Default::default(), storage_namespaces: None, version: 0,
    }).await.unwrap();
    let proposal = |mut created: DeploymentRecord| {
        created.holder = Some(writer.member());
        created.epoch += 1;
        created
    };
    let first = directory.create_deployment(DeploymentRecord::new(format!("first-{}", writer.slot), "acme", 0)).await.unwrap();
    let second = directory.create_deployment(DeploymentRecord::new(format!("second-{}", writer.slot), "acme", 0)).await.unwrap();
    let denied = directory.claim_owned_deployment(proposal(first.clone()), first.version, &writer).await.refused().unwrap();
    assert_eq!(denied.code, "rtdb.directory/writer-claim-closed");
    let mut used = member.clone();
    used.assigned_writer.as_mut().unwrap().admission = WriterAdmission::Used;
    let used = directory.replace_member(used, member.version).await.unwrap().applied().unwrap();
    let held = directory.claim_owned_deployment(proposal(first.clone()), first.version, &writer).await.applied().unwrap();
    let mut changed = writer.clone();
    changed.owner_configuration = [3; 32];
    let denied = directory.claim_owned_deployment(proposal(second.clone()), second.version, &changed).await.refused().unwrap();
    assert_eq!(denied.code, "rtdb.directory/writer-claim-closed");
    let mut closing = used.clone();
    closing.state = MemberState::Draining;
    closing.assigned_writer.as_mut().unwrap().admission = WriterAdmission::Closing {
        operation: Uuid::new_v4(), reservation: Uuid::new_v4(), membership_revision: 20,
    };
    let closing = directory.replace_member(closing, used.version).await.unwrap().applied().unwrap();
    let denied = directory.claim_owned_deployment(proposal(second.clone()), second.version, &writer).await.refused().unwrap();
    assert_eq!(denied.code, "rtdb.directory/writer-claim-closed");
    assert!(directory.replace_member(used, closing.version).await.is_err());
    assert_eq!(directory.deployment(&held.id).await.unwrap(), Some(held));
    assert_eq!(directory.deployment(&second.id).await.unwrap(), Some(second));
}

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

#[cfg(test)]
pub async fn concurrent_claims(directories: &[Arc<dyn Directory>], claimants: usize, rounds: usize) {
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let admin = &directories[0];
    let lease = now_ms() + 3_600_000;
    let mut members = BTreeMap::new();
    for index in 0..claimants {
        let member = MemberRecord { assigned_writer: None, id: MemberId(format!("claimant-{index}-{suffix}")), role: MemberRole::Node, address: String::new(), control_address: None,
            availability_zone: "a".into(), engine_version: "0".into(), lease_expires_at_ms: lease, state: MemberState::Eligible, drain_target_engine: None, pool: Default::default(), storage_namespaces: None, version: 0 };
        let registered = admin.register_member(member).await.expect("register claimant");
        members.insert(registered.id.clone(), registered);
    }
    let members = Arc::new(members);
    let id = admin.create_deployment(DeploymentRecord::new(format!("race-{suffix}"), "acme", 0)).await.expect("create").id;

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
