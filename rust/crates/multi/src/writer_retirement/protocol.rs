use std::collections::BTreeSet;

use rtdb_directory::WriterAssignment;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{EmptyWriterSeal, WriterOwnerBinding};

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Node {
    pub task_arn: String,
    pub node: Uuid,
    pub incarnation: Uuid,
}

impl From<&WriterAssignment> for Node {
    fn from(assignment: &WriterAssignment) -> Self {
        Self {
            task_arn: assignment.task_arn.clone(),
            node: assignment.slot,
            incarnation: assignment.attempt,
        }
    }
}

impl Node {
    fn valid(&self, task_prefix: &str) -> bool {
        !self.node.is_nil()
            && !self.incarnation.is_nil()
            && self.task_arn.strip_prefix(task_prefix).is_some_and(|id| {
                id.len() == 32
                    && id
                        .bytes()
                        .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    pub operation: Uuid,
    pub authority: Uuid,
    pub service_arn: String,
    pub victim: Node,
    pub successor: Node,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Selection {
    pub request: Request,
    pub id: Uuid,
    pub membership_revision: u64,
    pub victims: Vec<Node>,
    pub desired_before: usize,
    pub minimum_serving_nodes: usize,
    pub tolerated_zone_losses: usize,
}

impl Selection {
    pub fn valid(&self, binding: &WriterOwnerBinding) -> bool {
        let Some(prefix) = task_prefix(&binding.service_arn) else {
            return false;
        };
        let request = &self.request;
        request.authority == binding.authority
            && request.service_arn == binding.service_arn
            && !request.operation.is_nil()
            && !self.id.is_nil()
            && self.membership_revision != 0
            && request.victim.valid(&prefix)
            && request.successor.valid(&prefix)
            && request.victim.node != request.successor.node
            && request.victim.incarnation != request.successor.incarnation
            && request.victim.task_arn != request.successor.task_arn
            && self.victims.as_slice() == std::slice::from_ref(&request.victim)
            && self.minimum_serving_nodes == binding.minimum_serving_nodes
            && self.tolerated_zone_losses == binding.tolerated_zone_losses
            && self.desired_before > self.minimum_serving_nodes
            && self.tolerated_zone_losses < self.desired_before - 1
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Fence {
    pub reservation: Uuid,
    pub recipient: Node,
    pub decision_prefix: [u8; 32],
    pub data_prefix: [u8; 32],
    pub duties: [u8; 32],
}

impl From<EmptyWriterSeal> for Fence {
    fn from(seal: EmptyWriterSeal) -> Self {
        Self {
            reservation: seal.request.reservation,
            recipient: Node::from(&seal.request.assignment),
            decision_prefix: seal.decision_prefix,
            data_prefix: seal.data_prefix,
            duties: seal.duties,
        }
    }
}

impl Fence {
    pub fn binds(&self, selection: &Selection) -> bool {
        self.reservation == selection.id
            && self.recipient == selection.request.victim
            && self.decision_prefix != [0; 32]
            && self.data_prefix != [0; 32]
            && self.duties != [0; 32]
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Survivor {
    pub node: Node,
    pub zone_id: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Handoff {
    pub fence: Fence,
    pub installed_by: Node,
    pub membership_revision: u64,
    pub survivors: Vec<Survivor>,
}

impl Handoff {
    pub fn binds(&self, selection: &Selection) -> bool {
        if !self.fence.binds(selection)
            || self.installed_by != selection.request.successor
            || self.membership_revision != selection.membership_revision
            || self.survivors.len() < selection.minimum_serving_nodes
            || self.survivors.len() >= selection.desired_before
        {
            return false;
        }
        let Some(prefix) = task_prefix(&selection.request.service_arn) else {
            return false;
        };
        let victim = &selection.request.victim;
        let mut tasks = BTreeSet::from([victim.task_arn.as_str()]);
        let mut slots = BTreeSet::from([victim.node]);
        let mut attempts = BTreeSet::from([victim.incarnation]);
        let mut zones = BTreeSet::new();
        let mut successor_present = false;
        for survivor in &self.survivors {
            if !survivor.node.valid(&prefix)
                || !tasks.insert(&survivor.node.task_arn)
                || !slots.insert(survivor.node.node)
                || !attempts.insert(survivor.node.incarnation)
                || survivor.zone_id.is_empty()
                || survivor.zone_id.trim() != survivor.zone_id
            {
                return false;
            }
            zones.insert(&survivor.zone_id);
            successor_present |= survivor.node == self.installed_by;
        }
        successor_present && zones.len() > selection.tolerated_zone_losses
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Decision {
    pub selection: Selection,
    pub handoff: Handoff,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    pub operation: Uuid,
    pub reservation: Uuid,
    pub removed: Node,
    pub desired_after: usize,
}

impl Receipt {
    pub fn binds(&self, selection: &Selection) -> bool {
        self.operation == selection.request.operation
            && self.reservation == selection.id
            && self.removed == selection.request.victim
            && selection.desired_before.checked_sub(1) == Some(self.desired_after)
    }
}

pub(super) fn valid_binding(binding: &WriterOwnerBinding) -> bool {
    !binding.authority.is_nil()
        && !binding.cell.is_nil()
        && binding.control_connection_sha256 != [0; 32]
        && binding.owner_configuration != [0; 32]
        && binding.minimum_serving_nodes >= 2
        && task_prefix(&binding.service_arn).is_some()
}

fn task_prefix(service_arn: &str) -> Option<String> {
    let fields = service_arn.splitn(6, ':').collect::<Vec<_>>();
    let ["arn", partition, "ecs", region, account, service] = fields.as_slice() else {
        return None;
    };
    let Some(cluster) = service.strip_prefix("service/")?.strip_suffix("/rtdb-node") else {
        return None;
    };
    if partition.is_empty()
        || region.is_empty()
        || account.is_empty()
        || cluster.is_empty()
        || cluster.contains('/')
    {
        return None;
    }
    Some(format!(
        "arn:{partition}:ecs:{region}:{account}:task/{cluster}/"
    ))
}
