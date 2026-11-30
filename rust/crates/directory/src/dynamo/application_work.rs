use aws_sdk_dynamodb::{Client, primitives::Blob};
use aws_sdk_dynamodb::types::{AttributeValue, ReturnValue};
use rtdb_types::{Anomaly, Result};
use uuid::Uuid;

use super::{DynamoDirectory, ID, Item, VERSION, decode_deployment, deployment_item, number, sdk_anomaly, string_attribute};
use crate::application_work::{ApplicationWork, WORK_PER_PASS, retry_at};
use crate::{DeploymentRecord, StorageNamespaces, Version, now_ms};

#[derive(Clone, Copy)]
pub(super) struct Index {
    pub(super) name: &'static str,
    pub(super) scope: &'static str,
    pub(super) due: &'static str,
}

pub(super) const CHECKPOINTS: Index = Index {
    name: "application-checkpoints",
    scope: "application_checkpoint_scope",
    due: "application_checkpoint_due",
};
pub(super) const RETIREMENTS: Index = Index {
    name: "application-retirements",
    scope: "application_retirement_scope",
    due: "application_retirement_due",
};

impl ApplicationWork {
    fn index(self) -> Index {
        match self {
            Self::Checkpoint => CHECKPOINTS,
            Self::Retirement => RETIREMENTS,
        }
    }
}
const CONCURRENT_WRITES: usize = 16;

fn scope(namespaces: StorageNamespaces) -> AttributeValue {
    let mut key = namespaces.objects.as_bytes().to_vec();
    key.extend_from_slice(&namespaces.keys);
    AttributeValue::B(Blob::new(key))
}

fn deadline(at: i64, version: Version, claim: Uuid) -> AttributeValue {
    let mut key = ((at as u64) ^ (1 << 63)).to_be_bytes().to_vec();
    key.extend_from_slice(&version.to_be_bytes());
    key.extend_from_slice(claim.as_bytes());
    AttributeValue::B(Blob::new(key))
}

fn decode_deadline(value: &AttributeValue) -> Result<(Version, Uuid)> {
    let bytes = value.as_b().map_err(|_| invalid_due())?.as_ref();
    let version = bytes.get(8..16).and_then(|bytes| bytes.try_into().ok()).ok_or_else(invalid_due)?;
    let claim = bytes.get(16..).and_then(|bytes| bytes.try_into().ok()).ok_or_else(invalid_due)?;
    Ok((u64::from_be_bytes(version), Uuid::from_bytes(claim)))
}

pub(super) fn index_placement(item: &mut Item, record: &DeploymentRecord) {
    let now = now_ms();
    for work in ApplicationWork::ALL {
        if let Some((namespaces, due)) = work.due(record, now) {
            let index = work.index();
            item.insert(index.scope.to_owned(), scope(namespaces));
            item.insert(index.due.to_owned(), deadline(due, record.version, Uuid::nil()));
        }
    }
}

impl DynamoDirectory {
    pub(super) async fn take_due_application_work(
        &self, work: ApplicationWork, namespaces: StorageNamespaces, now: i64,
    ) -> Result<Vec<(DeploymentRecord, Uuid)>> {
        let index = work.index();
        let partition = scope(namespaces);
        let page = self.client.query().table_name(&self.tables.deployments).index_name(index.name)
            .key_condition_expression("#scope = :scope AND #due <= :through")
            .expression_attribute_names("#scope", index.scope).expression_attribute_names("#due", index.due)
            .expression_attribute_values(":scope", partition.clone())
            .expression_attribute_values(":through", deadline(now, Version::MAX, Uuid::from_bytes([u8::MAX; 16])))
            .limit(WORK_PER_PASS as i32).send().await.map_err(|error| sdk_anomaly("Query", error))?;
        let mut items = page.items.unwrap_or_default().into_iter();
        let mut claims = tokio::task::JoinSet::new();
        let mut records = Vec::new();
        loop {
            for item in items.by_ref().take(CONCURRENT_WRITES - claims.len()) {
                let client = self.client.clone();
                let table = self.tables.deployments.clone();
                let partition = partition.clone();
                claims.spawn(async move { defer_indexed_work(&client, &table, index, &item, partition, now).await });
            }
            let Some(claim) = claims.join_next().await else { break; };
            records.extend(claim.map_err(|error| Anomaly::fault("rtdb.directory/task", error.to_string()))??);
        }
        Ok(records)
    }
    pub(super) async fn complete_checkpoint_probe(
        &self, id: &str, expected: Version, claim: Uuid, activation_revision: u64,
    ) -> Result<bool> {
        let table = &self.tables.deployments;
        let Some(item) = self.get(table, ID, id).await? else { return Ok(false); };
        let Some(observed) = item.get(CHECKPOINTS.due) else { return Ok(false); };
        if claim.is_nil() || decode_deadline(observed)? != (expected, claim) { return Ok(false); }
        let record = decode_deployment(&item)?;
        let Some(completed) = record.complete_application_checkpoint_probe(expected, activation_revision) else { return Ok(false); };
        let Some(namespaces) = completed.storage_namespaces else { return Ok(false); };
        let updated = self.client.put_item().table_name(table).set_item(Some(deployment_item(&completed)?))
            .condition_expression("#scope = :scope AND #due = :due AND #version = :expected")
            .expression_attribute_names("#scope", CHECKPOINTS.scope)
            .expression_attribute_names("#due", CHECKPOINTS.due)
            .expression_attribute_names("#version", VERSION)
            .expression_attribute_values(":scope", scope(namespaces))
            .expression_attribute_values(":due", observed.clone())
            .expression_attribute_values(":expected", number(expected))
            .send().await;
        match updated {
            Ok(_) => Ok(true),
            Err(error) if error.as_service_error().is_some_and(|service| service.is_conditional_check_failed_exception()) => Ok(false),
            Err(error) => Err(sdk_anomaly("PutItem", error)),
        }
    }
}

async fn defer_indexed_work(client: &Client, table: &str, index: Index, item: &Item, partition: AttributeValue, now: i64) -> Result<Option<(DeploymentRecord, Uuid)>> {
    let id = string_attribute(item, ID)?;
    let observed = item.get(index.due).ok_or_else(invalid_due)?;
    let (version, _) = decode_deadline(observed)?;
    let claim = Uuid::new_v4();
    let update = client.update_item().table_name(table).key(ID, AttributeValue::S(id.to_owned()))
        .condition_expression("#scope = :scope AND #due = :observed AND #version = :version")
        .update_expression("SET #due = :retry")
        .expression_attribute_names("#scope", index.scope).expression_attribute_names("#due", index.due)
        .expression_attribute_names("#version", VERSION)
        .expression_attribute_values(":scope", partition).expression_attribute_values(":observed", observed.clone())
        .expression_attribute_values(":version", number(version))
        .expression_attribute_values(":retry", deadline(retry_at(now), version, claim))
        .return_values(ReturnValue::AllNew).send().await;
    match update {
        Ok(output) => output.attributes.as_ref().map(decode_deployment).transpose()
            .map(|record| record.map(|record| (record, claim))),
        Err(error) if error.as_service_error().is_some_and(|service| service.is_conditional_check_failed_exception()) => Ok(None),
        Err(error) => Err(sdk_anomaly("UpdateItem", error)),
    }
}

fn invalid_due() -> Anomaly {
    Anomaly::fault("rtdb.directory/application-work", "An application work index entry has an invalid due key")
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::local;
    use crate::{Directory, MemberId, park};
    use uuid::Uuid;

    #[tokio::test]
    async fn application_retirements_reopen_and_reject_stale_index_entries() {
        let Some(directory) = local().await else { return; };
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let mut app = DeploymentRecord::new("app", "acme", vec![], now_ms());
        app.storage_namespaces = Some(namespaces);
        app.linearizable_reads = true;
        let original = directory.create_deployment(app).await.unwrap();
        assert!(directory.take_application_retirements(namespaces, now_ms()).await.unwrap().is_empty());

        let mut requested = original.clone();
        requested.application_retirement_requested = true;
        let requested = directory.replace_deployment(requested, original.version).await.into_applied().unwrap().unwrap();
        let table = &directory.tables.deployments;
        let stale = directory.get(table, ID, &requested.id).await.unwrap().unwrap();
        let now = now_ms();
        assert_eq!(directory.take_application_retirements(namespaces, now).await.unwrap(), [requested.clone()]);
        let reopened = DynamoDirectory::new(directory.client.clone(), directory.streams.clone(), directory.tables.clone());
        assert!(reopened.take_application_retirements(namespaces, retry_at(now) - 1).await.unwrap().is_empty());
        assert_eq!(reopened.take_application_retirements(namespaces, retry_at(now)).await.unwrap(), [requested.clone()]);
        let mut disposed = requested.clone();
        disposed.lifecycle = crate::Lifecycle::Deleted;
        directory.replace_deployment(disposed, requested.version).await.into_applied().unwrap().unwrap();
        let now = retry_at(retry_at(now));
        assert!(defer_indexed_work(&directory.client, table, RETIREMENTS, &stale, scope(namespaces), now).await.unwrap().is_none());
        assert!(reopened.take_application_retirements(namespaces, now).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn application_checkpoint_completion_does_not_remove_new_work() {
        let Some(directory) = local().await else { return; };
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let mut app = DeploymentRecord::new("app", "acme", vec![], now_ms());
        app.storage_namespaces = Some(namespaces);
        app.linearizable_reads = true;
        app.application_retirement_requested = true;
        let original = directory.create_deployment(app).await.unwrap();

        let now = now_ms();
        let first = directory.take_application_checkpoint_probes(namespaces, now).await.unwrap().pop().unwrap();
        let latest = directory.take_application_checkpoint_probes(namespaces, retry_at(now)).await.unwrap().pop().unwrap();
        assert!(!directory.complete_application_checkpoint_probe(&original.id, original.version, first.claim, 1).await.unwrap());
        let reopened = DynamoDirectory::new(directory.client.clone(), directory.streams.clone(), directory.tables.clone());
        assert!(reopened.complete_application_checkpoint_probe(&original.id, original.version, latest.claim, 1).await.unwrap());
        assert!(reopened.take_application_checkpoint_probes(namespaces, i64::MAX).await.unwrap().is_empty());

        let mut record = reopened.deployment(&original.id).await.unwrap().unwrap();
        assert!(record.completed_application_checkpoint.is_some());
        assert_eq!(record.version, original.version + 1);
        assert_eq!(reopened.take_application_retirements(namespaces, retry_at(now)).await.unwrap(), [record.clone()]);
        record.application_retirement_requested = false;
        record.activation_crashes += 1;
        let version = record.version;
        let mut record = reopened.replace_deployment(record, version).await.into_applied().unwrap().unwrap();
        assert!(reopened.take_application_checkpoint_probes(namespaces, i64::MAX).await.unwrap().is_empty());

        assert!(record.rearm_application_checkpoint(2));
        let version = record.version;
        let recovered = reopened.replace_deployment(record, version).await.into_applied().unwrap().unwrap();
        assert!(super::super::parked::encode(&recovered).is_some());
        let probe = reopened.take_application_checkpoint_probes(namespaces, retry_at(retry_at(now))).await.unwrap().pop().unwrap();
        assert_eq!(probe.record, recovered);
        assert!(!reopened.complete_application_checkpoint_probe(&original.id, recovered.version, probe.claim, 1).await.unwrap());
        assert!(!reopened.complete_application_checkpoint_probe(&original.id, recovered.version, probe.claim, 2).await.unwrap());
        let mut completed = recovered.clone();
        completed.complete_parked_application_checkpoint(2);
        let mut record = reopened.replace_deployment(completed, recovered.version).await.into_applied().unwrap().unwrap();
        assert!(!record.rearm_application_checkpoint(2));
        record.incarnation += 1;
        let version = record.version;
        let recreated = reopened.replace_deployment(record, version).await.into_applied().unwrap().unwrap();
        let taken = reopened.take_application_checkpoint_probes(namespaces, retry_at(retry_at(now))).await.unwrap().pop().unwrap();
        assert_eq!(taken.record, recreated);
        assert!(!reopened.complete_application_checkpoint_probe(&original.id, original.version, latest.claim, 1).await.unwrap());
        assert!(reopened.complete_application_checkpoint_probe(&original.id, recreated.version, taken.claim, 2).await.unwrap());
    }

    #[tokio::test]
    async fn application_checkpoint_probes_reopen_and_reject_stale_index_entries() {
        let Some(directory) = local().await else { return; };
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let mut app = DeploymentRecord::new("app", "acme", vec![], now_ms());
        app.storage_namespaces = Some(namespaces);
        app.linearizable_reads = true;
        let parked = directory.create_deployment(app).await.unwrap();
        let now = now_ms();
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, now).await.unwrap()[0].record, parked);
        let reopened = DynamoDirectory::new(directory.client.clone(), directory.streams.clone(), directory.tables.clone());
        reopened.create_tables().await.unwrap();
        assert!(reopened.take_application_checkpoint_probes(namespaces, retry_at(now) - 1).await.unwrap().is_empty());
        assert_eq!(reopened.take_application_checkpoint_probes(namespaces, retry_at(now)).await.unwrap()[0].record, parked);

        let table = &directory.tables.deployments;
        let stale = directory.get(table, ID, &parked.id).await.unwrap().unwrap();
        let mut held = parked.clone();
        let member = MemberId::fresh();
        held.holder = Some(member.clone());
        held.epoch += 1;
        let held = directory.replace_deployment(held, parked.version).await.into_applied().unwrap().unwrap();
        let mut recreated = park(&held, &member, held.epoch).unwrap();
        recreated.incarnation += 1;
        let recreated = directory.replace_deployment(recreated, held.version).await.into_applied().unwrap().unwrap();
        let now = retry_at(retry_at(now)).max(now_ms());
        assert!(defer_indexed_work(&directory.client, table, CHECKPOINTS, &stale, scope(namespaces), now).await.unwrap().is_none());
        assert_eq!(reopened.take_application_checkpoint_probes(namespaces, now).await.unwrap()[0].record, recreated);
    }
}
