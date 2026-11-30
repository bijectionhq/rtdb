use aws_sdk_dynamodb::{Client, primitives::Blob};
use aws_sdk_dynamodb::types::{AttributeValue, ReturnValue};
use rtdb_types::{Anomaly, Result};

use super::{DynamoDirectory, ID, Item, VERSION, decode_deployment, number, sdk_anomaly, string_attribute};
use crate::application_checkpoint::{PROBES_PER_PASS, retry_at};
use crate::{DeploymentRecord, StorageNamespaces, Version, now_ms};

pub(super) const INDEX: &str = "application-checkpoints";
pub(super) const SCOPE: &str = "application_checkpoint_scope";
pub(super) const DUE: &str = "application_checkpoint_due";
const CONCURRENT_WRITES: usize = 16;

fn scope(namespaces: StorageNamespaces) -> AttributeValue {
    let mut key = namespaces.objects.as_bytes().to_vec();
    key.extend_from_slice(&namespaces.keys);
    AttributeValue::B(Blob::new(key))
}

fn deadline(at: i64, version: Version) -> AttributeValue {
    let mut key = ((at as u64) ^ (1 << 63)).to_be_bytes().to_vec();
    key.extend_from_slice(&version.to_be_bytes());
    AttributeValue::B(Blob::new(key))
}

pub(super) fn index_placement(item: &mut Item, record: &DeploymentRecord) {
    if let Some((namespaces, due)) = record.application_checkpoint_due(now_ms()) {
        item.insert(SCOPE.to_owned(), scope(namespaces));
        item.insert(DUE.to_owned(), deadline(due, record.version));
    }
}

impl DynamoDirectory {
    pub(super) async fn take_due_application_checkpoints(&self, namespaces: StorageNamespaces, now: i64) -> Result<Vec<DeploymentRecord>> {
        let partition = scope(namespaces);
        let page = self.client.query().table_name(&self.tables.deployments).index_name(INDEX)
            .key_condition_expression("#scope = :scope AND #due <= :through")
            .expression_attribute_names("#scope", SCOPE).expression_attribute_names("#due", DUE)
            .expression_attribute_values(":scope", partition.clone())
            .expression_attribute_values(":through", deadline(now, Version::MAX))
            .limit(PROBES_PER_PASS as i32).send().await.map_err(|error| sdk_anomaly("Query", error))?;
        let mut items = page.items.unwrap_or_default().into_iter();
        let mut claims = tokio::task::JoinSet::new();
        let mut records = Vec::new();
        loop {
            for item in items.by_ref().take(CONCURRENT_WRITES - claims.len()) {
                let client = self.client.clone();
                let table = self.tables.deployments.clone();
                let partition = partition.clone();
                claims.spawn(async move { defer_indexed_probe(&client, &table, &item, partition, now).await });
            }
            let Some(claim) = claims.join_next().await else { break; };
            records.extend(claim.map_err(|error| Anomaly::fault("rtdb.directory/task", error.to_string()))??);
        }
        Ok(records)
    }
}

async fn defer_indexed_probe(client: &Client, table: &str, item: &Item, partition: AttributeValue, now: i64) -> Result<Option<DeploymentRecord>> {
    let id = string_attribute(item, ID)?;
    let observed = item.get(DUE).ok_or_else(invalid_due)?;
    let bytes = observed.as_b().map_err(|_| invalid_due())?.as_ref();
    let version = u64::from_be_bytes(bytes.get(8..).and_then(|bytes| bytes.try_into().ok()).ok_or_else(invalid_due)?);
    let update = client.update_item().table_name(table).key(ID, AttributeValue::S(id.to_owned()))
        .condition_expression("#scope = :scope AND #due = :observed AND #version = :version")
        .update_expression("SET #due = :retry")
        .expression_attribute_names("#scope", SCOPE).expression_attribute_names("#due", DUE)
        .expression_attribute_names("#version", VERSION)
        .expression_attribute_values(":scope", partition).expression_attribute_values(":observed", observed.clone())
        .expression_attribute_values(":version", number(version))
        .expression_attribute_values(":retry", deadline(retry_at(now), version))
        .return_values(ReturnValue::AllNew).send().await;
    match update {
        Ok(output) => output.attributes.as_ref().map(decode_deployment).transpose(),
        Err(error) if error.as_service_error().is_some_and(|service| service.is_conditional_check_failed_exception()) => Ok(None),
        Err(error) => Err(sdk_anomaly("UpdateItem", error)),
    }
}

fn invalid_due() -> Anomaly {
    Anomaly::fault("rtdb.directory/application-checkpoints", "An application checkpoint index entry has an invalid due key")
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::tests::local;
    use crate::{Directory, MemberId, park};
    use uuid::Uuid;

    #[tokio::test]
    async fn application_checkpoint_probes_reopen_and_reject_stale_index_entries() {
        let Some(directory) = local().await else { return; };
        let namespaces = StorageNamespaces { objects: Uuid::new_v4(), keys: [1; 32] };
        let mut app = DeploymentRecord::new("app", "acme", vec![], now_ms());
        app.storage_namespaces = Some(namespaces);
        let parked = directory.create_deployment(app).await.unwrap();
        let now = now_ms();
        assert_eq!(directory.take_application_checkpoint_probes(namespaces, now).await.unwrap(), [parked.clone()]);
        let reopened = DynamoDirectory::new(directory.client.clone(), directory.streams.clone(), directory.tables.clone());
        reopened.create_tables().await.unwrap();
        assert!(reopened.take_application_checkpoint_probes(namespaces, retry_at(now) - 1).await.unwrap().is_empty());
        assert_eq!(reopened.take_application_checkpoint_probes(namespaces, retry_at(now)).await.unwrap(), [parked.clone()]);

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
        assert!(defer_indexed_probe(&directory.client, table, &stale, scope(namespaces), now).await.unwrap().is_none());
        assert_eq!(reopened.take_application_checkpoint_probes(namespaces, now).await.unwrap(), [recreated]);
    }
}
