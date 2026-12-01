use aws_sdk_dynamodb::types::{AttributeValue, Get, Put, TransactGetItem, TransactWriteItem, Update};
use rtdb_types::{Anomaly, Result};

use super::{DynamoDirectory, ID, Item, NAME, OCCUPANCY, OCCUPANCY_KEY, build_fault, number, number_attribute, sdk_anomaly};

pub(super) const LIMIT: &str = "slot_limit";
const ALLOCATION: &str = "slot_allocation";
pub(super) const SHARDS: u8 = 64;

#[derive(Clone, Copy)]
pub(super) enum Occupied {
    Legacy,
    Shard(u8),
}

fn shard_key(index: u8) -> String { format!("{}{index}", crate::OCCUPANCY_SHARD_PREFIX) }

pub(super) fn home(id: &str) -> u8 {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    id.hash(&mut hasher);
    (hasher.finish() % u64::from(SHARDS)) as u8
}

fn bad_slots() -> Anomaly {
    Anomaly::fault("rtdb.directory/escrow-state", "The cell's deployment slots are inconsistent")
}

impl DynamoDirectory {
    /// Commits the entire initial allocation against the observed legacy occupancy.
    pub async fn enable_admission_slots(&self, capacity: u64) -> Result<()> {
        let legacy = self.get(&self.tables.deployment_names, NAME, OCCUPANCY_KEY).await?;
        if let Some(record) = legacy.as_ref().filter(|record| record.contains_key(LIMIT)) {
            return if number_attribute(record, LIMIT)? == capacity { Ok(()) } else { Err(bad_slots()) };
        }
        let used = legacy.as_ref().map(|record| number_attribute(record, OCCUPANCY)).transpose()?.unwrap_or_default();
        let free = capacity.checked_sub(used).ok_or_else(crate::cell_full)?;
        let update = Update::builder().table_name(&self.tables.deployment_names)
            .key(NAME, AttributeValue::S(OCCUPANCY_KEY.to_owned()))
            .update_expression("SET #limit = :limit, #count = :used")
            .condition_expression(if legacy.is_some() {
                "attribute_not_exists(#limit) AND #count = :used"
            } else {
                "attribute_not_exists(#limit) AND attribute_not_exists(#count)"
            })
            .expression_attribute_names("#limit", LIMIT)
            .expression_attribute_names("#count", OCCUPANCY)
            .expression_attribute_values(":limit", number(capacity))
            .expression_attribute_values(":used", number(used))
            .build().map_err(build_fault)?;
        let mut items = vec![TransactWriteItem::builder().update(update).build()];
        for index in 0..SHARDS {
            let quotient = free / u64::from(SHARDS);
            let extra = u64::from(u64::from(index) < free % u64::from(SHARDS));
            let item = Item::from([
                (NAME.to_owned(), AttributeValue::S(shard_key(index))),
                (OCCUPANCY.to_owned(), number(0)),
                (LIMIT.to_owned(), number(quotient + extra)),
            ]);
            let put = Put::builder().table_name(&self.tables.deployment_names).set_item(Some(item))
                .condition_expression("attribute_not_exists(#name)").expression_attribute_names("#name", NAME)
                .build().map_err(build_fault)?;
            items.push(TransactWriteItem::builder().put(put).build());
        }
        match self.client.transact_write_items().set_transact_items(Some(items)).send().await {
            Ok(_) => Ok(()),
            Err(error) => {
                if self.installed_slot_limit().await? == Some(capacity) { return Ok(()); }
                Err(sdk_anomaly("TransactWriteItems", error))
            }
        }
    }

    pub(super) async fn installed_slot_limit(&self) -> Result<Option<u64>> {
        let header = self.get(&self.tables.deployment_names, NAME, OCCUPANCY_KEY).await?;
        header.as_ref().filter(|record| record.contains_key(LIMIT)).map(|record| number_attribute(record, LIMIT)).transpose()
    }

    pub(super) async fn admitted_shard(&self, name: &str, id: &str) -> Result<Occupied> {
        let item = self.get(&self.tables.deployment_names, NAME, name).await?.ok_or_else(bad_slots)?;
        if item.get(ID).and_then(|value| value.as_s().ok()).map(String::as_str) != Some(id) {
            return Err(bad_slots());
        }
        match item.get(ALLOCATION) {
            None => Ok(Occupied::Legacy),
            Some(_) => {
                let index = number_attribute(&item, ALLOCATION)?;
                if index >= u64::from(SHARDS) { return Err(bad_slots()); }
                Ok(Occupied::Shard(index as u8))
            }
        }
    }

    pub(super) fn allocate_in_name(item: &mut Item, shard: u8) {
        item.insert(ALLOCATION.into(), number(u64::from(shard)));
    }

    pub(super) fn change_allocation(&self, name: &str, id: &str, previous: Option<u8>, next: Option<u8>) -> Result<TransactWriteItem> {
        let assignment = Update::builder().table_name(&self.tables.deployment_names)
            .key(NAME, AttributeValue::S(name.to_owned())).expression_attribute_names("#id", ID)
            .expression_attribute_values(":id", AttributeValue::S(id.to_owned()))
            .expression_attribute_names("#slot", ALLOCATION);
        let assignment = match previous {
            Some(index) => assignment.condition_expression("#id = :id AND #slot = :previous")
                .expression_attribute_values(":previous", number(u64::from(index))),
            None => assignment.condition_expression("#id = :id AND attribute_not_exists(#slot)"),
        };
        let assignment = match next {
            Some(index) => assignment.update_expression("SET #slot = :next")
                .expression_attribute_values(":next", number(u64::from(index))),
            None => assignment.update_expression("REMOVE #slot"),
        };
        Ok(TransactWriteItem::builder().update(assignment.build().map_err(build_fault)?).build())
    }

    pub(super) fn charge_shard(&self, index: u8, charge: bool) -> Result<TransactWriteItem> {
        let update = Update::builder().table_name(&self.tables.deployment_names)
            .key(NAME, AttributeValue::S(shard_key(index))).update_expression("ADD #count :delta")
            .expression_attribute_names("#count", OCCUPANCY);
        let update = if charge {
            update.condition_expression("#count < #limit").expression_attribute_names("#limit", LIMIT)
                .expression_attribute_values(":delta", number(1))
        } else {
            update.condition_expression("#count > :zero").expression_attribute_values(":zero", number(0))
                .expression_attribute_values(":delta", AttributeValue::N("-1".into()))
        };
        Ok(TransactWriteItem::builder().update(update.build().map_err(build_fault)?).build())
    }

    pub(super) fn return_legacy_credit(&self, home: u8) -> Result<[TransactWriteItem; 2]> {
        let retire = Update::builder().table_name(&self.tables.deployment_names)
            .key(NAME, AttributeValue::S(OCCUPANCY_KEY.to_owned()))
            .update_expression("ADD #count :negative")
            .condition_expression("attribute_exists(#limit) AND #count > :zero")
            .expression_attribute_names("#limit", LIMIT).expression_attribute_names("#count", OCCUPANCY)
            .expression_attribute_values(":negative", AttributeValue::N("-1".into()))
            .expression_attribute_values(":zero", number(0)).build().map_err(build_fault)?;
        let credit = Update::builder().table_name(&self.tables.deployment_names)
            .key(NAME, AttributeValue::S(shard_key(home))).update_expression("ADD #limit :one")
            .condition_expression("attribute_exists(#limit)").expression_attribute_names("#limit", LIMIT)
            .expression_attribute_values(":one", number(1)).build().map_err(build_fault)?;
        Ok([TransactWriteItem::builder().update(retire).build(), TransactWriteItem::builder().update(credit).build()])
    }

    pub(super) async fn slot_snapshot(&self) -> Result<(u64, Vec<(u8, u64)>)> {
        let keys = std::iter::once(OCCUPANCY_KEY.to_owned()).chain((0..SHARDS).map(shard_key));
        let gets: Vec<_> = keys.map(|name| {
            let get = Get::builder().table_name(&self.tables.deployment_names).key(NAME, AttributeValue::S(name)).build().map_err(build_fault)?;
            Ok(TransactGetItem::builder().get(get).build())
        }).collect::<Result<_>>()?;
        let output = self.client.transact_get_items().set_transact_items(Some(gets)).send().await
            .map_err(|error| sdk_anomaly("TransactGetItems", error))?;
        let mut found = output.responses().iter();
        let header = found.next().and_then(|item| item.item()).ok_or_else(bad_slots)?;
        let mut occupied = number_attribute(header, OCCUPANCY)?;
        let capacity = number_attribute(header, LIMIT)?;
        let mut credits = occupied;
        let mut available = Vec::new();
        for index in 0..SHARDS {
            let row = found.next().and_then(|item| item.item()).ok_or_else(bad_slots)?;
            let count = number_attribute(row, OCCUPANCY)?;
            let limit = number_attribute(row, LIMIT)?;
            let free = limit.checked_sub(count).ok_or_else(bad_slots)?;
            occupied = occupied.checked_add(count).ok_or_else(bad_slots)?;
            credits = credits.checked_add(limit).ok_or_else(bad_slots)?;
            if free > 0 { available.push((index, free)); }
        }
        if credits != capacity { return Err(bad_slots()); }
        Ok((occupied, available))
    }
}
