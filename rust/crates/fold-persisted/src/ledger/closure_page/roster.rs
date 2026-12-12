use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::{CreateOutcome, ReplaceOutcome, key::ObjectKey};
use rtdb_format::log_record::shard::ShardId;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{PageDigest, corrupt, objects::encode};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
pub struct PageHolder {
    pub member: Uuid,
    pub partition: ShardId,
}

/// One passive CAS record per family in the lineage register.
pub struct PageRoster<'a> {
    store: &'a UnitStore,
    key: ObjectKey,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Roster {
    pages: BTreeMap<PageDigest, RosterEntry>,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RosterEntry {
    holders: BTreeSet<PageHolder>,
    origin_retired: bool,
}

impl RosterEntry {
    fn released(&self) -> bool {
        self.origin_retired && self.holders.is_empty()
    }
}

impl<'a> PageRoster<'a> {
    pub fn new(store: &'a UnitStore, founder: Uuid, domain: &str) -> Result<Self> {
        rtdb_log::terminal_register::component("domain", domain)?;
        let key = ObjectKey::new(format!("lineage/{}/erase-retirement/{domain}/page-roster", founder.simple()))?;
        Ok(Self { store, key })
    }

    /// Records a holder after its own ledger has durably published the page reference.
    pub async fn record_holder(&self, page: PageDigest, holder: PageHolder) -> Result<()> {
        self.edit(|roster| {
            let entry = roster.pages.entry(page).or_default();
            if entry.released() {
                return Err(corrupt("A released closure page cannot acquire another holder"));
            }
            Ok(entry.holders.insert(holder))
        }).await
    }

    /// Records a ref retirement after the member has durably retired the ref from its ledger.
    pub async fn retire_holder(&self, page: PageDigest, holder: PageHolder) -> Result<()> {
        self.edit(|roster| {
            Ok(roster.pages.get_mut(&page).is_some_and(|entry| entry.holders.remove(&holder)))
        }).await
    }

    /// Records the origin's retirement after its retirement head has committed the page.
    pub async fn retire_origin(&self, page: PageDigest) -> Result<()> {
        self.edit(|roster| {
            let entry = roster.pages.entry(page).or_default();
            Ok(!std::mem::replace(&mut entry.origin_retired, true))
        }).await
    }

    /// Tests the roster condition alone. Native fence horizons still govern deletion.
    pub async fn released(&self, page: PageDigest) -> Result<bool> {
        let Some((bytes, _)) = self.store.get_tagged(&self.key).await? else { return Ok(false) };
        Ok(decode(&bytes)?.pages.get(&page).is_some_and(RosterEntry::released))
    }

    async fn edit(&self, mut change: impl FnMut(&mut Roster) -> Result<bool>) -> Result<()> {
        loop {
            let observed = self.store.get_tagged(&self.key).await?;
            let mut roster = match &observed {
                Some((bytes, _)) => decode(bytes)?,
                None => Roster::default(),
            };
            if !change(&mut roster)? { return Ok(()); }
            let bytes = encode(&roster)?;
            let swapped = match observed {
                Some((_, tag)) => matches!(self.store.replace(&self.key, &tag, bytes).await?, ReplaceOutcome::Replaced(_)),
                None => matches!(self.store.create(&self.key, bytes).await?, CreateOutcome::Created(_)),
            };
            if swapped { return Ok(()); }
        }
    }
}

fn decode(bytes: &[u8]) -> Result<Roster> {
    ciborium::from_reader(bytes).map_err(corrupt)
}
