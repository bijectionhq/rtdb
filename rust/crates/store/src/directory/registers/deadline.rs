use std::collections::BTreeMap;

use rtdb_types::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Db, Tagged, cas_at, component, read_at};
use crate::directory::{Cell, Millis, Pool, RegisterObjects};
use crate::{PutOutcome, Tag};

const DEADLINE_FORMAT: u32 = 1;
pub const DEADLINE_SLOTS: usize = 4;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadlineEdit {
    Set(Millis),
    Move(Millis),
    Cancel,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeadlineCommand {
    pub slot: String,
    pub token: Uuid,
    pub edit: DeadlineEdit,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeadlineSchedule {
    pub at: Millis,
    pub token: Uuid,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeadlineReceipt {
    pub command: DeadlineCommand,
    pub accepted: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadlinePending {
    Edited(DeadlineReceipt),
    Due { slot: String, schedule: DeadlineSchedule },
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeadlineState {
    pub slots: BTreeMap<String, Option<DeadlineSchedule>>,
    pub pending: Option<DeadlinePending>,
    pub moved_to: Option<Pool>,
}

impl DeadlineState {
    pub fn edit(&mut self, command: DeadlineCommand) {
        let active = self.slots.get(&command.slot).is_some_and(Option::is_some);
        let known = self.slots.contains_key(&command.slot);
        let accepted = match command.edit {
            DeadlineEdit::Set(_) => !active && (known || self.slots.len() < DEADLINE_SLOTS),
            DeadlineEdit::Move(_) => active,
            DeadlineEdit::Cancel => known,
        };
        if accepted {
            let schedule = match command.edit {
                DeadlineEdit::Set(at) | DeadlineEdit::Move(at) => Some(DeadlineSchedule { at, token: command.token }),
                DeadlineEdit::Cancel => None,
            };
            self.slots.insert(command.slot.clone(), schedule);
        }
        self.pending = Some(DeadlinePending::Edited(DeadlineReceipt { command, accepted }));
    }

    pub fn claim(&mut self, token: Uuid) -> bool {
        for (slot, deadline) in &mut self.slots {
            if deadline.as_ref().is_some_and(|schedule| schedule.token == token) {
                let schedule = deadline.take().expect("the matching slot is scheduled");
                self.pending = Some(DeadlinePending::Due { slot: slot.clone(), schedule });
                return true;
            }
        }
        false
    }
}

pub struct DeadlineRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

fn state_key(pool: &Pool, db: Db) -> Result<String> {
    component("pool", pool.as_str())?;
    Ok(format!("deadline/{pool}/slots/{db}"))
}

fn receipt_key(cell: &Cell, db: Db, token: Uuid) -> Result<String> {
    component("cell", cell.as_str())?;
    Ok(format!("deadline-receipt/{cell}/{db}/{}", token.simple()))
}

impl DeadlineRegisters<'_> {
    pub async fn state(&self, pool: &Pool, db: Db) -> Result<Option<Tagged<DeadlineState>>> {
        read_at(self.store, &state_key(pool, db)?, DEADLINE_FORMAT).await
    }

    pub async fn swap(&self, pool: &Pool, db: Db, tag: Option<&Tag>, state: &DeadlineState) -> Result<PutOutcome> {
        cas_at(self.store, &state_key(pool, db)?, tag, state, DEADLINE_FORMAT).await
    }

    pub async fn receipt(&self, cell: &Cell, db: Db, token: Uuid) -> Result<Option<DeadlineReceipt>> {
        Ok(read_at(self.store, &receipt_key(cell, db, token)?, DEADLINE_FORMAT).await?.map(|record| record.value))
    }

    pub async fn record_receipt(&self, cell: &Cell, db: Db, receipt: &DeadlineReceipt) -> Result<()> {
        cas_at(self.store, &receipt_key(cell, db, receipt.command.token)?, None, receipt, DEADLINE_FORMAT).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Condition, directory::{registers::encode_at, test_store::MemoryStore}};

    #[test]
    fn slots_accept_only_four_names_and_moved_or_cancelled_generations_cannot_fire() {
        let mut state = DeadlineState::default();
        for n in 1..=DEADLINE_SLOTS {
            state.edit(DeadlineCommand { slot: n.to_string(), token: Uuid::from_u128(n as u128), edit: DeadlineEdit::Set(10) });
            assert!(matches!(state.pending.take(), Some(DeadlinePending::Edited(DeadlineReceipt { accepted: true, .. }))));
        }
        state.edit(DeadlineCommand { slot: "extra".into(), token: Uuid::from_u128(10), edit: DeadlineEdit::Set(10) });
        assert!(matches!(state.pending.take(), Some(DeadlinePending::Edited(DeadlineReceipt { accepted: false, .. }))));
        state.edit(DeadlineCommand { slot: "1".into(), token: Uuid::from_u128(11), edit: DeadlineEdit::Move(20) });
        assert!(!state.claim(Uuid::from_u128(1)));
        assert!(state.claim(Uuid::from_u128(11)));
        assert!(matches!(state.pending.take(), Some(DeadlinePending::Due { schedule: DeadlineSchedule { at: 20, .. }, .. })));
        state.edit(DeadlineCommand { slot: "2".into(), token: Uuid::from_u128(12), edit: DeadlineEdit::Cancel });
        assert!(!state.claim(Uuid::from_u128(2)));
    }

    #[tokio::test]
    async fn deadline_slots_refuse_an_unknown_format() {
        let store = RegisterObjects::new(std::sync::Arc::new(MemoryStore::default()));
        let db = Db(Uuid::from_u128(1));
        let pool = Pool::new("p");
        store.put_if(&state_key(&pool, db).unwrap(), encode_at(DEADLINE_FORMAT + 1, &DeadlineState::default()).unwrap(), Condition::Absent)
            .await.unwrap();
        assert_eq!(DeadlineRegisters { store: &store }.state(&pool, db).await.unwrap_err().code, "rtdb.directory/format-unsupported");
    }
}
