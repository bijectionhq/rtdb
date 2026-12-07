use std::collections::BTreeMap;

use rtdb_value::error::Result;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{Db, Tagged, cas_at, component, list_all, read_at};
use crate::directory::{Cell, Micros, Millis, Pool, RegisterObjects};
use crate::{PutOutcome, Tag};

const DEADLINE_FORMAT: u32 = 4;
pub const MAX_ARMED_DEADLINES: usize = 32;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadlineEdit {
    Set(Micros),
    Move(Micros),
    Cancel,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeadlineCommand {
    pub role: String,
    pub token: Uuid,
    pub edit: DeadlineEdit,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeadlineSchedule {
    pub at_micros: Micros,
    pub token: Uuid,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeadlineReceipt {
    pub command: DeadlineCommand,
    pub decision: DeadlineDecision,
    pub expires_at: Millis,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadlineDecision {
    Accepted,
    RoleConflict,
    Limit,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeadlinePending {
    Edited { receipt: DeadlineReceipt, superseded: Option<DeadlineSchedule> },
    Due { role: String, schedule: DeadlineSchedule },
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeadlineState {
    pub armed: BTreeMap<String, DeadlineSchedule>,
    pub pending: Option<DeadlinePending>,
    pub moved_to: Option<Pool>,
}

impl DeadlineState {
    pub fn edit(&mut self, command: DeadlineCommand, expires_at: Millis) {
        use DeadlineDecision::{Accepted, Limit, RoleConflict};
        let armed = self.armed.contains_key(&command.role);
        let decision = match command.edit {
            DeadlineEdit::Set(_) if armed => RoleConflict,
            DeadlineEdit::Set(_) if self.armed.len() >= MAX_ARMED_DEADLINES => Limit,
            DeadlineEdit::Move(_) if !armed => RoleConflict,
            _ => Accepted,
        };
        let superseded = match (decision, command.edit) {
            (Accepted, DeadlineEdit::Set(at_micros) | DeadlineEdit::Move(at_micros)) => {
                self.armed.insert(command.role.clone(), DeadlineSchedule { at_micros, token: command.token })
            }
            (Accepted, DeadlineEdit::Cancel) => self.armed.remove(&command.role),
            _ => None,
        };
        self.pending = Some(DeadlinePending::Edited { receipt: DeadlineReceipt { command, decision, expires_at }, superseded });
    }

    pub fn claim(&mut self, token: Uuid) -> bool {
        let Some(role) = self.armed.iter().find(|(_, schedule)| schedule.token == token).map(|(role, _)| role.clone())
        else { return false };
        let schedule = self.armed.remove(&role).expect("the matching role is armed");
        self.pending = Some(DeadlinePending::Due { role, schedule });
        true
    }
}

pub struct DeadlineRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

fn state_key(pool: &Pool, db: Db) -> Result<String> {
    component("pool", pool.as_str())?;
    Ok(format!("deadline/{pool}/slots/{db}"))
}

fn receipt_prefix(cell: &Cell, db: Db) -> Result<String> {
    component("cell", cell.as_str())?;
    Ok(format!("deadline-receipt/{cell}/{db}/"))
}

fn receipt_key(cell: &Cell, db: Db, token: Uuid) -> Result<String> {
    Ok(format!("{}{}", receipt_prefix(cell, db)?, token.simple()))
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

    pub async fn expire_receipt(&self, cell: &Cell, db: Db, token: Uuid, at: Millis) -> Result<()> {
        let key = receipt_key(cell, db, token)?;
        while let Some(observed) = read_at::<DeadlineReceipt>(self.store, &key, DEADLINE_FORMAT).await? {
            if observed.value.expires_at != at || self.store.delete_tagged(&key, &observed.tag).await? {
                break;
            }
        }
        Ok(())
    }

    pub async fn forget_slots(&self, pool: &Pool, db: Db) -> Result<()> {
        self.store.delete(&state_key(pool, db)?).await
    }

    pub async fn forget(&self, cell: &Cell, pool: &Pool, db: Db) -> Result<()> {
        self.forget_slots(pool, db).await?;
        for key in list_all(self.store, &receipt_prefix(cell, db)?).await? {
            self.store.delete(&key).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Condition, directory::{registers::encode_at, test_store::MemoryStore}};

    fn edit(state: &mut DeadlineState, role: &str, generation: u128, edit: DeadlineEdit) -> DeadlineDecision {
        state.edit(DeadlineCommand { role: role.to_owned(), token: Uuid::from_u128(generation), edit }, 100);
        let Some(DeadlinePending::Edited { receipt, .. }) = state.pending.take() else { panic!("missing edit receipt") };
        receipt.decision
    }

    #[test]
    fn deadline_roles_count_only_armed_generations() {
        use DeadlineDecision::{Accepted, Limit, RoleConflict};
        use DeadlineEdit::{Cancel, Move, Set};
        let mut state = DeadlineState::default();
        for n in 1..=32 {
            assert_eq!(edit(&mut state, &n.to_string(), n, Set(10)), Accepted);
        }
        assert_eq!(edit(&mut state, "extra", 33, Set(10)), Limit);
        assert_eq!(edit(&mut state, "1", 34, Set(10)), RoleConflict);
        assert_eq!(edit(&mut state, "1", 35, Move(20)), Accepted);
        assert!(!state.claim(Uuid::from_u128(1)));
        assert!(state.claim(Uuid::from_u128(35)));
        assert!(matches!(state.pending.take(), Some(DeadlinePending::Due { role, schedule: DeadlineSchedule { at_micros: 20, .. } }) if role == "1"));
        assert_eq!(edit(&mut state, "1", 36, Move(20)), RoleConflict);
        assert_eq!(edit(&mut state, "extra", 37, Set(10)), Accepted);
        assert_eq!(edit(&mut state, "2", 38, Cancel), Accepted);
        assert!(!state.claim(Uuid::from_u128(2)));
        assert_eq!(edit(&mut state, "2", 39, Set(10)), Accepted);
        assert_eq!(state.armed.len(), 32);
    }

    #[tokio::test]
    async fn named_deadline_registers_refuse_millisecond_format_3_records() {
        let store = RegisterObjects::new(std::sync::Arc::new(MemoryStore::default()));
        let db = Db(Uuid::from_u128(1));
        let token = Uuid::from_u128(2);
        let pool = Pool::new("p");
        let cell = Cell::new("c");
        let old_slots = serde_json::json!({ "armed": { "expiry": { "at": 10, "token": token } }, "pending": null, "moved_to": null });
        let old_receipt = serde_json::json!({
            "command": { "role": "expiry", "token": token, "edit": { "set": 10 } },
            "decision": "accepted",
            "expires_at": 100,
        });
        store.put_if(&state_key(&pool, db).unwrap(), encode_at(3, &old_slots).unwrap(), Condition::Absent).await.unwrap();
        store.put_if(&receipt_key(&cell, db, token).unwrap(), encode_at(3, &old_receipt).unwrap(), Condition::Absent).await.unwrap();
        let records = DeadlineRegisters { store: &store };
        assert_eq!(records.state(&pool, db).await.unwrap_err().code, "rtdb.directory/format-unsupported");
        assert_eq!(records.receipt(&cell, db, token).await.unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn named_deadline_registers_refuse_slots_and_receipts_without_expiry() {
        let store = RegisterObjects::new(std::sync::Arc::new(MemoryStore::default()));
        let db = Db(Uuid::from_u128(1));
        let token = Uuid::from_u128(2);
        let pool = Pool::new("p");
        let cell = Cell::new("c");
        let old_slots = serde_json::json!({ "armed": {}, "pending": null, "moved_to": null });
        let old_receipt = serde_json::json!({
            "command": { "role": "expiry", "token": token, "edit": "cancel" },
            "decision": "accepted",
        });
        store.put_if(&state_key(&pool, db).unwrap(), encode_at(2, &old_slots).unwrap(), Condition::Absent).await.unwrap();
        store.put_if(&receipt_key(&cell, db, token).unwrap(), encode_at(2, &old_receipt).unwrap(), Condition::Absent).await.unwrap();
        let records = DeadlineRegisters { store: &store };
        assert_eq!(records.state(&pool, db).await.unwrap_err().code, "rtdb.directory/format-unsupported");
        assert_eq!(records.receipt(&cell, db, token).await.unwrap_err().code, "rtdb.directory/format-unsupported");
    }

    #[tokio::test]
    async fn an_old_expiry_spares_a_later_receipt_under_the_same_key() {
        let store = RegisterObjects::new(std::sync::Arc::new(MemoryStore::default()));
        let records = DeadlineRegisters { store: &store };
        let db = Db(Uuid::from_u128(1));
        let token = Uuid::from_u128(2);
        let cell = Cell::new("c");
        let command = DeadlineCommand { role: "expiry".into(), token, edit: DeadlineEdit::Cancel };
        let mut receipt = DeadlineReceipt { command, decision: DeadlineDecision::Accepted, expires_at: 20 };
        records.record_receipt(&cell, db, &receipt).await.unwrap();
        records.expire_receipt(&cell, db, token, 20).await.unwrap();
        assert!(records.receipt(&cell, db, token).await.unwrap().is_none());
        receipt.expires_at = 40;
        records.record_receipt(&cell, db, &receipt).await.unwrap();
        records.expire_receipt(&cell, db, token, 20).await.unwrap();
        assert_eq!(records.receipt(&cell, db, token).await.unwrap(), Some(receipt));
    }
}
