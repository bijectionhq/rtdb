//! The cell's account authority. Control publishes one permanent register per cell account.

use std::num::NonZeroU64;

use async_trait::async_trait;
use rtdb_store::register::{
    Cell, DEFAULT_CAS_BUDGET, GrantClass, Register, RegisterFamily, RegisterKey, RegisterStore,
    ScopeKind, UpdateOutcome, WriteDiscipline, decode_envelope,
};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

pub const CELL_ACCOUNTS: RegisterFamily = RegisterFamily::new(
    ScopeKind::Cell,
    GrantClass::CellAdmin,
    WriteDiscipline::Cas,
    rtdb_store::register_owner!(),
    // The durable family name is part of every account's register key.
    "member-account",
    1,
);

const DEFAULT_PAGE_SIZE: u32 = 100;
const MAX_PAGE_SIZE: u32 = 256;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct AccountId(String);

impl AccountId {
    pub fn parse(account: &str) -> Result<Self> {
        if account.len() != 12 || !account.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(Anomaly::from_code(crate::errors::ACCOUNT_ID, "Expected a twelve-digit AWS account id"));
        }
        Ok(Self(account.to_owned()))
    }

    pub fn as_str(&self) -> &str { &self.0 }
}

impl TryFrom<String> for AccountId {
    type Error = Anomaly;

    fn try_from(account: String) -> Result<Self> { Self::parse(&account) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub enum CellAccountState {
    Open,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CellAccount {
    pub revision: NonZeroU64,
    pub state: CellAccountState,
}

/// A live page of the cell's account registers in ascending account-id order.
#[derive(Debug)]
pub struct CellAccountPage {
    pub accounts: Vec<(AccountId, CellAccount)>,
    pub next_after: Option<AccountId>,
}

impl CellAccount {
    pub fn key(cell: &str, account: &AccountId) -> Result<RegisterKey> {
        CELL_ACCOUNTS.key(cell, &[account.as_str()])
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        decode_envelope(CELL_ACCOUNTS.format(), bytes)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AccountEdit {
    Recorded(CellAccount),
    Conflict(Option<CellAccount>),
}

/// The current view of one cell account, read at admission time.
#[async_trait]
pub trait CellAccountSource: Send + Sync {
    async fn current(&self, account: &AccountId) -> Result<Option<CellAccount>>;
}

/// Passive authority over one cell's account registers.
pub struct AccountRecords {
    cell: Cell,
    register: Register<CellAccount>,
}

impl AccountRecords {
    pub fn new(cell: Cell, store: RegisterStore) -> Self {
        Self { cell, register: store.family(CELL_ACCOUNTS) }
    }

    pub async fn set(&self, account: &AccountId, expected: u64, state: CellAccountState) -> Result<AccountEdit> {
        let key = CellAccount::key(self.cell.as_str(), account)?;
        let successor = expected.checked_add(1).and_then(NonZeroU64::new);
        let is_repeat = |record: CellAccount| {
            record.state == state && (record.revision.get() == expected || Some(record.revision) == successor)
        };
        let outcome = self.register.cas_update(&key, DEFAULT_CAS_BUDGET, |current| {
            let revision = current.map_or(0, |record| record.revision.get());
            if revision != expected || current.copied().is_some_and(is_repeat) {
                return Ok(None);
            }
            Ok(successor.map(|revision| CellAccount { revision, state }))
        }).await?;
        Ok(match outcome {
            UpdateOutcome::Applied(record) => AccountEdit::Recorded(record.value),
            UpdateOutcome::Unchanged(Some(record)) if is_repeat(record.value) => AccountEdit::Recorded(record.value),
            UpdateOutcome::Unchanged(current) => AccountEdit::Conflict(current.map(|record| record.value)),
            UpdateOutcome::Contended => {
                return Err(Anomaly::from_code(rtdb_store::errors::CONTENDED, "Cell account edit contended"));
            }
        })
    }

    /// Reads the current values of at most `limit` permanent registers strictly after `after`.
    pub async fn list(&self, home: &AccountId, after: Option<&AccountId>, limit: u32) -> Result<CellAccountPage> {
        if limit > MAX_PAGE_SIZE {
            return Err(Anomaly::from_code(crate::errors::CELL_ACCOUNT_PAGE_SIZE,
                format!("Cell account page size exceeds {MAX_PAGE_SIZE}")));
        }
        let limit = (if limit == 0 { DEFAULT_PAGE_SIZE } else { limit }) as usize;
        let prefix = self.register.prefix(self.cell.as_str(), &[])?;
        let after = after.map(|account| CellAccount::key(self.cell.as_str(), account)).transpose()?;
        let keys = self.register.list_page(&prefix, after.as_ref().map(RegisterKey::as_str), limit + 1).await?;
        let has_more = keys.len() > limit;
        let mut accounts = Vec::with_capacity(keys.len().min(limit));
        for key in keys.into_iter().take(limit) {
            let account = key.strip_prefix(prefix.as_str()).and_then(|id| AccountId::parse(id).ok())
                .filter(|account| account != home)
                .ok_or_else(|| Anomaly::from_code(crate::errors::CELL_ACCOUNT_RECORD,
                    "Invalid key in the cell's cell account registers"))?;
            let record = self.current(&account).await?.ok_or_else(|| {
                Anomaly::from_code(crate::errors::CELL_ACCOUNT_RECORD, "Listed cell account register is missing")
            })?;
            accounts.push((account, record));
        }
        let next_after = if has_more { accounts.last().map(|(account, _)| account.clone()) } else { None };
        Ok(CellAccountPage { accounts, next_after })
    }
}

#[async_trait]
impl CellAccountSource for AccountRecords {
    async fn current(&self, account: &AccountId) -> Result<Option<CellAccount>> {
        let key = CellAccount::key(self.cell.as_str(), account)?;
        Ok(self.register.read(&key).await?.map(|tagged| tagged.value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cell_accounts_are_independent_and_a_late_open_cannot_undo_close() {
        let store = RegisterStore::in_memory();
        let cell = Cell::new("cell-a");
        let account = AccountId::parse("012345678901").unwrap();
        let other = AccountId::parse("123456789012").unwrap();
        let records = AccountRecords::new(cell.clone(), store.clone());

        assert_eq!(records.current(&account).await.unwrap(), None);
        let opened = CellAccount { revision: NonZeroU64::new(1).unwrap(), state: CellAccountState::Open };
        assert_eq!(records.set(&account, 0, CellAccountState::Open).await.unwrap(), AccountEdit::Recorded(opened));
        assert_eq!(records.set(&account, 0, CellAccountState::Open).await.unwrap(), AccountEdit::Recorded(opened));
        assert_eq!(records.set(&other, 0, CellAccountState::Open).await.unwrap(), AccountEdit::Recorded(opened));
        let closed = CellAccount { revision: NonZeroU64::new(2).unwrap(), state: CellAccountState::Closed };
        assert_eq!(records.set(&account, 1, CellAccountState::Closed).await.unwrap(), AccountEdit::Recorded(closed));

        let restarted = AccountRecords::new(cell, store.clone());
        assert_eq!(restarted.set(&account, 0, CellAccountState::Open).await.unwrap(), AccountEdit::Conflict(Some(closed)));
        assert_eq!(restarted.set(&account, 1, CellAccountState::Closed).await.unwrap(), AccountEdit::Recorded(closed));
        assert_eq!(restarted.current(&other).await.unwrap(), Some(opened));
        assert_eq!(AccountRecords::new(Cell::new("cell-b"), store).current(&account).await.unwrap(), None);
        assert!(AccountId::parse("../../000000").is_err());
    }

    #[tokio::test]
    async fn cell_account_pages_are_exclusive_and_read_each_returned_revision() {
        let store = RegisterStore::in_memory();
        let home = AccountId::parse("111111111111").unwrap();
        let first = AccountId::parse("012345678901").unwrap();
        let second = AccountId::parse("234567890123").unwrap();
        let other_cell = AccountId::parse("000000000001").unwrap();
        let records = AccountRecords::new(Cell::new("cell-a"), store.clone());
        let other = AccountRecords::new(Cell::new("cell-b"), store);
        other.set(&other_cell, 0, CellAccountState::Open).await.unwrap();
        records.set(&second, 0, CellAccountState::Open).await.unwrap();
        records.set(&first, 0, CellAccountState::Closed).await.unwrap();

        let first_page = records.list(&home, None, 1).await.unwrap();
        assert_eq!(first_page.accounts, vec![(first.clone(), CellAccount {
            revision: NonZeroU64::MIN, state: CellAccountState::Closed,
        })]);
        assert_eq!(first_page.next_after.as_ref(), Some(&first));

        records.set(&second, 1, CellAccountState::Closed).await.unwrap();
        let last_page = records.list(&home, first_page.next_after.as_ref(), 1).await.unwrap();
        assert_eq!(last_page.accounts, vec![(second.clone(), CellAccount {
            revision: NonZeroU64::new(2).unwrap(), state: CellAccountState::Closed,
        })]);
        assert_eq!(last_page.next_after, None);

        let empty = records.list(&home, Some(&second), 0).await.unwrap();
        assert!(empty.accounts.is_empty());
        assert_eq!(empty.next_after, None);
        assert_eq!(records.list(&home, None, 0).await.unwrap().accounts.len(), 2);
        assert_eq!(records.list(&home, None, MAX_PAGE_SIZE + 1).await.unwrap_err().code,
            crate::errors::CELL_ACCOUNT_PAGE_SIZE);
    }

    #[tokio::test]
    async fn unreadable_cell_account_fails_the_page() {
        let store = RegisterStore::in_memory();
        let cell = Cell::new("cell-a");
        let home = AccountId::parse("111111111111").unwrap();
        let account = AccountId::parse("012345678901").unwrap();
        let key = CellAccount::key(cell.as_str(), &account).unwrap();
        store.create(key.as_str(), "invalid register bytes").await.unwrap();
        let records = AccountRecords::new(cell, store);

        assert!(records.current(&account).await.is_err());
        assert!(records.list(&home, None, 1).await.is_err());
    }
}
