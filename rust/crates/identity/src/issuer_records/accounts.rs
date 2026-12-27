//! The cell's account authority. Control publishes one permanent register per cell account.

#[path = "accounts_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod accounts_step;
use accounts_step as step;

use async_trait::async_trait;
use rtdb_register_schema::register::{GrantClass, RegisterFamily, RegisterKey, WriteDiscipline};
use rtdb_store::register::{Cell, NumberedEdit, Register, RegisterStore, decode_envelope};
use rtdb_value::error::{Anomaly, Result};
use rtdb_domain::cell_account::{AccountEdit, AccountId, CellAccount, CellAccountPage, CellAccountState};

pub const CELL_ACCOUNTS: RegisterFamily = RegisterFamily::new(
    GrantClass::CellAdmin,
    WriteDiscipline::Cas,
    rtdb_register_schema::register_owner!(),
    // The durable family name is part of every account's register key.
    "member-account",
    1,
);

use step::MAX_PAGE_SIZE;

fn listed_account(key: &str, prefix: &str, home: &AccountId) -> Option<AccountId> {
    let start = step::suffix_start(key.as_bytes(), prefix.as_bytes())?;
    let account = AccountId::parse(key.get(start..)?).ok()?;
    let is_home = &account == home;
    step::listed(account, is_home)
}

pub fn account_key(cell: &str, account: &AccountId) -> Result<RegisterKey> {
    CELL_ACCOUNTS.key(cell, &[account.as_str()])
}

pub fn decode_account(bytes: &[u8]) -> Result<CellAccount> {
    decode_envelope(CELL_ACCOUNTS.format(), bytes)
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
        let key = account_key(self.cell.as_str(), account)?;
        let edit = self.register.edit_numbered(
            &key, expected, |record| record.revision.get(), |record| record.state == state, |_, revision| CellAccount { revision, state },
        ).await?;
        Ok(match edit {
            NumberedEdit::Recorded(record) => AccountEdit::Recorded(record),
            NumberedEdit::Moved(current) => AccountEdit::Conflict(current),
        })
    }

    /// Reads the current values of at most `limit` permanent registers strictly after `after`.
    pub async fn list(&self, home: &AccountId, after: Option<&AccountId>, limit: u32) -> Result<CellAccountPage> {
        let limit = step::page_limit(limit).ok_or_else(|| Anomaly::from_code(
            crate::issuer_records::errors::CELL_ACCOUNT_PAGE_SIZE, format!("Cell account page size exceeds {MAX_PAGE_SIZE}"),
        ))?;
        let prefix = self.register.prefix(self.cell.as_str(), &[])?;
        let after = after.map(|account| account_key(self.cell.as_str(), account)).transpose()?;
        let listed = self.register.list_page(&prefix, after.as_ref().map(RegisterKey::as_str), limit).await?;
        let account_of = |key: &String| {
            listed_account(key, prefix.as_str(), home)
                .ok_or_else(|| Anomaly::from_code(crate::issuer_records::errors::CELL_ACCOUNT_RECORD,
                    "Invalid key in the cell's cell account registers"))
        };
        let next_after = listed.resume().map(account_of).transpose()?;
        let keys = listed.into_items();
        let mut accounts = Vec::with_capacity(keys.len());
        for key in keys {
            let account = account_of(&key)?;
            let record = self.current(&account).await?.ok_or_else(|| {
                Anomaly::from_code(crate::issuer_records::errors::CELL_ACCOUNT_RECORD, "Listed cell account register is missing")
            })?;
            accounts.push((account, record));
        }
        Ok(CellAccountPage { accounts, next_after })
    }
}

#[async_trait]
impl CellAccountSource for AccountRecords {
    async fn current(&self, account: &AccountId) -> Result<Option<CellAccount>> {
        let key = account_key(self.cell.as_str(), account)?;
        Ok(self.register.read(&key).await?.map(|tagged| tagged.value))
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::*;

    #[test]
    fn only_a_member_key_under_the_cell_prefix_can_resume_a_page() {
        let home = AccountId::parse("111111111111").unwrap();
        let other = AccountId::parse("012345678901").unwrap();
        assert_eq!(listed_account("a/012345678901", "a/", &home), Some(other));
        for key in ["a", "a/", "b/012345678901", "a/111111111111", "a/☃"] {
            assert_eq!(listed_account(key, "a/", &home), None);
        }
    }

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
            crate::issuer_records::errors::CELL_ACCOUNT_PAGE_SIZE);
    }

    #[tokio::test]
    async fn unreadable_cell_account_fails_the_page() {
        let store = RegisterStore::in_memory();
        let cell = Cell::new("cell-a");
        let home = AccountId::parse("111111111111").unwrap();
        let account = AccountId::parse("012345678901").unwrap();
        let key = account_key(cell.as_str(), &account).unwrap();
        store.create(key.as_str(), "invalid register bytes").await.unwrap();
        let records = AccountRecords::new(cell, store);

        assert!(records.current(&account).await.is_err());
        assert!(records.list(&home, None, 1).await.is_err());
    }
}
