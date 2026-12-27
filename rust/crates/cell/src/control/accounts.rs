//! Control's side of the provider accounts in which the cell runs pools: which of them get node certificates.

use rtdb_domain::cell_account::{AccountEdit, AccountId, CellAccountState};

use super::*;

impl ControlPlane {
    /// The account that owns the cell. A cell that manages no other accounts has none configured.
    fn home_account(&self) -> Result<&AccountId> {
        self.home_account.as_ref().ok_or_else(|| Anomaly::from_code(
            rtdb_cell_registers::errors::EXTENSION_UNSUPPORTED.kind.code(), "This cell does not manage cell accounts",
        ))
    }

    pub(super) async fn admin_set_account(
        &self, operator: &AdminCall, account: String, expected_revision: u64, state: CellAccountState,
    ) -> Result<Reply> {
        let named = AccountId::parse(&account)?;
        let home = self.home_account()?;
        self.require_operator(operator).await?;
        Ok(match self.desk.set_cell_account(home, &named, expected_revision, state).await? {
            AccountEdit::Recorded(record) => Reply::AccountRecorded { account, record },
            AccountEdit::Conflict(current) => Reply::AccountMoved { account, current },
        })
    }

    pub(super) async fn admin_list_accounts(&self, after: Option<String>, limit: u32) -> Result<Reply> {
        let after = after.as_deref().map(AccountId::parse).transpose()?;
        let page = self.desk.list_cell_accounts(self.home_account()?, after.as_ref(), limit).await?;
        Ok(Reply::Accounts {
            accounts: page.accounts.into_iter().map(|(account, record)| (account.as_str().to_owned(), record)).collect(),
            next_after: page.next_after.map(|account| account.as_str().to_owned()),
        })
    }
}
