//! Cell Control's permanent trust facts, keyed by authenticated Submit principal.

use std::{collections::BTreeSet, num::NonZeroUsize};

use rtdb_blob::{ChildCursor, ChildRequest, ChildTail};
use rtdb_value::{error::{Anomaly, Result}, hash::Digest, ordered_hex::hex_bytes};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{CasOutcome, Cell, ControlFamily, ControlRecords, Register, RegisterKey, RegisterPrefix};

const PAGE_LIMIT: NonZeroUsize = NonZeroUsize::new(1_000).unwrap();

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalPrincipalRevocation {
    cell: String,
    principal: Digest,
    revocation_id: Uuid,
}

impl TerminalPrincipalRevocation {
    pub fn cell(&self) -> &str { &self.cell }
    pub fn principal(&self) -> Digest { self.principal }
    pub fn revocation_id(&self) -> Uuid { self.revocation_id }
}

impl ControlRecords {
    fn revocations(&self) -> Register<TerminalPrincipalRevocation> {
        self.store().family(ControlFamily::TerminalPrincipalRevocation.declaration())
    }

    pub(crate) async fn revoke_principal(&self, cell: &Cell, principal: Digest) -> Result<TerminalPrincipalRevocation> {
        let register = self.revocations();
        let key = revocation_key(cell, principal)?;
        let proposed = TerminalPrincipalRevocation {
            cell: cell.as_str().to_owned(),
            principal,
            revocation_id: Uuid::new_v4(),
        };
        match register.create(&key, &proposed).await? {
            CasOutcome::Applied(_) => Ok(proposed),
            CasOutcome::Conflict => read_revocation(&register, cell, &key).await,
        }
    }

    /// Two complete strong scans of the create-only prefix agree at the boundary between the scans.
    /// The immutable rows may be read after that boundary.
    pub async fn terminal_principal_revocations(&self, cell: &Cell) -> Result<Vec<TerminalPrincipalRevocation>> {
        let register = self.revocations();
        let prefix = register.prefix(cell.as_str(), &[])?;
        let keys = scan(&register, &prefix).await?;
        if keys != scan(&register, &prefix).await? {
            return Err(unavailable("Terminal revocations changed during the scan"));
        }
        let mut rows = Vec::with_capacity(keys.len());
        for key in keys {
            rows.push(read_revocation(&register, cell, &key).await?);
        }
        Ok(rows)
    }
}

async fn scan(
    register: &Register<TerminalPrincipalRevocation>, prefix: &RegisterPrefix,
) -> Result<BTreeSet<RegisterKey>> {
    let mut keys = BTreeSet::new();
    let mut seen_tokens = BTreeSet::new();
    let mut cursor = None;
    loop {
        let page = register.list_children(prefix, ChildRequest { limit: PAGE_LIMIT, cursor }).await
            .map_err(|error| unavailable(format!("Cannot list terminal revocations: {error}")))?;
        if page.unreadable != 0 || page.missing_names || !page.child_prefixes.is_empty() {
            return Err(unavailable("The terminal revocation prefix has incomplete or invalid coverage"));
        }
        for key in page.keys {
            if !keys.insert(key) {
                return Err(unavailable("The terminal revocation scan repeated a key"));
            }
        }
        cursor = match page.tail {
            ChildTail::End => return Ok(keys),
            ChildTail::More(ChildCursor::Provider(token)) if seen_tokens.insert(token.as_str().to_owned()) => {
                Some(ChildCursor::Provider(token))
            }
            ChildTail::More(cursor @ ChildCursor::Local(_)) => Some(cursor),
            ChildTail::More(_) | ChildTail::Unknown => {
                return Err(unavailable("The terminal revocation scan has no advancing continuation"));
            }
        };
    }
}

async fn read_revocation(
    register: &Register<TerminalPrincipalRevocation>, cell: &Cell, key: &RegisterKey,
) -> Result<TerminalPrincipalRevocation> {
    let row = register.read(key).await
        .map_err(|error| unavailable(format!("Cannot verify a terminal revocation: {error}")))?
        .ok_or_else(|| unavailable("An observed terminal revocation disappeared"))?.value;
    if row.revocation_id.is_nil() || row.cell != cell.as_str() || revocation_key(cell, row.principal)? != *key {
        return Err(unavailable("A terminal revocation disagrees with its authenticated cell or key"));
    }
    Ok(row)
}

fn revocation_key(cell: &Cell, principal: Digest) -> Result<RegisterKey> {
    ControlFamily::TerminalPrincipalRevocation.key(cell.as_str(), &[&hex_bytes(&principal)])
}

fn unavailable(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(rtdb_store::errors::STORE, message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn concurrent_revocation_retries_return_one_identity_and_the_snapshot_is_cell_scoped() {
        let control = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let cell = Cell::new("cell-one");
        let other = Cell::new("cell-two");
        assert!(control.terminal_principal_revocations(&cell).await.unwrap().is_empty());

        let (first, retry) = tokio::join!(control.revoke_principal(&cell, [2; 32]), control.revoke_principal(&cell, [2; 32]));
        let first = first.unwrap();
        assert_eq!(first, retry.unwrap());
        assert!(!first.revocation_id().is_nil());
        let earlier = control.revoke_principal(&cell, [1; 32]).await.unwrap();
        let separate = control.revoke_principal(&other, [2; 32]).await.unwrap();
        assert_eq!(control.terminal_principal_revocations(&cell).await.unwrap(), [earlier, first]);
        assert_eq!(control.terminal_principal_revocations(&other).await.unwrap(), [separate]);
    }

    #[tokio::test]
    async fn snapshot_covers_multiple_pages_and_refuses_a_miskeyed_row() {
        let control = ControlRecords::on(rtdb_store::register::RegisterStore::in_memory());
        let cell = Cell::new("cell-one");
        let mut expected = Vec::new();
        for id in 0..=PAGE_LIMIT.get() {
            let mut principal = [0; 32];
            principal[..8].copy_from_slice(&(id as u64).to_be_bytes());
            expected.push(control.revoke_principal(&cell, principal).await.unwrap());
        }
        assert_eq!(control.terminal_principal_revocations(&cell).await.unwrap(), expected);

        let key = revocation_key(&cell, [0xff; 32]).unwrap();
        control.revocations().create(&key, &expected[0]).await.unwrap();
        assert_eq!(control.terminal_principal_revocations(&cell).await.unwrap_err().code, rtdb_store::errors::STORE);
    }
}
