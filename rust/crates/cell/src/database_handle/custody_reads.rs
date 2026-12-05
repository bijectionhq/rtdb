mod inventory;
pub use inventory::HeldOccurrence;
pub mod settlement;

use rtdb_fold_persisted::meta::FoldMetaView;
use std::{collections::BTreeSet, sync::Arc};

use rtdb_keys::plaintext_delivery::erased_under_view;
use super::read_capture::CapturedHead;
use rtdb_fold_persisted::{meta::FoldMeta, snapshot::Snapshot};
use rtdb_format::protected_row::CustodyPayload;
use rtdb_unit_store::crypt::CustodyVault;
use {rtdb_value::{error::{Anomaly, Result}, ordered::StructFields, value::Value}, rtdb_fold_persisted::custody_release::CustodyGroupId};

/// Read authority for the custody keys of one database's fork family.
pub struct CustodyReadKeys(CustodyVault);

impl From<CustodyVault> for CustodyReadKeys {
    fn from(vault: CustodyVault) -> Self {
        Self(vault)
    }
}

impl CustodyReadKeys {
    pub fn at(self, captured: &CapturedHead) -> Option<ProtectedRows> {
        let head = captured.fold();
        let meta = &head.meta;
        meta.has_custody_groups().then(|| ProtectedRows {
            meta: Arc::clone(meta),
            snapshot: head.snapshot.clone(),
            vault: self.0.with_origins(meta.custody_origins()),
        })
    }

    pub async fn check_delivery(self, captured: &CapturedHead, groups: &BTreeSet<CustodyGroupId>) -> Result<()> {
        let head = captured.fold();
        let vault = self.0.with_origins(head.meta.custody_origins());
        for &group in groups {
            if !head.meta.custody_group_live(group)? {
                return Err(erased_under_view());
            }
            vault.check_readable(group).await?;
        }
        Ok(())
    }

    pub async fn check_release(self, captured: &CapturedHead, groups: &BTreeSet<CustodyGroupId>) -> Result<()> {
        let head = captured.fold();
        let vault = self.0.with_origins(head.meta.custody_origins());
        for &group in groups {
            vault.check_readable(group).await?;
        }
        Ok(())
    }

    pub async fn open_inherited(&self, group: CustodyGroupId, stored: &CustodyPayload) -> Result<StructFields<Value>> {
        let clear = self.0.open(group, stored.binding, &stored.envelope).await?;
        serde_json::from_slice(&clear.bytes).map_err(payload_error)
    }
}

/// Custody liveness and key lookup pinned to the same fold and snapshot.
#[derive(Clone)]
pub struct ProtectedRows {
    meta: Arc<FoldMeta>,
    snapshot: Snapshot,
    vault: CustodyVault,
}

impl ProtectedRows {
    pub async fn open(
        &self, group: CustodyGroupId, binding: [u8; 32], envelope: &[u8],
        charge: impl FnOnce(usize) -> Result<()> + Send,
    ) -> Result<Option<StructFields<Value>>> {
        if !self.meta.custody_group_live(group)? { return Ok(None); }
        let clear = match self.vault.open(group, binding, envelope).await {
            Ok(clear) => clear,
            Err(error) if error.code == erased_under_view().code => {
                if let Err(unexplained) = self.meta.explain_missing_key(false, Some(group)) {
                    let remasked = self.snapshot.remasked().await?;
                    if !remasked.is_some_and(|remasked| remasked.revoked_groups().contains(&group)) {
                        return Err(unexplained);
                    }
                }
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        charge(clear.bytes.len())?;
        serde_json::from_slice(&clear.bytes).map(Some).map_err(payload_error)
    }
}

fn payload_error(error: serde_json::Error) -> Anomaly {
    Anomaly::fault("rtdb/custody-payload", error.to_string())
}
