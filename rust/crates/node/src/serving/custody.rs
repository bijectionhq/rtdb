use std::{collections::BTreeSet, sync::Arc};

use rtdb_crypt::CustodyVault;
use rtdb_index::{fold_meta::FoldMeta, head::HeadState};
use rtdb_storage::cache::BufferPool;
use rtdb_tx::transact::{CustodyGroupId, CustodyPayload};
use rtdb_types::{Anomaly, Result, StructFields, Timestamp, Value};

pub(crate) use rtdb_tx::transact::prepare_custody as prepare;

pub(crate) async fn open(vault: &CustodyVault, group: [u8; 16], stored: &CustodyPayload) -> Result<StructFields<Value>> {
    let clear = vault.open(group, stored.binding, &stored.envelope).await?;
    serde_json::from_slice(&clear.bytes).map_err(payload_error)
}

/// Protected cells are ciphertext in the files; until the scan opens them, a read over a database
/// with custody groups refuses rather than build a decrypted copy per cut.
pub(crate) fn protected_scan_pending() -> Anomaly {
    Anomaly::unsupported("rtdb/row-custody-scan", "Protected rows are not yet opened by the scan")
}

pub(crate) async fn check_delivery(meta: &FoldMeta, vault: &CustodyVault, groups: &BTreeSet<CustodyGroupId>) -> Result<()> {
    for &group in groups {
        if !meta.custody_group_live(group)? {
            return Err(rtdb_crypt::erased_under_view());
        }
        vault.check_readable(group).await?;
    }
    Ok(())
}

pub(crate) async fn reconcile_revocations(
    head: &HeadState, storage: &Arc<BufferPool>, vault: &CustodyVault, now: Timestamp,
) -> Result<()> {
    for (group, basis) in head.meta.custody_revocations() {
        let deadline = super::reads::batch_time(head, storage, basis.position()).await?;
        vault.retire(group, deadline.0).await?;
        if now >= deadline && head.meta.custody_releases_drained(group) {
            vault.destroy(group).await?;
        }
    }
    Ok(())
}

fn payload_error(error: serde_json::Error) -> Anomaly {
    Anomaly::fault("rtdb/custody-payload", error.to_string())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use rtdb_crypt::LocalKms;
    use sha2::{Digest, Sha256};
    use rtdb_tx::transact::{Cell, CustodyPlacement, Op, Row, Transact, Window};
    use rtdb_types::{EntityId, TableRef};
    use uuid::Uuid;

    use super::*;

    #[tokio::test]
    async fn placement_preparation_commits_the_exact_binary_carrier_and_link() {
        let group = [5; 16];
        let vault = CustodyVault::new(Uuid::from_bytes([4; 16]), Arc::new(LocalKms::new(|| 11)));
        vault.create(group).await.unwrap();
        let carrier = b"independently sealed destination";
        let link = b"independently sealed link";
        let mut request = Transact {
            key: vec![1; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::PlaceCustodyRow {
                table: TableRef::new("public", "documents"),
                row: Row {
                    id: EntityId::Integer(1), valid: None, custody_group: Some(group), custody_payload: None,
                    cells: StructFields::from([
                        ("carrier".into(), Cell::Value(Value::Binary(carrier.to_vec()))),
                        ("link".into(), Cell::Value(Value::Binary(link.to_vec()))),
                    ]),
                    protected_columns: vec!["carrier".into(), "link".into()],
                },
                placement: CustodyPlacement {
                    placement_id: [6; 16], reservation: Some([7; 32]), derived: None, carrier_column: "carrier".into(),
                    link_column: Some("link".into()), commitments: None,
                },
            }],
            otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None,
        };
        let logical = request.logical_sha256().unwrap();
        prepare(&mut request, &vault).await.unwrap();
        assert_eq!(request.custody_request_digest, Some(logical));
        let Op::PlaceCustodyRow { row, placement, .. } = &request.ops[0] else { unreachable!() };
        let commitments = placement.commitments.unwrap();
        assert_eq!(commitments.carrier_sha256, <[u8; 32]>::from(Sha256::digest(carrier)));
        assert_eq!(commitments.link_sha256, Some(Sha256::digest(link).into()));
        assert!(row.cells.is_empty());
        let payload = open(&vault, group, row.custody_payload.as_ref().unwrap()).await.unwrap();
        assert_eq!(payload.get("carrier"), Some(&Value::Binary(carrier.to_vec())));
        assert_eq!(payload.get("link"), Some(&Value::Binary(link.to_vec())));
    }

    #[tokio::test]
    async fn prepare_leaves_request_unsealed_when_a_later_row_is_erased() {
        let incarnation = [11; 16];
        let live_group = [12; 16];
        let erased_group = [13; 16];
        let table = TableRef::new("public", "documents");
        let vault = CustodyVault::new(Uuid::from_bytes(incarnation), Arc::new(LocalKms::new(|| 10)));
        vault.create(live_group).await.unwrap();
        vault.create(erased_group).await.unwrap();
        vault.retire(erased_group, 0).await.unwrap();
        vault.destroy(erased_group).await.unwrap();

        let row = |id: i64, group: [u8; 16], text: &str| Row {
            id: EntityId::Integer(id), valid: None,
            cells: StructFields::from([("private".into(), Cell::Value(Value::Utf8(text.into())))]),
            custody_group: Some(group), protected_columns: vec!["private".into()], custody_payload: None,
        };
        let mut request = Transact {
            key: vec![1; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(),
            ops: vec![Op::Put {
                table, if_absent: false,
                rows: vec![row(1, live_group, "first"), row(2, erased_group, "second")],
            }],
            otherwise: Vec::new(), requires: Vec::new(),
            custody_request_digest: None, request_memory: None,
        };
        let expected_digest = request.logical_sha256().unwrap();

        prepare(&mut request, &vault).await.unwrap();

        assert_eq!(request.custody_request_digest, Some(expected_digest));
        let [Op::Put { rows, .. }] = request.ops.as_slice() else { panic!("expected put"); };
        assert_eq!(rows.len(), 2);
        for (row, expected) in rows.iter().zip(["first", "second"]) {
            assert!(row.custody_payload.is_none());
            assert!(matches!(row.cells.get("private"), Some(Cell::Value(Value::Utf8(text))) if text == expected));
        }
    }
}
