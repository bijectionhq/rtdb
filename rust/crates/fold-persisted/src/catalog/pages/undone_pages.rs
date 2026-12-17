//! A restore's undone receipt set as content-addressed pages: the authenticated durable evidence its `Restored` section
//! names by digest and size ([`UndoneReceiptSet`]), so the section stays one bounded record however many receipts the
//! restore undid (`spec/history.allium` `UndoneReceiptSetIsAuthenticated`).
//!
//! The set is canonical, ascending and distinct by iid, and packed in that order into leaves of at most [`LEAF_RECEIPTS`]
//! receipts under branches of at most [`BRANCH_CHILDREN`] children, beneath one root page recording the format, the height
//! and the size. Every page is read by the digest its parent names, so no page can be swapped, dropped or shortened; a
//! reader also refuses a leaf out of order across a page boundary and a total that differs from the root's and the
//! section's size. It never folds a short set.

use std::{collections::BTreeMap, sync::Arc};

use bytes::Bytes;
use rtdb_blob::key::ObjectKey;
use rtdb_history::lineage::{UndoneReceipt, UndoneReceiptSet, check_undone_receipts};
use rtdb_keys::lineage::ObjectNameKey;
use rtdb_layout::FIXED;
use rtdb_store::ObjectRead;
use rtdb_unit_store::{unit_name::UnitName, unit_store::UnitStore};
use rtdb_value::{coord::SpaceId, error::{Anomaly, Result}, hash::Digest};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{PageStore, decode, encode, hex, sha256};

/// The receipts one leaf holds at most.
const LEAF_RECEIPTS: usize = 4096;
/// The children one branch names at most.
const BRANCH_CHILDREN: usize = 4096;
const UNDONE_FORMAT: u32 = 1;

#[derive(Serialize, Deserialize)]
enum UndonePage {
    Leaf(Vec<UndoneReceipt>),
    Branch(Vec<Digest>),
    Root { format: u32, count: u64, height: u8, top: Digest },
}

fn undone_key(catalog_id: SpaceId, names: &ObjectNameKey, digest: &Digest) -> Result<ObjectKey> {
    ObjectKey::new(format!("catalog/{}/undone-{}", hex(&catalog_id.0), hex(&names.name(digest))))
        .map_err(|error| Anomaly::from_code(crate::errors::PAGE_KEY, error.to_string()))
}

fn mismatch(message: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::UNDONE_SET_MISMATCH, message)
}

/// Packs the canonical `undone` set into its pages, emitting each with its digest, and returns its reference; `None` for an
/// empty set, which a `Restored` section does not name.
pub(super) fn encode_set(undone: &[UndoneReceipt], mut emit: impl FnMut(Digest, Bytes)) -> Result<Option<UndoneReceiptSet>> {
    check_undone_receipts(undone)?;
    if undone.is_empty() {
        return Ok(None);
    }
    let mut level = undone.chunks(LEAF_RECEIPTS).map(|leaf| {
        let bytes = encode(&UndonePage::Leaf(leaf.to_vec()))?;
        let digest = sha256(&bytes);
        emit(digest, bytes);
        Ok(digest)
    }).collect::<Result<Vec<_>>>()?;
    let mut height = 0u8;
    while level.len() > 1 {
        height = height.checked_add(1).ok_or_else(|| mismatch("An undone receipt set is too tall"))?;
        level = level.chunks(BRANCH_CHILDREN).map(|children| {
            let bytes = encode(&UndonePage::Branch(children.to_vec()))?;
            let digest = sha256(&bytes);
            emit(digest, bytes);
            Ok(digest)
        }).collect::<Result<Vec<_>>>()?;
    }
    let count = u64::try_from(undone.len()).map_err(|_| mismatch("An undone receipt set is too large"))?;
    let root = encode(&UndonePage::Root { format: UNDONE_FORMAT, count, height, top: level[0] })?;
    let digest = sha256(&root);
    emit(digest, root);
    Ok(Some(UndoneReceiptSet { digest, count }))
}

/// Persists the canonical `undone` set of a restore of `database` before the append that names it, and returns its reference
/// and the object keys the log tail claims until a checkpoint folds the restore.
pub(super) async fn write_set(
    database: Uuid, undone: &[UndoneReceipt], names: &ObjectNameKey, store: &Arc<UnitStore>,
) -> Result<Option<(UndoneReceiptSet, Vec<ObjectKey>)>> {
    let mut pages = BTreeMap::new();
    let Some(set) = encode_set(undone, |digest, bytes| { pages.entry(digest).or_insert(bytes); })? else {
        return Ok(None);
    };
    let catalog_id = super::database_id(database);
    let mut keys = Vec::with_capacity(pages.len());
    for (digest, bytes) in pages {
        let key = undone_key(catalog_id, names, &digest)?;
        store.put_unit(&UnitName::new(key.clone())?, &FIXED, bytes).await?;
        keys.push(key);
    }
    Ok(Some((set, keys)))
}

fn read_pages<'a>(
    store: &'a PageStore, catalog_id: SpaceId, digest: Digest, height: u8, undone: &'a mut Vec<UndoneReceipt>,
) -> std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let key = undone_key(catalog_id, &store.names, &digest)?;
        let bytes = store.objects.read_object(&key, ObjectRead::Expecting(&digest)).await?;
        match (decode(&bytes)?, height) {
            (UndonePage::Leaf(leaf), 0) => {
                if leaf.is_empty() || leaf.len() > LEAF_RECEIPTS {
                    return Err(mismatch("An undone receipt leaf has invalid bounds"));
                }
                if undone.last().is_some_and(|last| last.iid >= leaf[0].iid) {
                    return Err(mismatch("An undone receipt leaf is out of order across a page boundary"));
                }
                check_undone_receipts(&leaf)?;
                undone.extend(leaf);
            }
            (UndonePage::Branch(children), height) if height > 0 => {
                if children.is_empty() || children.len() > BRANCH_CHILDREN {
                    return Err(mismatch("An undone receipt branch has invalid bounds"));
                }
                for child in children {
                    read_pages(store, catalog_id, child, height - 1, undone).await?;
                }
            }
            _ => return Err(mismatch("An undone receipt page lies at the wrong height")),
        }
        Ok(())
    })
}

/// Reads the undone receipt set of a restore of `database` that `set` names, refusing any page whose digest, order or bounds
/// disagree, and a set whose size differs from the root's or the section's.
pub(super) async fn read_set(store: &PageStore, database: Uuid, set: UndoneReceiptSet) -> Result<Vec<UndoneReceipt>> {
    let catalog_id = super::database_id(database);
    let key = undone_key(catalog_id, &store.names, &set.digest)?;
    let bytes = store.objects.read_object(&key, ObjectRead::Expecting(&set.digest)).await?;
    let UndonePage::Root { format, count, height, top } = decode(&bytes)? else {
        return Err(mismatch("An undone receipt set does not begin with its root page"));
    };
    if format != UNDONE_FORMAT {
        return Err(mismatch("The undone receipt set uses an unknown page format"));
    }
    if count != set.count {
        return Err(mismatch("The undone receipt set's root disagrees with the restore's size"));
    }
    let mut undone = Vec::new();
    read_pages(store, catalog_id, top, height, &mut undone).await?;
    if u64::try_from(undone.len()).ok() != Some(count) {
        return Err(mismatch("The undone receipt set's pages disagree with its size"));
    }
    Ok(undone)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::id::Iid;

    fn receipts(n: u32) -> Vec<UndoneReceipt> {
        (0..n).map(|i| {
            let mut iid = [0; 16];
            iid[12..].copy_from_slice(&i.to_be_bytes());
            UndoneReceipt { iid: Iid(iid), position: u64::from(i) + 10, system_time: i64::from(i) + 1_000 }
        }).collect()
    }

    /// C08-4 (lane 08, unrun): a set larger than one leaf, and larger than one branch, packs into bounded pages whose root
    /// records its full size, and an empty set names no reference.
    #[test]
    fn an_undone_set_packs_into_bounded_pages_without_truncation() -> Result<()> {
        assert_eq!(encode_set(&[], |_, _| {})?, None);
        for n in [1, LEAF_RECEIPTS as u32, LEAF_RECEIPTS as u32 + 1, (LEAF_RECEIPTS * 3) as u32] {
            let mut pages = Vec::new();
            let set = encode_set(&receipts(n), |digest, bytes| pages.push((digest, bytes)))?.expect("a nonempty set");
            assert_eq!(set.count, u64::from(n));
            assert_eq!(pages.last().map(|(digest, _)| *digest), Some(set.digest), "the root page is emitted last");
            let leaves = pages.iter().filter(|(_, bytes)| matches!(decode(bytes), Ok(UndonePage::Leaf(_)))).count();
            assert_eq!(leaves, (n as usize).div_ceil(LEAF_RECEIPTS));
        }
        Ok(())
    }

    /// C08-4 negative control (lane 08, unrun): a set out of canonical order is refused before any page is emitted, and
    /// two sets differing by one receipt have different references, so a set shortened by the writer is a different set.
    #[test]
    fn an_undone_set_refuses_disorder_and_binds_its_members() -> Result<()> {
        let mut disordered = receipts(3);
        disordered.swap(0, 1);
        assert!(encode_set(&disordered, |_, _| panic!("no page for a refused set")).is_err());
        let full = encode_set(&receipts(LEAF_RECEIPTS as u32 + 1), |_, _| {})?;
        let short = encode_set(&receipts(LEAF_RECEIPTS as u32), |_, _| {})?;
        assert_ne!(full.map(|set| set.digest), short.map(|set| set.digest));
        Ok(())
    }
}
