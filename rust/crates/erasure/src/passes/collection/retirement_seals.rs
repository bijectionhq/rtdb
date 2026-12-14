//! The seals of what each retirement record (`retirements`) retires, beside it under `collection/punctures/`, which
//! collection writes before a record's first deletion and removes once its punctures are done.

use rtdb_unit_store::unit_store::UnitStore;
use rtdb_store::ObjectRead;
use rtdb_keys::names::LineageId;
use serde::{Deserialize, Serialize};

use super::*;
use rtdb_reclaim_ledger::{collection::COLLECTION_FORMAT, collection::PUNCTURES_PREFIX, collection::RETIRED_PREFIX, collection::malformed_retirement};

/// The prefix of `db`'s records' seals, which its disposal sweeps with its records.
pub(crate) fn seals_prefix(db: Uuid) -> String {
    format!("{PUNCTURES_PREFIX}/{}", db.simple())
}

/// The seals of what `record_key` retires, beside it under `collection/punctures/`.
fn seals_record(record_key: &ObjectKey) -> Result<Passthrough> {
    let name = record_key.as_str().strip_prefix(RETIRED_PREFIX).ok_or_else(malformed_retirement)?;
    Ok(Passthrough::collection(&format!("punctures{name}"))?)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Seals {
    format: u8,
    /// Each retired object sealed under a keyring: its name, lineage, keyring and object number.
    seals: Vec<(String, [u8; 16], [u8; 16], u16)>,
}

fn decode_seals(bytes: &[u8]) -> Result<Vec<(ObjectKey, UnitSeal)>> {
    let seals: Seals = serde_json::from_slice(bytes).map_err(|_| malformed_retirement())?;
    if seals.format != COLLECTION_FORMAT {
        return Err(Anomaly::from_code(rtdb_reclaim_ledger::errors::RETIREMENT_FORMAT,
            format!("Retirement seals format {} is not known to this node", seals.format)));
    }
    seals.seals.into_iter().map(|(name, lineage, keyring, object)| {
        Ok((ObjectKey::new(name)?, UnitSeal { lineage: LineageId(lineage), keyring, object }))
    }).collect()
}

/// The seals of the objects the record at `record_key` retires: read back when written already, otherwise what `read`
/// answers, written now. Written before the record's first deletion, so a pass that deleted its objects and failed before
/// puncturing them leaves the next pass what to puncture.
pub(crate) async fn seals(
    store: &UnitStore, record_key: &ObjectKey, read: impl std::future::Future<Output = Result<Vec<(ObjectKey, UnitSeal)>>>,
) -> Result<Vec<(ObjectKey, UnitSeal)>> {
    let record = seals_record(record_key)?;
    let key = record.key();
    match store.read_object(key, ObjectRead::Fresh).await {
        Ok(bytes) => return decode_seals(&bytes),
        Err(StorageError::MissingObject(_)) => {}
        Err(error) => return Err(error.into()),
    }
    let seals = read.await?;
    match record.write(store, encode_seals(&seals)?).await {
        Ok(_) => Ok(seals),
        // A concurrent pass wrote them first, perhaps after a deletion this pass's read missed: theirs stand.
        Err(StorageError::ConflictingObject(_)) => decode_seals(&store.read_object(key, ObjectRead::Fresh).await?),
        Err(error) => Err(error.into()),
    }
}

/// Visit sealed successors first so a retry can recover them from the original seals.
pub(super) fn settlement_order(mut recorded: Vec<ObjectKey>, seals: &[(ObjectKey, UnitSeal)]) -> Vec<ObjectKey> {
    let mut ordered: Vec<_> = seals.iter().map(|(key, _)| key)
        .filter(|key| !recorded.contains(key)).cloned().collect();
    ordered.append(&mut recorded);
    ordered
}

/// Removes the seals beside `record_key`, once their punctures are done and before the record goes.
pub(crate) async fn remove_seals(store: &UnitStore, record_key: &ObjectKey) -> Result<()> {
    rtdb_unit_store::passthrough::delete_missing_ok(store, seals_record(record_key)?.key()).await
}

fn encode_seals(seals: &[(ObjectKey, UnitSeal)]) -> Result<Bytes> {
    let encoded = Seals {
        format: COLLECTION_FORMAT,
        seals: seals.iter().map(|(name, seal)| (name.as_str().to_owned(), seal.lineage.0, seal.keyring, seal.object)).collect(),
    };
    Ok(Bytes::from(serde_json::to_vec(&encoded).map_err(|_| malformed_retirement())?))
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settlement_visits_sealed_successors_before_every_recorded_object() {
        let first = ObjectKey::new("first").unwrap();
        let second = ObjectKey::new("second").unwrap();
        let successor = ObjectKey::new("successor").unwrap();
        let seal = UnitSeal { lineage: LineageId([1; 16]), keyring: [2; 16], object: 3 };
        let seals = [(second.clone(), seal), (successor.clone(), seal)];
        let order = settlement_order(vec![first.clone(), second.clone()], &seals);
        assert_eq!(order, vec![successor, first, second]);
    }
}
