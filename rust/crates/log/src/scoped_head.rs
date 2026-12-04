use std::sync::Arc;

use bytes::Bytes;
use logkeeper::{Condition, RegisterError, RegisterStore, Tag, head_key};
use logkeeper_contract::{BoxFuture, DbRef, Head, HeadRecord, ReadResult, Refusal, SegmentId, Versioned};

const TAG: &[u8] = b"rtdb/head-scope/v1\0";

tokio::task_local! {
    pub(crate) static ROLLING_FROM: SegmentId;
}

pub struct ScopedHeadRegisters {
    store: Arc<dyn RegisterStore>,
}

impl ScopedHeadRegisters {
    pub fn new(store: Arc<dyn RegisterStore>) -> Self { Self { store } }

    pub async fn read(&self, db: &DbRef) -> ReadResult<(Versioned<Head>, u64)> {
        let key = head_key(db);
        let (bytes, _) = self.store.get(&key).await.map_err(|error| match error {
            RegisterError::Busy => Refusal::Busy,
            _ => Refusal::Unreachable,
        })?.ok_or(Refusal::NotFound)?;
        let (record, epoch, _) = decode(&bytes).ok_or(Refusal::Corrupted)?;
        if record.db != *db { return Err(Refusal::Corrupted); }
        Ok((Versioned { version: record.version, value: record.head }, epoch))
    }
}

/// The Logkeeper head and RTDB's writer installation epoch are written by one conditional put.
fn decode(bytes: &[u8]) -> Option<(HeadRecord, u64, &[u8])> {
    let (encoded_epoch, record) = bytes.strip_prefix(TAG)?.split_at_checked(8)?;
    let epoch = u64::from_be_bytes(encoded_epoch.try_into().ok()?);
    let head = HeadRecord::decode(record)?;
    let valid = epoch > 0 && epoch <= head.version.0
        && (matches!(head.head, Head::Hot { .. }) || epoch == head.version.0);
    valid.then_some((head, epoch, record))
}

pub fn decode_head_record(bytes: &[u8]) -> Option<HeadRecord> {
    decode(bytes).map(|(record, _, _)| record)
}

fn encode(epoch: u64, record: &[u8]) -> Bytes {
    let mut bytes = Vec::with_capacity(TAG.len() + 8 + record.len());
    bytes.extend_from_slice(TAG);
    bytes.extend_from_slice(&epoch.to_be_bytes());
    bytes.extend_from_slice(record);
    bytes.into()
}

fn malformed() -> RegisterError { RegisterError::Failed("Invalid RTDB head register".into()) }

impl RegisterStore for ScopedHeadRegisters {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<(Bytes, Tag)>, RegisterError>> {
        Box::pin(async move {
            let Some((bytes, tag)) = self.store.get(key).await? else { return Ok(None) };
            let (_, _, raw) = decode(&bytes).ok_or_else(malformed)?;
            Ok(Some((Bytes::copy_from_slice(raw), tag)))
        })
    }

    fn put<'a>(&'a self, key: &'a str, bytes: Bytes, condition: Condition) -> BoxFuture<'a, Result<Tag, RegisterError>> {
        Box::pin(async move {
            let next = HeadRecord::decode(&bytes).ok_or_else(malformed)?;
            if key != head_key(&next.db) { return Err(malformed()); }
            let roll = ROLLING_FROM.try_with(|segment| *segment).ok();
            let epoch = match (roll, &condition, &next.head) {
                (Some(segment), Condition::Matches(expected), Head::Hot { writer, .. }) => {
                    let Some((before, tag)) = self.store.get(key).await? else { return Err(RegisterError::Lost) };
                    if &tag != expected { return Err(RegisterError::Lost); }
                    let (before, epoch, _) = decode(&before).ok_or_else(malformed)?;
                    if before.db != next.db || !matches!(before.head, Head::Hot { segment: from, writer: previous, .. } if from == segment && previous == *writer) {
                        return Err(RegisterError::Lost);
                    }
                    epoch
                }
                (Some(_), _, _) => return Err(malformed()),
                (None, _, _) => next.version.0,
            };
            self.store.put(key, encode(epoch, &bytes), condition).await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper::MemoryRegisters;
    use logkeeper_contract::{CellId, DbId, EMPTY_CHAIN, HeadVersion, Lsn, PoolId, RootBasis};

    #[tokio::test]
    async fn an_old_head_without_a_writer_installation_epoch_is_refused() {
        let store = Arc::new(MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = DbRef { cell: CellId::new("c").unwrap(), pool: PoolId::new("p").unwrap(), db: DbId(1) };
        let record = HeadRecord {
            db: db.clone(), version: HeadVersion(1), nonce: 0,
            head: Head::Cold { root: Bytes::new(), through: Lsn(0), chain: EMPTY_CHAIN, basis: RootBasis::Empty, last_masking: Lsn(0) },
        };
        let bytes = Bytes::from(record.bytes());
        store.put(&head_key(&db), bytes, Condition::Absent).await.unwrap();
        assert_eq!(registers.read(&db).await, Err(Refusal::Corrupted));
    }
}
