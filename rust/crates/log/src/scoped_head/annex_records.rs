//! Immutable bytes reached by a keeper head annex.

use sha2::{Digest, Sha256};

use super::*;
use crate::head_annex::{ControlDigest, ControlKind, NeutralDigest};

const NEUTRAL: &[u8] = b"rtdb/annex-neutral/v1\0";

pub fn control_record_key(db: &DbRef, digest: Digest32) -> String {
    format!("{}/annex/{}", head_key(db), rtdb_value::ordered_hex::hex_bytes(&digest))
}

/// Opens the exact content-addressed body selected by a head.
pub fn checked_control_body(bytes: Bytes, control: ControlDigest) -> ReadResult<Bytes> {
    let found: Digest32 = Sha256::digest(&bytes).into();
    if found != control.digest || bytes.first() != Some(&(control.kind as u8)) {
        return Err(Refusal::Corrupted);
    }
    Ok(bytes.slice(1..))
}

impl ScopedHeadRegisters {
    async fn create_annex_record(&self, db: &DbRef, bytes: Bytes) -> Result<Digest32, RegisterError> {
        let digest = Sha256::digest(&bytes).into();
        let key = control_record_key(db, digest);
        match self.store.put_if(&key, bytes.clone(), Condition::Absent).await {
            Ok(_) => Ok(digest),
            Err(RegisterError::Lost | RegisterError::Ambiguous) => {
                match self.store.get(&key).await? {
                    Some((existing, _)) if existing == bytes => Ok(digest),
                    Some(_) => Err(malformed()),
                    None => Err(RegisterError::Ambiguous),
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn open_annex_record(&self, db: &DbRef, digest: Digest32) -> Result<Bytes, RegisterError> {
        let (bytes, _) = self.store.get(&control_record_key(db, digest)).await?.ok_or(RegisterError::Busy)?;
        let found: Digest32 = Sha256::digest(&bytes).into();
        if found != digest { return Err(malformed()); }
        Ok(bytes)
    }

    pub(crate) async fn prepare_control(
        &self, db: &DbRef, kind: ControlKind, body: Bytes,
    ) -> Result<ControlDigest, RegisterError> {
        let mut bytes = Vec::with_capacity(body.len() + 1);
        bytes.push(kind as u8);
        bytes.extend_from_slice(&body);
        let digest = self.create_annex_record(db, bytes.into()).await?;
        Ok(ControlDigest { kind, digest })
    }

    pub(crate) async fn open_control(&self, db: &DbRef, control: ControlDigest) -> Result<Bytes, RegisterError> {
        let bytes = self.open_annex_record(db, control.digest).await?;
        checked_control_body(bytes, control).map_err(|_| malformed())
    }

    pub async fn read_control_record(&self, db: &DbRef, annex: &[u8], kind: ControlKind) -> ReadResult<Bytes> {
        let annex = HeadAnnex::decode(annex).ok_or(Refusal::Corrupted)?;
        let Some(control) = annex.control_digest else {
            return if kind == ControlKind::Standing { Ok(annex.control) } else { Err(Refusal::InvalidBasis) };
        };
        if control.kind != kind { return Err(Refusal::InvalidBasis); }
        self.open_control(db, control).await.map_err(read_error)
    }

    pub(crate) async fn open_annex(&self, db: &DbRef, encoded: &[u8]) -> Result<HeadAnnex, RegisterError> {
        let mut annex = HeadAnnex::decode(encoded).ok_or_else(malformed)?;
        if let Some(neutral) = annex.neutral_digest {
            let bytes = self.open_annex_record(db, neutral.digest).await?;
            annex.open_neutral(bytes.strip_prefix(NEUTRAL).ok_or_else(malformed)?).ok_or_else(malformed)?;
            if neutral.pending_append != annex.row_deadline_append.is_some() { return Err(malformed()); }
        }
        Ok(annex)
    }

    pub(crate) async fn encode_annex(&self, db: &DbRef, annex: &mut HeadAnnex) -> Result<Bytes, RegisterError> {
        if annex.control_digest.is_some() {
            annex.neutral_digest = if annex.row_deadline_append.is_some() || !annex.lineage_stamps.is_empty() {
                let mut bytes = NEUTRAL.to_vec();
                annex.append_neutral(&mut bytes);
                let digest = self.create_annex_record(db, bytes.into()).await?;
                Some(NeutralDigest { digest, pending_append: annex.row_deadline_append.is_some() })
            } else {
                None
            };
        }
        Ok(annex.encode())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deadline::RowDeadlineAppend;

    #[tokio::test]
    async fn bounded_annex_opens_large_neutral_state_and_rejects_a_swapped_control_kind() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = DbRef {
            cell: logkeeper_contract::CellId::new("cell").unwrap(),
            pool: logkeeper_testkit::test_pool("pool"),
            db: logkeeper_contract::DbId(1),
        };
        let control = registers.prepare_control(&db, ControlKind::Standing, Bytes::from_static(b"suspended")).await.unwrap();
        let mut annex = HeadAnnex::default();
        annex.control_digest = Some(control);
        annex.row_deadline_append = RowDeadlineAppend::new(Lsn(7), [2; 32], RowDeadlineRoots::default());
        for namespace in 1..=200 {
            annex.lineage_stamps.insert([namespace; 32]);
        }
        let encoded = registers.encode_annex(&db, &mut annex).await.unwrap();
        assert_eq!(registers.open_annex(&db, &encoded).await.unwrap(), annex);
        assert_eq!(registers.open_control(&db, control).await.unwrap().as_ref(), b"suspended");
        let swapped = ControlDigest { kind: ControlKind::Move, ..control };
        assert!(registers.open_control(&db, swapped).await.is_err());
        let missing = ControlDigest { digest: [0; 32], ..control };
        assert_eq!(registers.open_control(&db, missing).await.unwrap_err(), RegisterError::Busy);
    }
}
