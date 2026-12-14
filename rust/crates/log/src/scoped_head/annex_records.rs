//! Immutable bytes reached by a keeper head annex.

use sha2::{Digest, Sha256};

use super::*;
use crate::head_annex::{ControlDigest, ControlKind, NeutralDigest};

const NEUTRAL: &[u8] = b"rtdb/annex-neutral/v1\0";

pub fn control_record_key(db: &DbRef, digest: Digest32) -> String {
    format!("{}/annex/{}", head_key(db), rtdb_value::ordered_hex::hex_bytes(&digest))
}

/// The cut's address binds the exact head revision, root, position, chain and committed annex.
fn parked_cut_key(db: &DbRef, expected: HeadVersion, root: Bytes, through: Lsn, chain: Digest32, annex: &Bytes) -> String {
    // The keeper may raise the masking mark when it certifies the cut. The cut is independent of that mark.
    let cut = Next::Park { root, through, chain, last_masking: Lsn(0) };
    let digest = SealEnvelope::new(db, expected, cut).with_annex(annex.clone()).digest();
    control_record_key(db, digest)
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
    async fn put_immutable(&self, key: &str, bytes: Bytes) -> Result<(), RegisterError> {
        match self.store.put_if(key, bytes.clone(), Condition::Absent).await {
            Ok(_) => Ok(()),
            Err(RegisterError::Lost | RegisterError::Ambiguous) => {
                match self.store.get(key).await? {
                    Some((existing, _)) if existing == bytes => Ok(()),
                    Some(_) => Err(malformed()),
                    None => Err(RegisterError::Ambiguous),
                }
            }
            Err(error) => Err(error),
        }
    }

    async fn create_annex_record(&self, db: &DbRef, bytes: Bytes) -> Result<Digest32, RegisterError> {
        let digest = Sha256::digest(&bytes).into();
        self.put_immutable(&control_record_key(db, digest), bytes).await?;
        Ok(digest)
    }

    pub(crate) async fn prepare_park_cut(&self, envelope: &SealEnvelope, cut: RecordedCut) -> ReadResult<()> {
        let (Next::Park { root, through, chain, .. }, SealAnnex::Set(annex)) = (envelope.next(), envelope.annex()) else {
            return Err(Refusal::InvalidBasis);
        };
        let cut = if *through == Lsn(0) { RecordedCut::default() } else { cut };
        if cut.pending.is_some() { return Err(Refusal::InvalidBasis); }
        let key = parked_cut_key(envelope.db(), envelope.expected(), root.clone(), *through, *chain, annex);
        let mut bytes = Vec::new();
        encode_cut(&mut bytes, cut);
        self.put_immutable(&key, bytes.into()).await.map_err(read_error)
    }

    pub(super) async fn open_park_cut(
        &self, db: &DbRef, expected: HeadVersion, image: &logkeeper_contract::ColdImage, annex: &Bytes,
    ) -> Result<RecordedCut, RegisterError> {
        let key = parked_cut_key(db, expected, image.root.clone(), image.cut.through, image.cut.chain, annex);
        let (bytes, _) = self.store.get(&key).await?.ok_or(RegisterError::Ambiguous)?;
        let mut body = bytes.as_ref();
        let cut = decode_cut(&mut body).ok_or_else(malformed)?;
        if !body.is_empty() || cut.pending.is_some() || (image.cut.through == Lsn(0) && cut != RecordedCut::default()) {
            return Err(malformed());
        }
        Ok(cut)
    }

    pub(super) async fn prepare_resume_seal(&self, envelope: &SealEnvelope, control: ControlDigest) -> Result<(), RegisterError> {
        self.open_control(envelope.db(), control).await?;
        let key = control_record_key(envelope.db(), envelope.digest());
        self.put_immutable(&key, Bytes::copy_from_slice(&control.digest)).await
    }

    pub(super) async fn require_prepared_resume(
        &self, envelope: &SealEnvelope, control: ControlDigest,
    ) -> Result<(), RegisterError> {
        if self.prepared_resume(envelope, control).await? { Ok(()) } else { Err(resume_register_refusal()) }
    }

    pub(crate) async fn prepared_resume(
        &self, envelope: &SealEnvelope, control: ControlDigest,
    ) -> Result<bool, RegisterError> {
        let key = control_record_key(envelope.db(), envelope.digest());
        let Some((bytes, _)) = self.store.get(&key).await? else { return Ok(false); };
        if bytes.as_ref() != control.digest.as_slice() { return Err(malformed()); }
        Ok(true)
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
    async fn prepared_park_cut_is_immutable_and_bound_to_its_transition_and_annex() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = DbRef {
            cell: logkeeper_contract::CellId::new("cell").unwrap(),
            pool: logkeeper_testkit::test_pool("pool"),
            db: logkeeper_contract::DbId(1),
        };
        let expected = HeadVersion(7);
        let root = Bytes::from_static(b"park root");
        let through = Lsn(4);
        let chain = [3; 32];
        let annex = Bytes::from_static(b"prepared standing");
        let envelope = SealEnvelope::new(&db, expected, Next::Park { root: root.clone(), through, chain, last_masking: Lsn(0) })
            .with_annex(annex.clone());
        let cut = RecordedCut::parked(Some(10), [9; 32]);

        registers.prepare_park_cut(&envelope, cut).await.unwrap();
        registers.prepare_park_cut(&envelope, cut).await.unwrap();
        assert!(registers.prepare_park_cut(&envelope, RecordedCut::parked(None, [8; 32])).await.is_err());

        let mut image = logkeeper_contract::ColdImage::empty(root);
        image.cut = logkeeper_contract::Cut { through, chain, last_masking: Lsn(2) };
        assert_eq!(registers.open_park_cut(&db, expected, &image, &annex).await, Ok(cut));
        assert_eq!(registers.open_park_cut(&db, HeadVersion(8), &image, &annex).await, Err(RegisterError::Ambiguous));
        assert_eq!(registers.open_park_cut(&db, expected, &image, &Bytes::new()).await, Err(RegisterError::Ambiguous));
        image.cut.chain = [4; 32];
        assert_eq!(registers.open_park_cut(&db, expected, &image, &annex).await, Err(RegisterError::Ambiguous));
    }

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
