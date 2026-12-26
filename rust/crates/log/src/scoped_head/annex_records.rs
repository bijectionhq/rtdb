//! Immutable records and conditional maintenance objects in the keeper head annex.

use std::collections::BTreeMap;

use rtdb_value::format_tag;
use sha2::{Digest, Sha256};

use super::*;
use crate::head_annex::{ControlDigest, ControlKind, NeutralDigest};
use crate::held_votes::{self, KeptVotes, VoteLedger};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod annex_records_step;
use annex_records_step::Neutral;

const NEUTRAL: &[u8] = format_tag::named(b"rtdb/annex-neutral/v1\0");
const PREPARATIONS: &[u8] = format_tag::named(b"rtdb/seal-preparations/v1\0");

/// What opens a control record. It names the kind and the version of the body behind it, whichever crate owns the body's
/// type: Standing is `cell-records`' `Standing`, Move is `cell`'s `MoveFence` behind its id, Terminal is `cell`'s
/// `PreparedTerminal`, which `LossRecord` reads too, and Resume is the Standing a resuming head takes. A change to one of
/// those types takes that kind's next version here.
const fn control_tag(kind: ControlKind) -> &'static [u8] {
    match kind {
        ControlKind::Standing => const { format_tag::named(b"rtdb/annex-standing/v1\0") },
        ControlKind::Move => const { format_tag::named(b"rtdb/annex-move/v1\0") },
        ControlKind::Terminal => const { format_tag::named(b"rtdb/annex-terminal/v1\0") },
        ControlKind::Resume => const { format_tag::named(b"rtdb/annex-resume/v1\0") },
    }
}

/// `value` as JSON behind `tag`.
pub(super) fn tagged_json(tag: &[u8], value: &impl serde::Serialize) -> Result<Bytes, RegisterError> {
    let mut bytes = tag.to_vec();
    serde_json::to_writer(&mut bytes, value).map_err(|_| malformed())?;
    Ok(bytes.into())
}

/// The JSON value behind `tag`, which is checked first.
pub(super) fn read_tagged_json<T: serde::de::DeserializeOwned>(tag: &[u8], bytes: &[u8]) -> Result<T, RegisterError> {
    serde_json::from_slice(format_tag::body(tag, bytes).ok_or_else(malformed)?).map_err(|_| malformed())
}

pub fn control_record_key(db: &DbRef, digest: Digest32) -> String {
    logkeeper::locator::head_annex_key(db, &rtdb_value::ordered_hex::hex_bytes(&digest))
}

fn preparations_key(db: &DbRef) -> String {
    logkeeper::locator::head_annex_key(db, "seal-preparations")
}

/// Each immutable preparation is addressed by predecessor and digest within the database's tagged object.
#[derive(Default, serde::Deserialize, serde::Serialize)]
struct SealPreparations {
    retired_before: u64,
    drafts: BTreeMap<u64, BTreeMap<String, Vec<u8>>>,
}

impl SealPreparations {
    fn retire(&mut self, predecessor: HeadVersion) -> bool {
        let Some(before) = draft_step::retires(self.retired_before, predecessor.0) else { return false };
        self.drafts = self.drafts.split_off(&before);
        self.retired_before = before;
        true
    }

    fn get(&self, predecessor: HeadVersion, digest: Digest32) -> Option<&[u8]> {
        self.drafts.get(&predecessor.0)?.get(&rtdb_value::ordered_hex::hex_bytes(&digest)).map(Vec::as_slice)
    }
}

/// The cut's address binds the exact head revision, root, position, chain, annex and Restore input.
fn parked_cut_digest(
    db: &DbRef, expected: HeadVersion, root: Bytes, through: Lsn, chain: Digest32, annex: &Bytes, register_input: Option<&Bytes>,
) -> Digest32 {
    // The keeper may raise the masking mark when it certifies the cut. The cut is independent of that mark.
    let cut = Next::Park { root, through, chain, last_masking: Lsn(0) };
    let envelope = SealEnvelope::new(db, expected, cut).with_annex(annex.clone());
    match register_input {
        Some(input) => envelope.with_register_input(input.clone()).digest(),
        None => envelope.digest(),
    }
}

/// The private birth is a singleton in this very segment. Check
/// its projection both when preparing and when consuming the cut.
pub(super) fn check_park_birth(
    current: &Head, image: logkeeper_contract::Cut, cut: RecordedCut, proof: &SealedBirth,
) -> ReadResult<()> {
    let genesis = match current {
        Head::Hot { genesis, .. } => Some(genesis),
        _ => None,
    };
    let stamped = genesis.zip(proof.witness.seal.as_ref()).is_some_and(|(genesis, batch)| restore::birth_stamp(
        image.through.0, image.chain, image.last_masking.0, cut.frame_digest,
        genesis.base.0, genesis.masking_base.0, proof.frame.opening.header.digest(), batch,
    ));
    match draft_step::birth_cut(genesis.is_some(), genesis == Some(&proof.witness.genesis), stamped) {
        draft_step::BirthCut::Proven => Ok(()),
        draft_step::BirthCut::NotHot => Err(Refusal::InvalidBasis),
        draft_step::BirthCut::Corrupted => Err(Refusal::Corrupted),
    }
}

pub(super) fn told<T>(put: &Result<T, RegisterError>) -> draft_step::Put {
    match put {
        Ok(_) => draft_step::Put::Landed,
        Err(RegisterError::Lost) => draft_step::Put::Lost,
        Err(RegisterError::Ambiguous) => draft_step::Put::Ambiguous,
        Err(_) => draft_step::Put::Failed,
    }
}

/// Opens the exact content-addressed body selected by a head.
pub fn checked_control_body(bytes: Bytes, control: ControlDigest) -> ReadResult<Bytes> {
    let found: Digest32 = Sha256::digest(&bytes).into();
    if found != control.digest { return Err(Refusal::Corrupted); }
    let body = format_tag::body(control_tag(control.kind), &bytes).ok_or(Refusal::Corrupted)?;
    Ok(bytes.slice_ref(body))
}

impl ScopedHeadRegisters {
    async fn put_immutable(&self, key: &str, bytes: Bytes) -> Result<(), RegisterError> {
        match create_idempotent(self.store.as_ref(), key, bytes).await? {
            None => Ok(()),
            Some(_) => Err(malformed()),
        }
    }

    async fn create_annex_record(&self, db: &DbRef, bytes: Bytes) -> Result<Digest32, RegisterError> {
        let digest = Sha256::digest(&bytes).into();
        self.put_immutable(&control_record_key(db, digest), bytes).await?;
        Ok(digest)
    }

    #[cfg(test)]
    pub(crate) async fn preparation_counts(&self, db: &DbRef) -> (u64, usize) {
        let (records, _) = self.read_preparations(&preparations_key(db)).await.unwrap();
        (records.retired_before, records.drafts.values().map(BTreeMap::len).sum())
    }

    async fn read_preparations(&self, key: &str) -> Result<(SealPreparations, Tag), RegisterError> {
        let (bytes, tag) = self.store.get(key).await?
            .ok_or_else(|| RegisterError::unprovisioned(key))?;
        Ok((read_tagged_json(PREPARATIONS, &bytes)?, tag))
    }

    pub(super) async fn provision_annex(&self, db: &DbRef) -> Result<(), RegisterError> {
        for kind in [MaintenanceCursor::Retirement, MaintenanceCursor::Orphan] {
            self.provision_if_absent(&self.cursor_key(db, kind)?, kind.encode(SegmentId(0)).into()).await?;
        }
        let empty = tagged_json(PREPARATIONS, &SealPreparations::default())?;
        self.provision_if_absent(&preparations_key(db), empty).await?;
        self.provision_installed_keepers(db).await
    }

    pub(super) async fn provision_if_absent(&self, key: &str, empty: Bytes) -> Result<(), RegisterError> {
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let put = self.store.put_if(key, empty.clone(), Condition::Absent).await;
            match draft_step::provisioned(told(&put)) {
                draft_step::After::Written => return Ok(()),
                draft_step::After::Again => {}
                draft_step::After::Failed => return put.map(drop),
            }
        }
        Err(RegisterError::Ambiguous)
    }

    async fn update_preparations(
        &self, db: &DbRef, update: impl Fn(&mut SealPreparations) -> Result<bool, RegisterError>,
    ) -> Result<(), RegisterError> {
        let key = preparations_key(db);
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (mut records, tag) = self.read_preparations(&key).await?;
            if !update(&mut records)? { return Ok(()); }
            let bytes = tagged_json(PREPARATIONS, &records)?;
            let put = put_if_exact(self.store.as_ref(), &key, bytes, Condition::Matches(tag)).await;
            match draft_step::swapped(told(&put), false) {
                draft_step::After::Written => return Ok(()),
                draft_step::After::Again => {}
                draft_step::After::Failed => return put.map(drop),
            }
        }
        Err(RegisterError::Busy)
    }

    /// The stored votes, and the condition under which a put replaces what was read.
    async fn read_votes(&self, key: &str) -> Result<(VoteLedger, Condition), RegisterError> {
        match self.store.get(key).await {
            Ok(Some((bytes, tag))) => Ok((VoteLedger::decode(&bytes).ok_or_else(malformed)?, Condition::Matches(tag))),
            // A principal that cannot list the bucket reads a missing object as denied. The put below only creates.
            Ok(None) | Err(RegisterError::Denied { .. }) => Ok((VoteLedger::empty(), Condition::Absent)),
            Err(error) => Err(error),
        }
    }

    /// Stores `kept` unless the segment's stored set already reaches as far.
    pub(crate) async fn keep_votes(&self, segment: &SegmentRef, kept: &KeptVotes) -> Result<(), RegisterError> {
        let key = held_votes::ledger_key(segment.db());
        for _ in 0..MAX_HEAD_CAS_ATTEMPTS {
            let (mut ledger, condition) = self.read_votes(&key).await?;
            if !ledger.keep(segment.id, kept) { return Ok(()); }
            let put = put_if_exact(self.store.as_ref(), &key, ledger.encode(), condition).await;
            match draft_step::swapped(told(&put), false) {
                draft_step::After::Written => return Ok(()),
                draft_step::After::Again => {}
                draft_step::After::Failed => return put.map(drop),
            }
        }
        Err(RegisterError::Busy)
    }

    pub(crate) async fn kept_votes(&self, segment: &SegmentRef) -> Result<Option<KeptVotes>, RegisterError> {
        let Some((bytes, _)) = self.store.get(&held_votes::ledger_key(segment.db())).await? else { return Ok(None) };
        Ok(VoteLedger::decode(&bytes).ok_or_else(malformed)?.of(segment.id))
    }

    async fn prepare_seal_record(
        &self, db: &DbRef, predecessor: HeadVersion, digest: Digest32, body: &[u8],
    ) -> Result<(), RegisterError> {
        let published = match self.store.get(&head_key(db)).await? {
            None => return Err(RegisterError::unprovisioned(head_key(db))),
            Some((bytes, _)) => {
                let (base, _) = restore::select(&bytes, true).ok_or_else(malformed)?;
                let (_, _, _, _, last_seal) = decode(base).ok_or_else(malformed)?;
                HeadVersion(annex_records_step::published_version(last_seal.0).ok_or_else(malformed)?)
            }
        };
        let digest = rtdb_value::ordered_hex::hex_bytes(&digest);
        self.update_preparations(db, |records| {
            let retired = records.retire(published);
            if !draft_step::may_prepare(records.retired_before, predecessor.0) { return Err(RegisterError::Lost); }
            let drafts = records.drafts.entry(predecessor.0).or_default();
            match draft_step::once(drafts.get(&digest).map(|record| annex_records_step::same_bytes(record, body))) {
                draft_step::Once::Again => Ok(annex_records_step::drafts_changed(false, retired)),
                draft_step::Once::Conflict => Err(malformed()),
                draft_step::Once::First => {
                    drafts.insert(digest.clone(), body.to_vec());
                    Ok(annex_records_step::drafts_changed(true, retired))
                }
            }
        }).await
    }

    /// Ordinary seals keep their predecessor for replay. A completed
    /// private exposure retires through that now inaccessible turn.
    pub(super) async fn retire_seal_preparations(&self, db: &DbRef, keep_from: HeadVersion) {
        let _ = self.update_preparations(db, |records| Ok(records.retire(keep_from))).await;
    }

    pub(crate) async fn prepare_park_cut(
        &self, envelope: &SealEnvelope, cut: RecordedCut, birth: Option<(&Head, &SealedBirth)>,
    ) -> ReadResult<()> {
        let (Next::Park { root, through, chain, last_masking }, SealAnnex::Set(annex)) = (envelope.next(), envelope.annex()) else {
            return Err(Refusal::InvalidBasis);
        };
        let digest = parked_cut_digest(envelope.db(), envelope.expected(), root.clone(), *through, *chain, annex, envelope.register_input());
        let private = envelope.register_input().is_some();
        let attachment = if let Some((current, proof)) = birth {
            if !private || envelope.db() != &proof.witness.genesis.db {
                return Err(Refusal::InvalidBasis);
            }
            let image = logkeeper_contract::Cut { through: *through, chain: *chain, last_masking: *last_masking };
            check_park_birth(current, image, cut, proof)?;
            proof.encode().map_err(|_| Refusal::Corrupted)?
        } else {
            Vec::new()
        };
        let bytes = cut::prepare(through.0, private, cut, &attachment).ok_or(Refusal::InvalidBasis)?;
        self.prepare_seal_record(envelope.db(), envelope.expected(), digest, &bytes).await.map_err(read_error)
    }

    pub(super) async fn open_park_cut(
        &self, db: &DbRef, expected: HeadVersion, image: &logkeeper_contract::ColdImage, annex: &Bytes, register_input: Option<&Bytes>,
    ) -> Result<(RecordedCut, Vec<u8>), RegisterError> {
        let digest = parked_cut_digest(db, expected, image.root.clone(), image.cut.through, image.cut.chain, annex, register_input);
        let (records, _) = self.read_preparations(&preparations_key(db)).await?;
        let body = records.get(expected, digest).ok_or(RegisterError::Ambiguous)?;
        let (cut, attachment) = cut::reopen(image.cut.through.0, register_input.is_some(), body)
            .ok_or_else(malformed)?;
        Ok((cut, attachment.to_vec()))
    }

    pub(super) async fn prepare_resume_seal(&self, envelope: &SealEnvelope, control: ControlDigest) -> Result<(), RegisterError> {
        self.open_control(envelope.db(), control).await?;
        self.prepare_seal_record(envelope.db(), envelope.expected(), envelope.digest(), &control.digest).await
    }

    pub(super) async fn require_prepared_resume(
        &self, envelope: &SealEnvelope, control: ControlDigest,
    ) -> Result<(), RegisterError> {
        if self.prepared_resume(envelope, control).await? { Ok(()) } else { Err(resume_register_refusal()) }
    }

    pub(crate) async fn prepared_resume(
        &self, envelope: &SealEnvelope, control: ControlDigest,
    ) -> Result<bool, RegisterError> {
        let (records, _) = self.read_preparations(&preparations_key(envelope.db())).await?;
        let prepared = records.get(envelope.expected(), envelope.digest());
        match draft_step::once(prepared.map(|bytes| bytes == control.digest.as_slice())) {
            draft_step::Once::First => Ok(false),
            draft_step::Once::Again => Ok(true),
            draft_step::Once::Conflict => Err(malformed()),
        }
    }

    async fn open_annex_record(&self, db: &DbRef, digest: Digest32) -> Result<Bytes, RegisterError> {
        let key = control_record_key(db, digest);
        let (bytes, _) = self.store.get(&key).await?.ok_or_else(|| RegisterError::unprovisioned(&key))?;
        let found: Digest32 = Sha256::digest(&bytes).into();
        if !annex_records_step::same_bytes(&found, &digest) { return Err(malformed()); }
        Ok(bytes)
    }

    pub(crate) async fn prepare_control(
        &self, db: &DbRef, kind: ControlKind, body: Bytes,
    ) -> Result<ControlDigest, RegisterError> {
        let bytes = annex_records_step::tagged_record(control_tag(kind), &body);
        let digest = self.create_annex_record(db, bytes.into()).await?;
        Ok(ControlDigest { kind, digest })
    }

    pub(crate) async fn open_control(&self, db: &DbRef, control: ControlDigest) -> Result<Bytes, RegisterError> {
        let bytes = self.open_annex_record(db, control.digest).await?;
        checked_control_body(bytes, control).map_err(|_| malformed())
    }

    pub async fn read_control_record(&self, db: &DbRef, annex: &[u8], kind: ControlKind) -> ReadResult<Bytes> {
        let annex = HeadAnnex::decode(annex).ok_or(Refusal::Corrupted)?;
        let named = annex.control_digest;
        match (draft_step::control(named.map(|control| control.kind == kind), kind == ControlKind::Standing), named) {
            (draft_step::Control::Inline, _) => Ok(annex.control),
            (draft_step::Control::Record, Some(control)) => {
                let object = self.store.get(&control_record_key(db, control.digest)).await.map_err(read_error)?;
                // The head names the record by its digest and never drops it, so one that is gone or differs is damaged for good.
                let (bytes, _) = object.ok_or(Refusal::Corrupted)?;
                checked_control_body(bytes, control)
            }
            (draft_step::Control::Record | draft_step::Control::Refused, _) => Err(Refusal::InvalidBasis),
        }
    }

    pub(crate) async fn open_annex(&self, db: &DbRef, encoded: &[u8]) -> Result<HeadAnnex, RegisterError> {
        let mut annex = HeadAnnex::decode(encoded).ok_or_else(malformed)?;
        if let Some(neutral) = annex.neutral_digest {
            let bytes = self.open_annex_record(db, neutral.digest).await?;
            annex.open_neutral(format_tag::body(NEUTRAL, &bytes).ok_or_else(malformed)?).ok_or_else(malformed)?;
            if !annex_records_step::pending_agrees(neutral.pending_append, annex.row_deadline_append.is_some()) { return Err(malformed()); }
        }
        Ok(annex)
    }

    pub(crate) async fn encode_annex(&self, db: &DbRef, annex: &mut HeadAnnex) -> Result<Bytes, RegisterError> {
        let pending = annex.row_deadline_append.is_some();
        match annex_records_step::neutral(annex.control_digest.is_some(), pending, !annex.lineage_stamps.is_empty()) {
            Neutral::Keep => {}
            Neutral::Record => {
                let mut bytes = NEUTRAL.to_vec();
                annex.append_neutral(&mut bytes);
                let digest = self.create_annex_record(db, bytes.into()).await?;
                annex.neutral_digest = Some(NeutralDigest { digest, pending_append: pending });
            }
            Neutral::Clear => annex.neutral_digest = None,
        }
        annex.encode().map_err(|refusal| RegisterError::Refused {
            code: crate::errors::REFUSED_INCORRECT.name.to_owned(),
            detail: format!("The head annex cannot be encoded: {refusal:?}"),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::deadline::RowDeadlineAppend;

    async fn publish_empty_head(registers: &ScopedHeadRegisters, db: &DbRef) {
        let birth = Birth::empty(db.db, Bytes::new());
        let (initial, feed_key) = birth.initial_head(db).unwrap();
        let head = HeadRecord {
            db: db.clone(), feed_key, version: initial.version, nonce: 1, annex: initial.annex, head: initial.value,
        };
        logkeeper::HeadRegister::put_if(registers, &head_key(db), head.bytes().into(), Condition::Absent).await.unwrap();
    }

    #[tokio::test]
    async fn both_annex_objects_share_the_head_identity_and_stay_outside_its_census() {
        let store = Arc::new(logkeeper::MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = DbRef {
            cell: logkeeper_contract::CellId::new("cell").unwrap(),
            pool: logkeeper_testkit::pool_in(logkeeper_contract::DomainId::new("d1").unwrap(), "p1"),
            db: logkeeper_contract::DbId(1),
        };
        let mut moved = db.clone();
        moved.pool.name = logkeeper_contract::PoolName::new("p2").unwrap();
        let mut sibling = db.clone();
        sibling.pool.domain = logkeeper_contract::DomainId::new("d12").unwrap();
        publish_empty_head(&registers, &db).await;
        let body = Bytes::from_static(b"control");
        let control = registers.prepare_control(&db, ControlKind::Standing, body.clone()).await.unwrap();
        let predecessor = HeadVersion(7);
        registers.prepare_seal_record(&db, predecessor, [1; 32], b"prepared").await.unwrap();

        assert_eq!(registers.open_control(&moved, control).await.unwrap(), body);
        assert_eq!(registers.open_control(&sibling, control).await,
            Err(RegisterError::unprovisioned(control_record_key(&sibling, control.digest))));
        let (drafts, _) = registers.read_preparations(&preparations_key(&moved)).await.unwrap();
        assert_eq!(drafts.get(predecessor, [1; 32]), Some(b"prepared".as_slice()));
        let sibling_key = preparations_key(&sibling);
        assert_eq!(registers.read_preparations(&sibling_key).await.err(),
            Some(RegisterError::unprovisioned(sibling_key)));

        let mut expected = [
            control_record_key(&db, control.digest), preparations_key(&db), logkeeper::locator::head_annex_key(&db, "installed-keepers"),
            MaintenanceCursor::Retirement.key(&db), MaintenanceCursor::Orphan.key(&db),
        ];
        expected.sort();
        let (heads, annexes): (Vec<_>, Vec<_>) = store.keys().into_iter()
            .partition(|key| key.starts_with(HeadCensus::PREFIX));
        assert_eq!(heads, [head_key(&db)]);
        assert_eq!(annexes, expected);
    }

    #[tokio::test]
    async fn prepared_park_cut_is_immutable_and_bound_to_its_transition_and_annex() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper::MemoryRegisters::new()));
        let db = DbRef {
            cell: logkeeper_contract::CellId::new("cell").unwrap(),
            pool: logkeeper_testkit::test_pool("pool"),
            db: logkeeper_contract::DbId(1),
        };
        publish_empty_head(&registers, &db).await;
        let expected = HeadVersion(7);
        let root = Bytes::from_static(b"park root");
        let through = Lsn(4);
        let chain = [3; 32];
        let annex = Bytes::from_static(b"prepared standing");
        let envelope = SealEnvelope::new(&db, expected, Next::Park { root: root.clone(), through, chain, last_masking: Lsn(0) })
            .with_annex(annex.clone());
        let cut = RecordedCut::parked(Some(10), [9; 32]);

        registers.prepare_park_cut(&envelope, cut, None).await.unwrap();
        registers.prepare_park_cut(&envelope, cut, None).await.unwrap();
        assert!(registers.prepare_park_cut(&envelope, RecordedCut::parked(None, [8; 32]), None).await.is_err());

        let mut image = logkeeper_contract::ColdImage::empty(root);
        image.cut = logkeeper_contract::Cut { through, chain, last_masking: Lsn(2) };
        assert_eq!(registers.open_park_cut(&db, expected, &image, &annex, None).await, Ok((cut, Vec::new())));
        let private = Bytes::from_static(&[2; restore::TURN]);
        assert_eq!(registers.open_park_cut(&db, expected, &image, &annex, Some(&private)).await, Err(RegisterError::Ambiguous));
        let staged = RecordedCut::parked(Some(11), [8; 32]);
        registers.prepare_park_cut(&envelope.with_register_input(private.clone()), staged, None).await.unwrap();
        assert_eq!(registers.open_park_cut(&db, expected, &image, &annex, Some(&private)).await, Ok((staged, Vec::new())));
        assert_eq!(registers.open_park_cut(&db, expected, &image, &annex, None).await, Ok((cut, Vec::new())));
        assert_eq!(registers.open_park_cut(&db, HeadVersion(8), &image, &annex, None).await, Err(RegisterError::Ambiguous));
        assert_eq!(registers.open_park_cut(&db, expected, &image, &Bytes::new(), None).await, Err(RegisterError::Ambiguous));
        image.cut.chain = [4; 32];
        assert_eq!(registers.open_park_cut(&db, expected, &image, &annex, None).await, Err(RegisterError::Ambiguous));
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
        assert_eq!(registers.open_control(&db, missing).await.unwrap_err(),
            RegisterError::unprovisioned(control_record_key(&db, missing.digest)));
    }

    #[tokio::test]
    async fn a_damaged_control_record_is_no_unavailable_one() {
        let store = Arc::new(logkeeper::MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let db = DbRef {
            cell: logkeeper_contract::CellId::new("cell").unwrap(),
            pool: logkeeper_testkit::pool_in(logkeeper_contract::DomainId::new("d1").unwrap(), "p1"),
            db: logkeeper_contract::DbId(1),
        };
        let control = registers.prepare_control(&db, ControlKind::Terminal, Bytes::from_static(b"order")).await.unwrap();
        let annex_of = |control| HeadAnnex { control_digest: Some(control), ..HeadAnnex::default() }.encode().unwrap();
        let read = async |annex: Bytes| registers.read_control_record(&db, &annex, ControlKind::Terminal).await;
        assert_eq!(read(annex_of(control)).await.unwrap(), Bytes::from_static(b"order"));
        let gone = ControlDigest { digest: [0; 32], ..control };
        assert!(matches!(read(annex_of(gone)).await, Err(Refusal::Corrupted)));

        let key = control_record_key(&db, control.digest);
        let (_, tag) = store.get(&key).await.unwrap().unwrap();
        store.put_if(&key, Bytes::from_static(b"other bytes"), Condition::Matches(tag)).await.unwrap();
        assert!(matches!(read(annex_of(control)).await, Err(Refusal::Corrupted)));
    }

    #[tokio::test]
    async fn an_annex_object_of_another_version_is_refused() {
        let body = b"{}";
        for kind in [ControlKind::Standing, ControlKind::Move, ControlKind::Terminal, ControlKind::Resume] {
            let of = |bytes: Vec<u8>| {
                let digest = Sha256::digest(&bytes).into();
                checked_control_body(bytes.into(), ControlDigest { kind, digest })
            };
            let tag = control_tag(kind);
            assert_eq!(of([tag, body].concat()).unwrap().as_ref(), body);
            let mut later = tag.to_vec();
            later[tag.len() - 2] += 1;
            assert_eq!(of([later.as_slice(), body].concat()), Err(Refusal::Corrupted));
            assert_eq!(of([&[kind.wire()][..], body].concat()), Err(Refusal::Corrupted), "the form without a version");
        }
        let current = tagged_json(PREPARATIONS, &SealPreparations::default()).unwrap();
        assert!(read_tagged_json::<SealPreparations>(PREPARATIONS, &current).is_ok());
        let untagged = &current[PREPARATIONS.len()..];
        assert_eq!(read_tagged_json::<SealPreparations>(PREPARATIONS, untagged).err(), Some(malformed()));
        let later = [b"rtdb/seal-preparations/v2\0".as_slice(), untagged].concat();
        assert_eq!(read_tagged_json::<SealPreparations>(PREPARATIONS, &later).err(), Some(malformed()));
    }
}
