//! What a seal has to leave outside the head before it is sent, and the votes that a fence would lose.
//!
//! A preparation is addressed by the head it was made over and by the digest of its envelope, so a seal that lands finds
//! exactly its own.

use std::collections::BTreeMap;

use rtdb_storage_encoding::format_tag;

use super::*;
use crate::head_annex::Control;
use crate::held_votes::{self, KeptVotes, VoteLedger};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seal_preparations_step;
use seal_preparations_step as preparations_step;
pub(super) use preparations_step::{same_bytes, tagged_record};

const PREPARATIONS: &[u8] = format_tag::named(b"rtdb/seal-preparations/v1\0");
const PRIVATE_PARK: &[u8] = format_tag::named(b"rtdb/private-park/v1\0");

/// Where RTDB keeps what belongs to the head of a database and is no part of it. The key names the storage domain and the
/// database, so a move to another pool keeps it.
pub fn sidecar_key(db: &rtdb_domain::placement::DbRef, name: &str) -> String { log_sidecar_key(&log_address::log_ref(db), name) }

pub(crate) fn log_sidecar_key(log: &LogRef, name: &str) -> String { format!("{}/{name}", sidecar_directory(log)) }

/// All that [`sidecar_key`] names of one database lies in this directory, and nothing of another one does.
pub(super) fn sidecar_directory(log: &LogRef) -> String {
    format!("registers/rtdb/keepers/{}/{}", log.owner.scope, log_address::database_id(log.log))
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

fn preparations_key(log: &LogRef) -> String { log_sidecar_key(log, "seal-preparations") }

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

/// The cut's address binds the exact head revision, the parked cut with its root and the annex. Under a restore it binds the
/// ticket of that restore too, so neither a public park nor another restore at the same version finds the cut.
fn parked_cut_digest(log: &LogRef, expected: HeadVersion, cut: &SealedCut, annex: &Bytes, ticket: Option<&[u8]>) -> Digest32 {
    use sha2::{Digest, Sha256};

    let envelope = SealEnvelope::new(log, expected, Next::Park { cut: *cut }).with_annex(annex.clone()).digest();
    match ticket {
        None => envelope,
        Some(ticket) => Sha256::new().chain_update(PRIVATE_PARK).chain_update(ticket).chain_update(envelope).finalize().into(),
    }
}

/// The private birth is a singleton in this very segment. Check its projection both when preparing and when consuming the
/// cut. `inherited` is the mark of the annex that the park replaces, and `masking` that of the annex it installs.
pub(super) fn check_park_birth(
    current: &Head, inherited: Lsn, parked: &SealedCut, masking: Lsn, cut: RecordedCut, proof: &SealedBirth,
) -> ReadResult<()> {
    let genesis = match current {
        Head::Open { genesis, .. } => Some(genesis),
        _ => None,
    };
    let stamped = genesis.zip(proof.witness.seal.as_ref()).is_some_and(|(genesis, batch)| restore::birth_stamp(
        parked.through.0, parked.chain, masking.0, cut.frame_digest,
        genesis.base.0, inherited.0, proof.frame.opening.header.digest(), batch,
    ));
    match draft_step::birth_cut(genesis.is_some(), genesis == Some(&proof.witness.genesis), stamped) {
        draft_step::BirthCut::Proven => Ok(()),
        draft_step::BirthCut::NotHot => Err(Cause::InvalidBasis),
        draft_step::BirthCut::Corrupted => Err(Cause::Corrupted),
    }
}

/// The mark that `annex` states.
pub(super) fn masked_through(annex: &[u8]) -> ReadResult<Lsn> {
    Ok(HeadAnnex::decode(annex).ok_or(Cause::Corrupted)?.last_masking)
}

pub(super) fn told<T>(put: &Result<T, RegisterError>) -> draft_step::Put {
    match put {
        Ok(_) => draft_step::Put::Landed,
        Err(RegisterError::Lost) => draft_step::Put::Lost,
        Err(RegisterError::Ambiguous) => draft_step::Put::Ambiguous,
        Err(_) => draft_step::Put::Failed,
    }
}

impl ScopedHeadRegisters {
    #[cfg(test)]
    pub(crate) async fn preparation_counts(&self, db: &LogRef) -> (u64, usize) {
        let (records, _) = self.read_preparations(&preparations_key(db)).await.unwrap();
        (records.retired_before, records.drafts.values().map(BTreeMap::len).sum())
    }

    async fn read_preparations(&self, key: &str) -> Result<(SealPreparations, Tag), RegisterError> {
        let (bytes, tag) = self.store.get(key).await?
            .ok_or_else(|| RegisterError::unprovisioned(key))?;
        Ok((read_tagged_json(PREPARATIONS, &bytes)?, tag))
    }

    pub(super) fn birth_slots(&self, db: &LogRef) -> Result<Vec<(String, Bytes)>, RegisterError> {
        self.require_served(db)?;
        Ok(vec![(preparations_key(db), tagged_json(PREPARATIONS, &SealPreparations::default())?)])
    }

    async fn update_preparations(
        &self, db: &LogRef, update: impl Fn(&mut SealPreparations) -> Result<bool, RegisterError>,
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
        let key = held_votes::ledger_key(segment.log_ref());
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
        let Some((bytes, _)) = self.store.get(&held_votes::ledger_key(segment.log_ref())).await? else { return Ok(None) };
        Ok(VoteLedger::decode(&bytes).ok_or_else(malformed)?.of(segment.id))
    }

    async fn prepare_seal_record(
        &self, db: &LogRef, predecessor: HeadVersion, digest: Digest32, body: &[u8],
    ) -> Result<(), RegisterError> {
        // The preparations are written next, so an interrupted birth has to provision them first.
        let published = match self.finish_head(&head_key(db)).await? {
            None => return Err(RegisterError::unprovisioned(head_key(db))),
            Some((bytes, _)) => {
                let (base, _) = restore::select(&bytes, true).ok_or_else(malformed)?;
                let (_, _, _, _, last_seal) = decode(base).ok_or_else(malformed)?;
                HeadVersion(preparations_step::published_version(last_seal.0).ok_or_else(malformed)?)
            }
        };
        let digest = rtdb_value::ordered_hex::hex_bytes(&digest);
        self.update_preparations(db, |records| {
            let retired = records.retire(published);
            if !draft_step::may_prepare(records.retired_before, predecessor.0) { return Err(RegisterError::Lost); }
            let drafts = records.drafts.entry(predecessor.0).or_default();
            match draft_step::once(drafts.get(&digest).map(|record| preparations_step::same_bytes(record, body))) {
                draft_step::Once::Again => Ok(preparations_step::drafts_changed(false, retired)),
                draft_step::Once::Conflict => Err(malformed()),
                draft_step::Once::First => {
                    drafts.insert(digest.clone(), body.to_vec());
                    Ok(preparations_step::drafts_changed(true, retired))
                }
            }
        }).await
    }

    /// Ordinary seals keep their predecessor for replay. A completed
    /// private exposure retires through that now inaccessible turn.
    pub(super) async fn retire_seal_preparations(&self, db: &LogRef, keep_from: HeadVersion) {
        let _ = self.update_preparations(db, |records| Ok(records.retire(keep_from))).await;
    }

    pub(crate) async fn prepare_park_cut(
        &self, envelope: &SealEnvelope, cut: RecordedCut, birth: Option<(&Versioned<Head>, &SealedBirth)>,
    ) -> ReadResult<()> {
        let (Next::Park { cut: parked }, SealAnnex::Set(annex)) = (envelope.next(), envelope.annex()) else {
            return Err(Cause::InvalidBasis);
        };
        // The base under a mark is parked already, so a park while one stands is that of the restore.
        let head = self.head_object(&head_key(envelope.log_ref())).await.map_err(read_error)?.ok_or(Cause::NotFound)?;
        let ticket = if restore::marked(head.bytes()) {
            let mark = restore::decode(head.bytes()).ok_or(Cause::Corrupted)?;
            Some(restore::issue(&mark).ok_or(Cause::Corrupted)?)
        } else {
            None
        };
        let ticket = ticket.as_ref().map(<[u8; restore::TURN]>::as_slice);
        let digest = parked_cut_digest(envelope.log_ref(), envelope.expected(), parked, annex, ticket);
        let private = ticket.is_some();
        let attachment = if let Some((current, proof)) = birth {
            if !private || envelope.log_ref() != &proof.witness.genesis.log_ref {
                return Err(Cause::InvalidBasis);
            }
            check_park_birth(&current.value, masked_through(&current.annex)?, parked, masked_through(annex)?, cut, proof)?;
            proof.encode().map_err(|_| Cause::Corrupted)?
        } else {
            Vec::new()
        };
        let bytes = cut::prepare(parked.through.0, private, cut, &attachment).ok_or(Cause::InvalidBasis)?;
        self.prepare_seal_record(envelope.log_ref(), envelope.expected(), digest, &bytes).await.map_err(read_error)
    }

    /// The cut that was prepared for this park. A park without one is a mistake of its sender, unless the head moved: the seal
    /// that won retires these records, so the caller compares the head again.
    pub(super) async fn open_park_cut(
        &self, log: &LogRef, expected: HeadVersion, parked: &SealedCut, annex: &Bytes, ticket: Option<&[u8]>,
    ) -> Result<(RecordedCut, Vec<u8>), Unwritten> {
        let digest = parked_cut_digest(log, expected, parked, annex, ticket);
        let (records, _) = self.read_preparations(&preparations_key(log)).await?;
        let body = records.get(expected, digest).ok_or(Cause::Malformed)?;
        let (cut, attachment) = cut::reopen(parked.through.0, ticket.is_some(), body).ok_or_else(malformed)?;
        Ok((cut, attachment.to_vec()))
    }

    pub(super) async fn prepare_resume_seal(&self, envelope: &SealEnvelope, control: &Control) -> Result<(), RegisterError> {
        self.prepare_seal_record(envelope.log_ref(), envelope.expected(), envelope.digest(), &control.digest()).await
    }

    pub(super) async fn require_prepared_resume(
        &self, envelope: &SealEnvelope, control: &Control,
    ) -> Result<(), Unwritten> {
        if self.prepared_resume(envelope, control).await? { Ok(()) } else { Err(Ruling::Resuming.into()) }
    }

    pub(crate) async fn prepared_resume(
        &self, envelope: &SealEnvelope, control: &Control,
    ) -> Result<bool, RegisterError> {
        let (records, _) = self.read_preparations(&preparations_key(envelope.log_ref())).await?;
        let prepared = records.get(envelope.expected(), envelope.digest());
        match draft_step::once(prepared.map(|bytes| bytes == control.digest().as_slice())) {
            draft_step::Once::First => Ok(false),
            draft_step::Once::Again => Ok(true),
            draft_step::Once::Conflict => Err(malformed()),
        }
    }

}

#[cfg(test)]
mod tests {
    use super::*;

    fn log(domain: &str, group: &str) -> LogRef {
        LogRef {
            cluster: logkeeper_contract::ClusterId::new("cell").unwrap(),
            owner: logkeeper_testkit::group_in(logkeeper_contract::ScopeId::new(domain).unwrap(), group),
            log: logkeeper_contract::LogId(1),
        }
    }

    async fn publish_empty_head(registers: &ScopedHeadRegisters, log: &LogRef) {
        let birth = Birth::empty(log.log, [7; 32]);
        let initial = birth.initial_head(log).unwrap();
        let head = HeadRecord {
            log_ref: log.clone(), version: initial.version, nonce: 1, annex: initial.annex, head: initial.value,
        };
        bijection_object_store::Objects::put_if(registers, &head_key(log), head.bytes().into(), Condition::Absent).await.unwrap();
    }

    #[tokio::test]
    async fn the_objects_beside_a_head_follow_its_database_through_a_move_and_stay_outside_the_census() {
        let store = Arc::new(logkeeper_testkit::MemoryRegisters::new());
        let registers = ScopedHeadRegisters::new(store.clone());
        let (db, moved, sibling) = (log("d1", "p1"), log("d1", "p2"), log("d12", "p1"));
        publish_empty_head(&registers, &db).await;
        let predecessor = HeadVersion(7);
        registers.prepare_seal_record(&db, predecessor, [1; 32], b"prepared").await.unwrap();
        let database = log_address::database(&db).unwrap();
        registers.keep_evidence(&database, EvidenceKind::Terminal, Bytes::from_static(b"order")).await.unwrap();

        let (drafts, _) = registers.read_preparations(&preparations_key(&moved)).await.unwrap();
        assert_eq!(drafts.get(predecessor, [1; 32]), Some(b"prepared".as_slice()));
        let sibling_key = preparations_key(&sibling);
        assert_eq!(registers.read_preparations(&sibling_key).await.err(), Some(RegisterError::unprovisioned(sibling_key)));

        let (heads, beside): (Vec<_>, Vec<_>) = store.keys().into_iter().partition(|key| key.starts_with(HeadCensus::PREFIX));
        assert_eq!(heads, [head_key(&db)]);
        let prefix = "registers/rtdb/keepers/d1/00000000-0000-0000-0000-000000000001/";
        let names: Vec<_> = beside.iter().map(|key| key.strip_prefix(prefix).unwrap().split('/').next().unwrap()).collect();
        assert_eq!(names, ["evidence", "seal-preparations"]);
    }

    #[tokio::test]
    async fn prepared_park_cut_is_immutable_and_bound_to_its_transition_and_annex() {
        let registers = ScopedHeadRegisters::new(Arc::new(logkeeper_testkit::MemoryRegisters::new()));
        let log = log("d1", "pool");
        publish_empty_head(&registers, &log).await;
        let expected = HeadVersion(7);
        let mut parked = SealedCut { through: Lsn(4), chain: [3; 32], opaque_root_digest: [5; 32] };
        let annex = Bytes::from_static(b"prepared standing");
        let envelope = SealEnvelope::new(&log, expected, Next::Park { cut: parked }).with_annex(annex.clone());
        let cut = RecordedCut::parked(Some(10), [9; 32]);

        registers.prepare_park_cut(&envelope, cut, None).await.unwrap();
        registers.prepare_park_cut(&envelope, cut, None).await.unwrap();
        assert!(registers.prepare_park_cut(&envelope, RecordedCut::parked(None, [8; 32]), None).await.is_err());

        assert_eq!(registers.open_park_cut(&log, expected, &parked, &annex, None).await, Ok((cut, Vec::new())));
        let unprepared = Err(Unwritten::from(Cause::Malformed));
        let database = log_address::database(&log).unwrap();
        let (_, _, claim) = registers.begin_restore(&database, HeadVersion(1), [2; 32], 1).await.unwrap();
        let ticket = claim.turn(&registers, &database).unwrap().mark().clone();
        assert_eq!(registers.open_park_cut(&log, expected, &parked, &annex, Some(&ticket)).await, unprepared);
        let staged = RecordedCut::parked(Some(11), [8; 32]);
        registers.prepare_park_cut(&envelope, staged, None).await.unwrap();
        assert_eq!(registers.open_park_cut(&log, expected, &parked, &annex, Some(&ticket)).await, Ok((staged, Vec::new())));
        assert_eq!(registers.open_park_cut(&log, expected, &parked, &annex, Some(&[9; restore::TURN])).await, unprepared);
        assert_eq!(registers.open_park_cut(&log, expected, &parked, &annex, None).await, Ok((cut, Vec::new())));
        assert_eq!(registers.open_park_cut(&log, HeadVersion(8), &parked, &annex, None).await, unprepared);
        assert_eq!(registers.open_park_cut(&log, expected, &parked, &Bytes::new(), None).await, unprepared);
        parked.chain = [4; 32];
        assert_eq!(registers.open_park_cut(&log, expected, &parked, &annex, None).await, unprepared);
    }

    #[test]
    fn a_preparation_of_another_version_is_refused() {
        let current = tagged_json(PREPARATIONS, &SealPreparations::default()).unwrap();
        assert!(read_tagged_json::<SealPreparations>(PREPARATIONS, &current).is_ok());
        let untagged = &current[PREPARATIONS.len()..];
        assert_eq!(read_tagged_json::<SealPreparations>(PREPARATIONS, untagged).err(), Some(malformed()));
        let later = [b"rtdb/seal-preparations/v2\0".as_slice(), untagged].concat();
        assert_eq!(read_tagged_json::<SealPreparations>(PREPARATIONS, &later).err(), Some(malformed()));
    }
}
