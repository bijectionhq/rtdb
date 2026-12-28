//! Replay over a real local log: from birth, along its records, and from the root that a trim installed.

use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, RootBasis, RootCut, RootRef, publication, put_birth_root};
use rtdb_history::lineage::{Audience, AudienceSalt, BirthStatement, BirthTerms, restore::{ExactRestoreCut, RestoreCutProof, RestoredCutSeal}};
use rtdb_local_log::{Client, DiskFaults, LogDisk, Medium, Opening, own_installation};
use rtdb_log::{AppendBatch, AppendOutcome, Writer};
use rtdb_storage_encoding::coord::{Cut, DatabaseId, TimedCut};

use super::*;
use crate::{
    follower::{Follower, tests::test_catalogs},
    log_entry::{GenesisAppend, capture_continuing, encode_captured},
    record_codec::{FrameSlot, fixture::PlainRecords},
    restore_proof::authenticates_restore,
};

const WINDOW: std::time::Duration = std::time::Duration::from_secs(60);

pub(super) fn memory_log() -> Client {
    Client::open(
        &Medium::Memory(Arc::new(LogDisk::new(0, DiskFaults::NONE)), None), bijection_effects::Key32::new([7; 32]),
        own_installation(&[1; 16]).unwrap(), rtdb_effects::system::effects(), Opening::Create,
    ).unwrap()
}

/// The root that a log of `database` goes on from once its records through `through` are trimmed to `digest`.
pub(super) async fn trimmed_log(database: Uuid, through: Lsn, digest: [u8; 32]) -> DurableRoot {
    let client = memory_log();
    let log = client.backend();
    let id = DatabaseId::from_uuid(database);
    log.birth(id, [1; 32]).await.unwrap();
    let writer = log.open_writer(id).await.unwrap();
    let epoch = writer.generation().epoch();
    let frames: Vec<_> = (1..=through.0)
        .map(|version| Frame { cut: Cut::new(id.0, version), epoch, body: bytes::Bytes::from_static(b"record") }).collect();
    let append = commit(&writer, Lsn(1), &frames).await;
    log.admin().trim(append.cursor(), digest).await.unwrap()
}

async fn commit(writer: &Writer, at: Lsn, frames: &[Frame]) -> VerifiedAppend {
    match writer.append_payloads(AppendBatch::new(at, frames).unwrap()).await {
        AppendOutcome::Committed(append) => append,
        other => panic!("the records commit: {other:?}"),
    }
}

fn terms() -> BirthTerms {
    BirthStatement::new([0x5a; 32]).unwrap().over(Audience::Closed, AudienceSalt::new([0x5c; 32]))
}

/// A born database with its writer.
struct Born {
    log: Arc<dyn RtdbLog>,
    codec: Arc<RecordCodec>,
    catalogs: ReplayCatalogs,
    writer: Writer,
    next: Lsn,
    _client: Client,
}

impl Born {
    async fn new() -> Self {
        let database = Uuid::from_u128(42);
        let (catalogs, client) = (test_catalogs(), memory_log());
        let log: Arc<dyn RtdbLog> = Arc::new(client.backend());
        let codec = Arc::new(RecordCodec::aligned(database).with_record_protection(Arc::new(PlainRecords::default())));
        let birth = ColdImage::empty(WINDOW, terms()).unwrap();
        put_birth_root(catalogs.store.as_ref(), database, &birth, None).await.unwrap();
        log.birth(codec.database_id(), birth.digest()).await.unwrap();
        let writer = log.open_writer(codec.database_id()).await.unwrap();
        Self { log, codec, catalogs, writer, next: Lsn(1), _client: client }
    }

    fn follower(&self) -> Follower {
        Follower::new(Arc::clone(&self.log), Arc::clone(&self.codec), self.catalogs.clone(), WINDOW)
    }

    /// Appends `count` Beacons as one packet. The first record of the log is its genesis.
    async fn append(&mut self, count: u64) -> (VerifiedAppend, Vec<Frame>) {
        let first = self.next;
        let generation = self.writer.generation();
        let mut frames = Vec::new();
        for _ in 0..count {
            let mut entry = Entry {
                record: Record::Beacon, epoch: generation.epoch(), coordinates: FrameCoordinates::default(),
                sections: rtdb_history::Entry::default(), fork: None, witnessed: Vec::new(),
            };
            let prepared = if self.next == Lsn(1) {
                let slot = FrameSlot {
                    at: self.next, coordinates: FrameCoordinates::default(), segment: generation.segment(), witnessed: Vec::new(),
                };
                self.codec.encode_genesis(slot, &mut entry, &GenesisAppend::Created { terms: terms() }).await
            } else {
                let slot = capture_continuing(&self.codec, self.next, FrameCoordinates::default(), generation.segment(), &[], &entry);
                encode_captured(slot.unwrap(), &mut entry).await
            };
            frames.push(prepared.unwrap().frame);
            self.next = self.next.next().unwrap();
        }
        (commit(&self.writer, first, &frames).await, frames)
    }

    /// Stores a root of `state` at its head, and trims the log to it.
    async fn trim(&self, state: &Committed, cursor: &LogCursor) -> DurableRoot {
        let (through, database) = (state.head, self.codec.database());
        let version = state.version_at(through).unwrap();
        let head = state.transactions.head();
        let system_time = Timestamp(100);
        let meta = head.meta.advance(TimedCut { basis: Cut::new(database.into_bytes(), version.0), system_time }).unwrap();
        let image = self.catalogs.checkpoint(head.catalog(), &meta).unwrap();
        let (object, sealed) = rtdb_fold_persisted::catalog::roots::write_root(&image, head.catalog(), through, &self.catalogs.store)
            .await.unwrap();
        let root = RootRef {
            history: Default::default(),
            root_publish: RootPublish {
                through, frontier: version, root: object.digest, chain: [2; 32], fold: sealed.fold_digest(through).unwrap(),
                t_through: system_time, reader_lease_floor: Timestamp::MIN, writer_history_floor: 0,
            },
            through, last_masking: Lsn(0), depth: 0, owed: Vec::new(),
        };
        let stated = ColdRoot::Root(root.clone());
        let digest = rtdb_log::root_digest(&stated.encode().unwrap());
        ColdImage::of(&stated, RootBasis::Own(RootCut { database, through, digest })).unwrap();
        publication::put_unstaged_root(self.catalogs.store.as_ref(), database, 1, &root).await.unwrap();
        self.log.admin().trim(cursor, digest).await.unwrap()
    }
}

#[tokio::test]
async fn a_follower_reads_from_the_birth_and_goes_on_from_its_own_head() {
    let mut born = Born::new().await;
    let mut follower = born.follower();
    assert_eq!(follower.catch_up_head().await.unwrap().head, Lsn(0), "a born log holds no record");
    born.append(3).await;
    assert_eq!(follower.catch_up_to(Lsn(2)).await.unwrap().head, Lsn(2));
    assert_eq!(follower.catch_up_head().await.unwrap().head, Lsn(3));
    let (append, frames) = born.append(2).await;

    // A writer that applied its own records stands on its packets once they are acknowledged.
    let mut state = Committed::read_through(born.log.as_ref(), &born.codec, &born.catalogs, WINDOW, Lsn(5), None).await.ok().unwrap();
    assert!(state.consumed().is_none());
    state.stand_on_acknowledged(std::slice::from_ref(&append)).unwrap();
    assert_eq!(state.consumed().as_ref(), Some(append.cursor()));
    let packet = CommittedPacket::acknowledged(&append, frames.clone()).unwrap();
    assert_eq!(state.index_retained_batch(&packet, Lsn(4), Lsn(5)).unwrap(), None);
    let digests: Vec<_> = frames.iter().flat_map(|frame| frame_digest(frame).unwrap()).collect();
    assert_eq!(state.frame_digests(Lsn(4), Lsn(5)), Some(digests));

    let ahead = follower.catch_up_head().await.unwrap();
    assert_eq!((ahead.head, ahead.floor, ahead.records.len()), (Lsn(5), Lsn(1), 5));
    assert_eq!(ahead.verify_unchanged_head(born.log.as_ref(), &born.codec).await.unwrap(), Some(Lsn(5)));
    assert!(ahead.verify_branch_prefix(born.log.as_ref(), &born.codec).await.unwrap());
}

#[tokio::test]
async fn a_trimmed_log_opens_from_its_installed_root_and_a_warm_follower_keeps_what_it_read() {
    let mut born = Born::new().await;
    let (append, _) = born.append(3).await;
    let (mut warm, mut behind) = (born.follower(), born.follower());
    behind.catch_up_to(Lsn(1)).await.unwrap();
    let state = warm.catch_up_head().await.unwrap();
    let root = born.trim(state, append.cursor()).await;
    assert_eq!(root.cursor().through(), Lsn(3));
    born.append(2).await;

    for mut opened in [born.follower(), behind] {
        let opened = opened.catch_up_head().await.unwrap();
        assert_eq!((opened.head, opened.floor, opened.records.len()), (Lsn(5), Lsn(4), 2));
    }
    assert_eq!(warm.catch_up_head().await.unwrap().head, Lsn(5));
    let below = Committed::read_through(born.log.as_ref(), &born.codec, &born.catalogs, WINDOW, Lsn(2), None).await;
    assert_eq!(below.err().unwrap().into_anomaly().code, rtdb_value::error::HISTORY_WINDOW);
}

#[tokio::test]
async fn a_restored_cut_is_proven_only_by_the_packet_that_committed_its_frame() {
    let mut born = Born::new().await;
    let (append, frames) = born.append(3).await;
    let database = born.codec.database_id().0;
    let packet = CommittedPacket::acknowledged(&append, frames.clone()).unwrap();
    let frame = &frames[1];
    let exact = |sealed: Vec<u8>, frame_digest| RestoreCutProof::Exact(ExactRestoreCut {
        seal: RestoredCutSeal { frame_digest, sealed },
        frame: rtdb_frame_evidence::stored_frame::StoredFrame::decode(&frame.body).unwrap().opening.encode().unwrap(),
    });
    let judge = |proof: &RestoreCutProof, database, version| {
        authenticates_restore(proof, database, Version(version), None, born.log.as_ref()).map_err(|refused| refused.code)
    };
    let invalid = Err(rtdb_history::errors::INVALID_RESTORE);
    let (sealed, digest) = (packet.encode().unwrap().to_vec(), frame_digest(frame).unwrap());
    let proof = exact(sealed.clone(), digest);
    assert_eq!(judge(&proof, database, 2), Ok(()));
    assert_eq!(judge(&proof, database, 3), invalid);
    assert_eq!(judge(&proof, [9; 16], 2), invalid);
    assert_eq!(judge(&exact(sealed.clone(), [4; 32]), database, 2), invalid);
    assert_eq!(judge(&exact(Vec::new(), digest), database, 2), invalid);

    // Another record in the place of a committed one.
    let mut forged = frames.clone();
    forged[2].body = frames[1].body.clone();
    let forged = CommittedPacket::new(Lsn(1), forged, append.proof().clone()).unwrap();
    assert_eq!(judge(&exact(forged.encode().unwrap().to_vec(), digest), database, 2), invalid);
    // The first frame of this log is a birth without a parent.
    assert_eq!(judge(&RestoreCutProof::ForkBirth(sealed), database, 0), invalid);
}
