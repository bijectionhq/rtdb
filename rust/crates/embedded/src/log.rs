//! Synchronous embedded decision projection. The same logical writer and reader
//! perform all log operations in a directory and on a simulated disk.
use std::{io, sync::Arc};

use futures::TryStreamExt;
use bijection_effects::Key32;
use rtdb_frame_evidence::frame_header::DecisionKind;
use rtdb_log::{
    AppendBatch, AppendOutcome, DurableRoot, Frame, RtdbLog, Settlement, State, StorageRefusal,
    VerifiedAppend, Writer, root_digest,
};
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

use rtdb_local_log::{Client, InstallationId, Opening};
use crate::{
    decision_log::{Claim, Decision, DecisionLog, Pending, Refusal, Replay, ReplayLog, ReplayedLog, Settled, Tip},
    images::{Basis, Images, Root},
    record,
    site::{Session, Site},
};
use self::log_step::{Admission, Ahead, Interrupted, Refused};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod log_step;

const MAX_BYTES: usize = 16 << 20;
const MAX_RECORDS: usize = 4096;
const OVERHEAD: usize = rtdb_log::FRAME_HEADER_BYTES + 13;
/// What may follow a root before the next one is due.
const COMPACTION_BYTES: u64 = 64 << 20;
const COMPACTION_DECISIONS: u64 = 1 << 14;

fn invalid() -> io::Error { io::ErrorKind::InvalidData.into() }
fn stopped() -> io::Error { io::ErrorKind::NotConnected.into() }
fn storage(error: impl std::fmt::Debug) -> io::Error { io::Error::other(format!("{error:?}")) }

pub enum Unfinished {
    Refused(io::Error),
    Unknown(io::Error),
}

impl From<Unfinished> for io::Error {
    fn from(value: Unfinished) -> Self {
        match value { Unfinished::Refused(error) | Unfinished::Unknown(error) => error }
    }
}

pub struct Opened {
    pub log: EmbeddedLog,
    pub client: Client,
}

struct Projection {
    client: Client,
    database: DatabaseId,
    state_probe: rtdb_log::StateProbe,
    images: Images,
    root: Root,
    basis: DurableRoot,
    root_tip: Tip,
    image: Zeroizing<Vec<u8>>,
}

pub struct Prepared {
    projection: Projection,
    site: Site,
}

pub struct Replayed {
    projection: Projection,
    site: Site,
    writer: Writer,
    tip: Tip,
    through: Lsn,
}

struct Waiting {
    kind: DecisionKind,
    tip: Tip,
    body: Zeroizing<Vec<u8>>,
}

/// One append, with the places that its frames take.
struct Packet {
    at: Lsn,
    through: Lsn,
    frames: Vec<Frame>,
    batch: AppendBatch,
}

enum Authority {
    Active(Arc<Writer>),
    Unsettled(Box<Claim>),
    Stopped,
}

pub struct EmbeddedLog {
    authority: Authority,
    projection: Projection,
    tip: Tip,
    latest: VerifiedAppend,
    shown: (Tip, VerifiedAppend),
    waiting: Vec<Waiting>,
    waiting_bytes: usize,
    appended: u64,
    session: Session,
}

pub fn create(
    site: Site, id: [u8; 16], key: &[u8; 32], installation: InstallationId, effects: rtdb_effects::Effects, tip: Tip, image: &[u8],
) -> io::Result<Opened> {
    let client = site.connect(Key32::copied(key), installation, effects.clone(), Opening::Create)?;
    let images = Images::new(site.files.clone(), client.clone(), id, effects.entropy().clone());
    let digest = root_digest(&images.write_birth(tip, image)?.bytes);
    let database = DatabaseId(id);
    client.execute(move |log| async move { log.birth(database, digest).await })?.map_err(storage)?;
    let prepared = Prepared::load(site, client.clone(), database, images)?;
    if prepared.root() != (tip, image) { return Err(invalid()); }
    let (log, site) = prepared.replay(&mut |_| Err(invalid()))?.finish()?;
    site.created()?;
    Ok(Opened { log, client })
}

pub fn open(
    site: Site, id: [u8; 16], key: &[u8; 32], installation: InstallationId, effects: rtdb_effects::Effects,
) -> io::Result<Prepared> {
    let client = site.connect(Key32::copied(key), installation, effects.clone(), Opening::Existing)?;
    let images = Images::new(site.files.clone(), client.clone(), id, effects.entropy().clone());
    Prepared::load(site, client, DatabaseId(id), images)
}

fn durable(client: &Client, database: DatabaseId) -> io::Result<DurableRoot> {
    client.execute(move |log| async move { log.durable_root(database).await })?.map_err(storage)?.ok_or_else(invalid)
}

impl Prepared {
    fn load(site: Site, client: Client, database: DatabaseId, images: Images) -> io::Result<Self> {
        let basis = durable(&client, database)?;
        let selected = if log_step::is_birth(basis.cursor().through().0) {
            Basis::Birth(basis.digest())
        } else {
            Basis::Checkpoint(basis.digest())
        };
        let (root, root_tip, image) = images.read(&selected)?;
        let state_probe = client.adapter().state_probe(database);
        Ok(Self { projection: Projection { client, database, state_probe, images, root, basis, root_tip, image }, site })
    }

    pub fn client(&self) -> &Client { &self.projection.client }
}

impl Projection {
    fn replay(&self, through: Lsn, apply: &mut Replay<'_>) -> io::Result<Tip> {
        let tip = self.root_tip;
        let seen = self.basis.cursor().through();
        let first = match log_step::ahead(seen.0, through.0) {
            Ahead::Lost => return Err(invalid()),
            Ahead::Nothing => return Ok(tip),
            Ahead::From(first) => Lsn(first),
        };
        self.replay_range(first, seen, through, tip, apply)
    }

    fn replay_range(&self, first: Lsn, mut seen: Lsn, through: Lsn, mut tip: Tip, apply: &mut Replay<'_>) -> io::Result<Tip> {
        let database = self.database;
        let mut records = self.client.execute(move |log| async move { log.read(database, first, through) })?.map_err(storage)?;
        while let Ahead::From(at) = log_step::ahead(seen.0, through.0) {
            let (remaining, item) = self.client.execute(move |_| async move {
                let item = records.try_next().await;
                (records, item)
            })?;
            records = remaining;
            let (position, frame) = item.map_err(storage)?.ok_or_else(invalid)?;
            if !log_step::is_at(position.0, at, 0) { return Err(invalid()); }
            tip = record::deliver(frame, tip, apply)?;
            seen = position;
        }
        Ok(tip)
    }
}

impl ReplayLog for Prepared {
    type Replayed = Replayed;

    fn root(&self) -> (Tip, &[u8]) { (self.projection.root_tip, &self.projection.image) }

    fn replay(self, apply: &mut Replay<'_>) -> io::Result<Replayed> {
        let Self { projection, site } = self;
        let database = projection.database;
        let (writer, through) = projection.client.execute(move |log| async move {
            let writer = log.open_writer(database).await.map_err(storage)?;
            let through = log.tip(database).await.map_err(storage)?;
            Ok::<_, io::Error>((writer, through))
        })??;
        if durable(&projection.client, database)? != projection.basis { return Err(invalid()); }
        let tip = projection.replay(through, apply)?;
        Ok(Replayed { projection, site, writer, tip, through })
    }
}

/// A marker gives the projection a fresh verified cursor, including at birth
/// and between successive checkpoints without an intervening decision.
fn marker(projection: &Projection, writer: Arc<Writer>, through: Lsn, tip: Tip) -> io::Result<VerifiedAppend> {
    let frame = record::frame(projection.database, writer.generation().epoch(), tip, None, &[]);
    let batch = AppendBatch::new(through.next().ok_or_else(invalid)?, &[frame]).map_err(storage)?;
    match projection.client.execute(move |_| async move { writer.append_payloads(batch).await })? {
        AppendOutcome::Committed(verified) => Ok(verified),
        AppendOutcome::Refused(error) => Err(storage(error)),
        AppendOutcome::NeedsRoll(reason) => Err(storage(reason)),
        AppendOutcome::Unknown(_) => Err(stopped()),
    }
}

impl Replayed {
    pub fn finish(self) -> io::Result<(EmbeddedLog, Site)> {
        let Self { projection, site, writer, tip, through } = self;
        let writer = Arc::new(writer);
        let latest = marker(&projection, writer.clone(), through, tip)?;
        let retirement = projection.images.retirement(&projection.root, &site.image_turn)?;
        if log_step::trims_again(projection.basis.cursor().through().0, retirement.pending()) {
            let basis = projection.basis.clone();
            projection.client.execute(move |log| async move {
                log.admin().trim(basis.cursor(), basis.digest()).await
            })?.map_err(storage)?;
        }
        retirement.drop_keys()?;
        retirement.finish()?;
        let log = EmbeddedLog {
            authority: Authority::Active(writer), projection, tip, shown: (tip, latest.clone()), latest,
            waiting: Vec::new(), waiting_bytes: 0, appended: 0, session: site.session.clone(),
        };
        Ok((log, site))
    }
}

impl ReplayedLog for Replayed {
    fn tip(&self) -> Tip { self.tip }
    fn activate(self) -> io::Result<Box<dyn DecisionLog>> { Ok(Box::new(self.finish()?.0)) }
}

impl EmbeddedLog {
    fn active(&self) -> io::Result<Arc<Writer>> {
        match &self.authority {
            Authority::Active(writer) => Ok(writer.clone()),
            Authority::Unsettled(_) | Authority::Stopped => Err(stopped()),
        }
    }

    fn require_current(&self) -> io::Result<Arc<Writer>> {
        let writer = self.active()?;
        let state = self.projection.client.check_state(&self.projection.state_probe)?.map_err(storage)?;
        if state != Some(State::Writing(writer.generation())) { return Err(stopped()); }
        Ok(writer)
    }

    pub fn replace_root(&mut self, image: &[u8]) -> Result<(), Unfinished> {
        let turn = self.projection.images.lock().map_err(Unfinished::Refused)?;
        let writer = self.require_current().map_err(Unfinished::Refused)?;
        if !self.waiting.is_empty() { return Err(Unfinished::Refused(invalid())); }
        let root = self.projection.images.write(&self.projection.root, self.tip, image).map_err(Unfinished::Refused)?;
        let digest = root_digest(&root.bytes);
        self.projection.images.read_back(&digest, self.tip).map_err(Unfinished::Refused)?;
        self.authority = Authority::Stopped;
        let marker = marker(&self.projection, writer.clone(), self.latest.cursor().through(), self.tip)
            .map_err(Unfinished::Unknown)?;
        let cursor = marker.cursor().clone();
        let basis = self.projection.client.execute(move |log| async move {
            log.admin().trim(&cursor, digest).await
        }).map_err(Unfinished::Unknown)?.map_err(|why| Unfinished::Unknown(storage(why)))?;
        if !crate::storage_step::trim_confirmed(basis.cursor() == marker.cursor(), basis.matches(&root.bytes)) { return Err(Unfinished::Unknown(invalid())); }
        self.install_root(root, basis, marker, image);
        let retirement = self.projection.images.retirement(&self.projection.root, &turn).map_err(Unfinished::Unknown)?;
        retirement.drop_keys().map_err(Unfinished::Unknown)?;
        retirement.finish().map_err(Unfinished::Unknown)?;
        self.authority = Authority::Active(writer);
        Ok(())
    }

    fn install_root(&mut self, root: Root, basis: DurableRoot, marker: VerifiedAppend, image: &[u8]) {
        self.projection.root = root;
        self.projection.basis = basis;
        self.projection.root_tip = self.tip;
        self.projection.image = Zeroizing::new(image.to_vec());
        self.latest = marker;
        self.shown = (self.tip, self.latest.clone());
        self.appended = 0;
    }

    pub fn rekey(&mut self, key: [u8; 32]) -> Result<(), Unfinished> {
        let _turn = self.projection.images.lock().map_err(Unfinished::Refused)?;
        let writer = self.require_current().map_err(Unfinished::Refused)?;
        self.authority = Authority::Stopped;
        self.projection.client.rekey(Key32::new(key)).map_err(Unfinished::Unknown)?;
        self.authority = Authority::Active(writer);
        Ok(())
    }
}

fn fingerprint(frames: &[Frame]) -> [u8; 32] {
    let mut digest = Sha256::new();
    for frame in frames {
        digest.update(frame.cut.database_id());
        digest.update(frame.cut.version().0.to_be_bytes());
        digest.update(frame.epoch.0.to_be_bytes());
        digest.update((frame.body.len() as u64).to_be_bytes());
        digest.update(&frame.body);
    }
    digest.finalize().into()
}

impl EmbeddedLog {
    /// Sends everything that waits as one append.
    fn send(&mut self, writer: Arc<Writer>) -> Settled {
        let Some(last) = self.waiting.last() else { return Settled::Held(self.tip) };
        let tip = last.tip;
        let bytes = std::mem::take(&mut self.waiting_bytes);
        let generation = writer.generation();
        let Some(packet) = self.packet(generation) else { return Settled::Refused(Refusal::NotSent) };
        self.dispatch_packet(writer, packet, tip, bytes)
    }

    fn dispatch_packet(&mut self, writer: Arc<Writer>, packet: Packet, tip: Tip, bytes: usize) -> Settled {
        let generation = writer.generation();
        let Packet { at, through, frames, batch } = packet;
        match self.projection.client.execute(move |_| async move { writer.append_payloads(batch).await }) {
            Ok(outcome) => self.answered(outcome, tip, bytes),
            Err(_) => self.suspend(Pending::Interrupted { at, through, generation, digest: fingerprint(&frames) }, tip),
        }
    }

    /// Takes the waiting decisions. None where the log has no place for them.
    fn packet(&mut self, generation: rtdb_log::Generation) -> Option<Packet> {
        let database = self.projection.database;
        let frames: Vec<_> = self.waiting.drain(..).map(|decision| {
            record::frame(database, generation.epoch(), decision.tip, Some(decision.kind), &decision.body)
        }).collect();
        let at = self.latest.cursor().next()?;
        let through = Lsn(log_step::last_position(at.0, frames.len() as u64)?);
        let batch = AppendBatch::new(at, &frames).ok()?;
        Some(Packet { at, through, frames, batch })
    }

    fn answered(&mut self, outcome: AppendOutcome, tip: Tip, bytes: usize) -> Settled {
        match outcome {
            AppendOutcome::Committed(verified) => self.held(verified, tip, bytes),
            AppendOutcome::Unknown(claim) => self.suspend(Pending::Submitted(claim), tip),
            AppendOutcome::Refused(why) => self.refused(why),
            AppendOutcome::NeedsRoll(_) => Settled::Refused(Refusal::NotSent),
        }
    }

    fn held(&mut self, verified: VerifiedAppend, tip: Tip, bytes: usize) -> Settled {
        if self.tip.version != tip.version { self.shown = (tip, verified.clone()); }
        self.latest = verified;
        self.tip = tip;
        self.appended = self.appended.saturating_add(bytes as u64);
        Settled::Held(tip)
    }

    fn refused(&mut self, why: StorageRefusal) -> Settled {
        let fenced = matches!(why, StorageRefusal::Fenced | StorageRefusal::Changed);
        let max = if let StorageRefusal::TooLarge { max } = why { Some(max) } else { None };
        self.apply_refusal(log_step::refused(fenced, max, OVERHEAD))
    }

    fn apply_refusal(&mut self, refusal: Refused) -> Settled {
        Settled::Refused(match refusal {
            Refused::Superseded => {
                self.authority = Authority::Stopped;
                Refusal::Superseded
            }
            Refused::TooLarge { limit } => Refusal::TooLarge { limit },
            Refused::NotSent => Refusal::NotSent,
        })
    }

    fn suspend(&mut self, packet: Pending, tip: Tip) -> Settled {
        let claim = Box::new(Claim { incarnation: self.incarnation(), packet, tip });
        self.authority = Authority::Unsettled(claim.clone());
        Settled::Unknown(claim)
    }

    fn interrupted(&self, at: Lsn, through: Lsn, generation: rtdb_log::Generation, digest: [u8; 32]) -> io::Result<Settlement> {
        let writer = self.require_current()?;
        let (covered, latest) = (self.projection.basis.cursor().through(), self.latest.cursor().through());
        match log_step::interrupted(writer.generation() == generation, covered.0, at.0, latest.0, through.0) {
            Interrupted::Undecided => return Ok(Settlement::Undecided),
            Interrupted::Excluded => return Ok(Settlement::Excluded),
            Interrupted::Compared => {}
        }
        self.compare_packet(at, through, digest)
    }

    fn admit_decision(&self, decision: &Decision<'_>) -> Result<usize, Refusal> {
        let last = self.waiting.last().map_or(self.tip, |last| last.tip);
        let admission = log_step::admission(
            matches!(self.authority, Authority::Active(_)), decision.prior() == last, self.waiting.len(), self.waiting_bytes,
            decision.body().len(), OVERHEAD, MAX_RECORDS, MAX_BYTES,
        );
        Self::admission_bytes(admission, self.append_limit())
    }

    fn admission_bytes(admission: Admission, limit: usize) -> Result<usize, Refusal> {
        match admission {
            Admission::Waits(bytes) => Ok(bytes),
            Admission::NotSent => Err(Refusal::NotSent),
            Admission::OutOfOrder => Err(Refusal::OutOfOrder),
            Admission::TooLarge => Err(Refusal::TooLarge { limit }),
        }
    }

    fn packet_verdict(&self, pending: &Pending) -> io::Result<Settlement> {
        Ok(match pending {
            Pending::Submitted(packet) => {
                let packet = packet.clone();
                self.projection.client.execute(move |log| async move { log.settle(&packet).await })?.map_err(storage)?
            }
            Pending::Interrupted { at, through, generation, digest } => {
                if self.unsettled().is_some() { Settlement::Undecided }
                else { self.interrupted(*at, *through, *generation, *digest)? }
            }
        })
    }

    fn compare_packet(&self, at: Lsn, through: Lsn, digest: [u8; 32]) -> io::Result<Settlement> {
        let database = self.projection.database;
        let frames = self.projection.client.execute(move |log| async move {
            log.read(database, at, through)?.try_collect::<Vec<_>>().await
        })?.map_err(storage)?;
        let packet = Self::ordered_packet(frames, at, through)?;
        Ok(if fingerprint(&packet) == digest { Settlement::Admitted } else { Settlement::Excluded })
    }

    fn ordered_packet(frames: Vec<(Lsn, Frame)>, at: Lsn, through: Lsn) -> io::Result<Vec<Frame>> {
        if !log_step::is_whole(frames.len() as u64, at.0, through.0) { return Err(invalid()); }
        let mut packet = Vec::with_capacity(frames.len());
        for (index, (position, frame)) in frames.into_iter().enumerate() {
            if !log_step::is_at(position.0, at.0, index as u64) { return Err(invalid()); }
            packet.push(frame);
        }
        Ok(packet)
    }
}

impl DecisionLog for EmbeddedLog {
    fn incarnation(&self) -> [u8; 16] { self.projection.root.incarnation }

    fn answer_guard(&self) -> io::Result<Arc<dyn Send + Sync>> {
        let delivery = self.projection.images.guard()?;
        self.require_current()?;
        Ok(Arc::new((self.session.clone(), delivery)))
    }

    fn guarded_clock(&self) -> io::Result<Option<rtdb_local_log::ClockReading>> {
        let _delivery = self.projection.images.guard()?;
        let writer = self.active()?;
        let (reading, state) = self.projection.client.clock_and_state(&self.projection.state_probe)?;
        if state.map_err(storage)? != Some(State::Writing(writer.generation())) {
            return Err(stopped());
        }
        Ok(Some(reading))
    }

    fn root(&self) -> (Tip, &[u8]) { (self.projection.root_tip, &self.projection.image) }
    fn tip(&self) -> Tip { self.tip }
    fn append_limit(&self) -> usize { MAX_BYTES - OVERHEAD }

    fn append(&mut self, decision: Decision<'_>) -> Result<(), Refusal> {
        let bytes = self.admit_decision(&decision)?;
        self.waiting.push(Waiting {
            kind: decision.kind(), tip: decision.next(), body: Zeroizing::new(decision.body().to_vec()),
        });
        self.waiting_bytes = bytes;
        Ok(())
    }

    fn barrier(&mut self) -> Settled {
        let writer = match &self.authority {
            Authority::Active(writer) => writer.clone(),
            Authority::Unsettled(claim) => return Settled::Unknown(claim.clone()),
            Authority::Stopped => return Settled::Refused(Refusal::NotSent),
        };
        self.send(writer)
    }

    fn unsettled(&self) -> Option<&Claim> {
        match &self.authority {
            Authority::Unsettled(claim) => Some(claim),
            Authority::Active(_) | Authority::Stopped => None,
        }
    }

    fn settle(&self, claim: &Claim) -> io::Result<Settled> {
        if claim.incarnation != self.incarnation() { return Err(io::ErrorKind::InvalidInput.into()); }
        let verdict = self.packet_verdict(&claim.packet)?;
        Ok(match verdict {
            Settlement::Admitted => Settled::Held(claim.tip()),
            Settlement::Excluded => Settled::Refused(Refusal::Excluded),
            Settlement::Undecided => Settled::Unknown(Box::new(claim.clone())),
            Settlement::DeclaredLoss { covered } => Settled::DeclaredLoss(crate::decision_log::DeclaredLoss { covered }),
        })
    }

    fn replay(&self, each: &mut Replay<'_>) -> io::Result<()> {
        self.require_current()?;
        if self.projection.replay(self.latest.cursor().through(), each)? != self.tip { return Err(invalid()); }
        Ok(())
    }

    fn checkpoint(&mut self, image: &[u8]) -> io::Result<()> { Ok(self.replace_root(image)?) }

    fn witness(&self) -> io::Result<(Tip, VerifiedAppend)> {
        self.require_current()?;
        Ok(self.shown.clone())
    }

    fn compaction_due(&self) -> bool {
        let root = self.projection.root_tip.sequence;
        log_step::compacts(self.appended, COMPACTION_BYTES, self.tip.sequence, root, COMPACTION_DECISIONS)
    }
}

impl Drop for EmbeddedLog {
    fn drop(&mut self) {
        self.authority = Authority::Stopped;
        self.projection.client.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_local_log::own_installation;
    use crate::site;
    use rtdb_storage_encoding::coord::Version;

    const ID: [u8; 16] = [8; 16];
    const KEY: [u8; 32] = [5; 32];

    fn new_log(path: &std::path::Path) -> io::Result<EmbeddedLog> {
        Ok(create(site::create(path)?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects(),
            Tip::birth(Version(0)), b"birth")?.log)
    }

    fn reopen(path: &std::path::Path) -> io::Result<EmbeddedLog> {
        let prepared = open(site::open(path)?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects())?;
        Ok(prepared.replay(&mut |_| Ok(()))?.finish()?.0)
    }

    #[test]
    fn a_published_site_with_an_empty_log_stays_empty() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        drop(new_log(&path)?);
        std::fs::rename(path.join("log"), parent.path().join("original"))?;
        std::fs::create_dir(path.join("log"))?;
        assert!(reopen(&path).is_err());
        assert_eq!(std::fs::read_dir(path.join("log"))?.count(), 0);
        Ok(())
    }

    #[test]
    fn another_store_cannot_supply_the_birth_of_an_open_log() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let first = parent.path().join("first");
        let other = parent.path().join("other");
        let incarnation = new_log(&first)?.projection.root.incarnation;
        let foreign = new_log(&other)?.projection.root.incarnation;
        assert_ne!(incarnation, foreign);
        std::fs::rename(first.join("images"), parent.path().join("original"))?;
        std::fs::rename(other.join("images"), first.join("images"))?;
        assert!(reopen(&first).is_err());
        std::fs::rename(first.join("images"), other.join("images"))?;
        std::fs::rename(parent.path().join("original"), first.join("images"))?;
        assert_eq!(reopen(&first)?.projection.root.incarnation, incarnation);
        Ok(())
    }

    #[test]
    fn a_birth_root_that_replaced_the_first_one_opens_nothing() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let log = new_log(&path)?;
        log.projection.images.write_birth(log.tip(), b"forged")?;
        drop(log);
        assert_eq!(reopen(&path).err().unwrap().kind(), io::ErrorKind::InvalidData);
        Ok(())
    }

    #[test]
    fn a_log_opens_from_its_birth_root_until_the_first_checkpoint_names_another() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        drop(new_log(&path)?);
        for _ in 0..2 { assert_eq!(reopen(&path)?.root().1, b"birth"); }
        reopen(&path)?.checkpoint(b"held")?;
        for _ in 0..2 { assert_eq!(reopen(&path)?.root().1, b"held"); }
        Ok(())
    }

    #[test]
    fn a_checkpoint_and_an_opening_leave_no_key_of_another_image() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let mut log = new_log(&path)?;
        let birth = std::fs::read(path.join("images/birth.image"))?;
        log.checkpoint(b"held")?;
        assert!(!log.projection.images.holds_key(&birth)?);
        let abandoned = log.projection.images.write(&log.projection.root, log.tip(), b"abandoned")?;
        assert!(log.projection.images.holds_key(&abandoned.bytes)?);
        for name in log.projection.images.unkept(&log.projection.root)? { std::fs::remove_file(path.join("images").join(name))?; }
        drop(log);
        let log = reopen(&path)?;
        assert_eq!(log.root().1, b"held");
        assert!(!log.projection.images.holds_key(&abandoned.bytes)?);
        Ok(())
    }

    #[cfg(feature = "sim")]
    #[test]
    fn a_simulated_log_reply_excludes_direct_checkpoint_until_delivery() -> io::Result<()> {
        let simulation = crate::Simulation::over(std::sync::Arc::new(crate::FaultDisk::new(1, crate::DiskFaults::NONE)));
        let mut log = create(simulation.create()?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects(),
            Tip::birth(Version(0)), b"birth")?.log;
        let (first, second) = (log.answer_guard()?, log.answer_guard()?);
        drop(first);
        assert_eq!(log.checkpoint(b"blocked").unwrap_err().kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(log.root().1, b"birth");
        drop(second);
        log.checkpoint(b"held")?;
        drop(log);
        let prepared = open(simulation.open()?, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects())?;
        let log = prepared.replay(&mut |_| Ok(()))?.finish()?.0;
        assert_eq!(log.root().1, b"held");
        Ok(())
    }

    #[test]
    fn a_log_reply_excludes_direct_checkpoint_until_delivery() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let mut log = new_log(&path)?;
        let answer = log.answer_guard()?;
        std::fs::remove_file(path.join("session.lock"))?;
        assert_eq!(log.checkpoint(b"blocked").unwrap_err().kind(), io::ErrorKind::ResourceBusy);
        assert_eq!(log.root().1, b"birth");
        drop(answer);
        log.checkpoint(b"held")?;
        drop(log);
        assert_eq!(reopen(&path)?.root().1, b"held");
        Ok(())
    }

    #[test]
    fn stale_checkpoint_cannot_stage_or_retire_successor_images() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let mut first = new_log(&path)?;
        first.checkpoint(b"first")?;
        std::fs::remove_file(path.join("session.lock"))?;
        let mut second = reopen(&path)?;
        second.checkpoint(b"second")?;
        assert!(first.checkpoint(b"stale").is_err());
        let turn = second.projection.images.lock()?;
        assert!(!second.projection.images.retirement(&second.projection.root, &turn)?.pending());
        drop((turn, first, second));
        assert_eq!(reopen(&path)?.root().1, b"second");
        Ok(())
    }

    #[test]
    fn one_barrier_replays_both_decisions_and_proves_only_its_own_database() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let mut log = new_log(&path)?;
        let first = Decision::new(log.tip(), DecisionKind::Submit, Version(1), b"submit").unwrap();
        let second = Decision::new(first.next(), DecisionKind::Answers, Version(1), b"reply").unwrap();
        log.append(first).unwrap();
        log.append(second).unwrap();
        assert!(matches!(log.barrier(), Settled::Held(tip) if tip == second.next()));
        let (_, receipt) = log.witness()?;
        let backend = log.projection.client.backend();
        assert_eq!(backend.verify_commit_proof(DatabaseId(ID), receipt.proof()).unwrap(), *receipt.cursor());
        assert!(backend.verify_commit_proof(DatabaseId([4; 16]), receipt.proof()).is_err());
        assert!(backend.verify_loss(DatabaseId(ID), receipt.proof()).is_err());
        drop(backend);
        drop(log);
        let mut recovered = Vec::new();
        let log = reopen(&path)?;
        log.replay(&mut |decision| { recovered.push(decision.body().to_vec()); Ok(()) })?;
        assert_eq!(recovered, [b"submit".to_vec(), b"reply".to_vec()]);
        Ok(())
    }
}
