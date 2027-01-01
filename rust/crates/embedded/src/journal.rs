//! The opaque journal of a family, installation or attachment: a [`crate::journal::contract::Journal`] over the decision log of a
//! standalone database. It adds to `log` what an opaque journal has more: objects larger than one append, a checkpoint of a
//! prefix, and settlement by position and digest.
//!
//! A checkpoint retires the evidence of every decision that it covers. For the ones behind it, the journal keeps the digest of
//! each held decision, which an opening computes again after it fixed the end of every earlier segment.
use std::io;
use rtdb_effects::Effects;

use crate::journal::contract::{
    AnswerGuard, CommitError, Expectation, Held, Journal, Position, RekeyError, Replay, Settlement, Write,
};
use crate::decision_log::{Decision, DecisionLog as _, ReplayLog as _, Settled, Tip};
use rtdb_frame_evidence::frame_header::DecisionKind;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::timestamp::Timestamp;
use sha2::{Digest, Sha256};

use rtdb_local_log::{Client, own_installation};
use crate::{
    log::{self, EmbeddedLog, Opened, Unfinished},
    site::{self, Kind, Site},
};
use self::{
    journal_step::{Append, Checkpoint, Registration, Standing},
    object::{Assembly, Root, RootWriter},
};

pub(crate) mod contract;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod journal_step;
mod journal_w34_step;
mod object;

/// The largest decision and the largest image.
const OBJECT_LIMIT: usize = 256 << 20;

fn installation(kind: Kind, id: [u8; 16]) -> [u8; 16] {
    let registration = match kind {
        Kind::Family => Registration::Family,
        Kind::Installation => Registration::Installation,
        Kind::Attachment => Registration::Attachment,
    };
    let digest = Sha256::new().chain_update(b"rtdb/local/installation/v1")
        .chain_update([journal_step::domain(registration)]).chain_update(id).finalize();
    let mut installation = [0; 16];
    installation.copy_from_slice(digest.split_at(16).0);
    installation
}

fn digest(bytes: &[u8]) -> [u8; 32] { Sha256::digest(bytes).into() }

fn refused(kind: io::ErrorKind, message: &'static str) -> Unfinished { Unfinished::Refused(io::Error::new(kind, message)) }

struct BoundJournal {
    log: EmbeddedLog,
    /// After the log, so that the log ends first.
    client: Client,
    installation: [u8; 16],
    root: Root,
    /// Of every held decision behind the root, in order.
    digests: Vec<[u8; 32]>,
}

pub(crate) fn create(
    path: &std::path::Path, kind: Kind, id: [u8; 16], key: &[u8; 32], effects: Effects, image: &[u8],
) -> io::Result<Box<dyn Journal>> {
    BoundJournal::create(kind, id, key, effects, image, || site::create_registered(path, kind))
}

pub(crate) fn open(
    path: &std::path::Path, kind: Kind, id: [u8; 16], key: &[u8; 32], effects: Effects,
) -> io::Result<Box<dyn Journal>> {
    BoundJournal::open(kind, id, key, effects, site::open_registered(path, kind)?)
}

impl BoundJournal {
    fn create(
        kind: Kind, id: [u8; 16], key: &[u8; 32], effects: Effects, image: &[u8], site: impl FnOnce() -> io::Result<Site>,
    ) -> io::Result<Box<dyn Journal>> {
        if !journal_step::image_fits(image.len(), OBJECT_LIMIT) { return Err(io::ErrorKind::InvalidInput.into()); }
        let site = site()?;
        let installation = installation(kind, id);
        let bytes = RootWriter::new(0, image).finish();
        let Opened { log, client } = log::create(
            site, installation, key, own_installation(&installation)?, effects, Tip::birth(Version(0)), &bytes,
        )?;
        Ok(Box::new(Self { log, client, installation, root: Root::read(&bytes)?, digests: Vec::new() }))
    }

    fn open(kind: Kind, id: [u8; 16], key: &[u8; 32], effects: Effects, site: Site) -> io::Result<Box<dyn Journal>> {
        let installation = installation(kind, id);
        let prepared = log::open(site, installation, key, own_installation(&installation)?, effects)?;
        let client = prepared.client().clone();
        let mut digests = Vec::new();
        let root = {
            let (_, bytes) = prepared.root();
            Root::carried(bytes, &mut |decision| { digests.push(digest(decision)); Ok(()) })?;
            Root::read(bytes)?
        };
        let mut assembly = Assembly::default();
        let replayed = prepared.replay(&mut |record| {
            digests.extend(assembly.take(record.body())?.map(|decision| digest(&decision)));
            Ok(())
        })?;
        let (log, _) = replayed.finish()?;
        Ok(Box::new(Self { log, client, installation, root, digests }))
    }

    /// The digest of the held decision at `at`, which no checkpoint covers.
    fn held(&self, at: u64) -> Option<&[u8; 32]> {
        let behind = journal_step::digest_slot(self.root.through, at)?;
        self.digests.get(usize::try_from(behind).ok()?)
    }

    /// A decision is held at once if the same one has the position already.
    fn append(&mut self, at: u64, digest: [u8; 32], bytes: &[u8]) -> Result<(), Unfinished> {
        let same = self.held(at).map(|held| *held == digest);
        let action = journal_step::append_action(self.root.through, self.digests.len() as u64, at, same);
        self.execute_append(action, digest, bytes)
    }

    fn execute_append(&mut self, action: Append, digest: [u8; 32], bytes: &[u8]) -> Result<(), Unfinished> {
        match action {
            Append::Covered => return Err(refused(io::ErrorKind::InvalidInput, "a checkpoint covers the position")),
            Append::Conflict => return Err(refused(io::ErrorKind::InvalidData, "another decision has the position")),
            Append::Retry => return self.log.answer_guard().map(drop).map_err(Unfinished::Refused),
            Append::Gap => return Err(refused(io::ErrorKind::InvalidInput, "the decision does not follow the last one")),
            Append::Write => self.write_decision(digest, bytes),
        }
    }

    fn write_decision(&mut self, digest: [u8; 32], bytes: &[u8]) -> Result<(), Unfinished> {
        for record in object::records(bytes, self.log.append_limit()) { self.append_record(&record)?; }
        self.digests.push(digest);
        Ok(())
    }

    /// Until the last record of a decision is held, the decision is not.
    fn append_record(&mut self, record: &[u8]) -> Result<(), Unfinished> {
        let tip = self.log.tip();
        let decision = journal_step::successor(tip.version.0)
            .and_then(|version| Decision::new(tip, DecisionKind::Submit, Version(version), record))
            .ok_or_else(|| refused(io::ErrorKind::InvalidData, "the journal has no position left"))?;
        self.log.append(decision).map_err(|refusal| Unfinished::Refused(io::Error::other(refusal)))?;
        match self.log.barrier() {
            Settled::Held(_) => Ok(()),
            Settled::Refused(refusal) => Err(Unfinished::Refused(io::Error::other(refusal))),
            Settled::Unknown(_) => Err(Unfinished::Unknown(io::Error::other("the outcome of the append is unknown"))),
            Settled::DeclaredLoss(loss) => Err(Unfinished::Unknown(io::Error::other(loss))),
        }
    }

    fn checkpoint(&mut self, through: u64, image: &[u8]) -> Result<(), Unfinished> {
        let action = journal_step::checkpoint_action(self.root.through, self.end(), through);
        if let Checkpoint::Outside = action {
            return Err(refused(io::ErrorKind::InvalidInput, "the checkpoint is outside of the held interval"));
        }
        let mut writer = RootWriter::new(through, image);
        if let Checkpoint::CarrySuffix = action {
            self.replay(&mut |at, decision| {
                if !journal_step::is_covered(at, through) { writer.carry(decision); }
                Ok(())
            }).map_err(Unfinished::Refused)?;
        }
        let replaced = self.log.replace_root(&writer.finish());
        self.follow_root().map_err(Unfinished::Unknown)?;
        replaced
    }

    /// Takes the root that the log has now. An erasure that failed leaves the new one in force.
    fn follow_root(&mut self) -> io::Result<()> {
        let root = Root::read(self.log.root().1)?;
        let newly = journal_step::newly_covered(self.root.through, root.through);
        let covered = usize::try_from(newly).map_err(io::Error::other)?;
        self.digests.drain(..journal_step::retired_digests(covered, self.digests.len()));
        self.root = root;
        Ok(())
    }

    fn decision_standing(&self, expected: Expectation, at: u64) -> Standing {
        if journal_step::is_covered(at, self.root.through) { return Standing::Retired; }
        journal_step::decision_standing(self.held(at) == Some(&expected.digest))
    }

    fn checkpoint_standing(&self, expected: Expectation, at: u64) -> Standing {
        let (through, image) = self.root();
        let same_image = journal_step::compares_image(at, through) && digest(image) == expected.digest;
        journal_step::checkpoint_standing(at, through, same_image)
    }
}

fn commit_result(written: Result<(), Unfinished>, expected: Expectation) -> Result<Held, CommitError> {
    match written {
        Ok(()) => Ok(Held(expected)),
        Err(Unfinished::Refused(error)) => Err(CommitError::Refused(error)),
        Err(Unfinished::Unknown(error)) => Err(CommitError::Unknown(expected, error)),
    }
}

fn settlement(standing: Standing, expected: Expectation) -> Settlement {
    match standing {
        Standing::Retired => Settlement::Retired,
        Standing::Held => Settlement::Held(Held(expected)),
        Standing::Excluded => Settlement::Excluded,
    }
}

impl Journal for BoundJournal {
    fn incarnation(&self) -> [u8; 16] { self.log.incarnation() }
    fn answer_guard(&self) -> io::Result<AnswerGuard> { self.log.answer_guard().map(AnswerGuard::new) }
    fn object_limit(&self) -> usize { OBJECT_LIMIT }
    fn root(&self) -> (u64, &[u8]) { (self.root.through, self.root.image(self.log.root().1)) }
    fn end(&self) -> u64 { self.root.through + self.digests.len() as u64 }

    fn commit(&mut self, write: Write<'_>) -> Result<Held, CommitError> {
        if !journal_step::image_fits(write.bytes.len(), OBJECT_LIMIT) {
            return Err(CommitError::Refused(io::ErrorKind::InvalidInput.into()));
        }
        let expected = Expectation {
            installation: self.installation, incarnation: self.incarnation(), position: write.position, digest: digest(write.bytes),
        };
        let written = match write.position {
            Position::Decision(at) => self.append(at, expected.digest, write.bytes),
            Position::Checkpoint(through) => self.checkpoint(through, write.bytes),
        };
        commit_result(written, expected)
    }

    fn settle(&self, expected: Expectation) -> io::Result<Settlement> {
        let same_incarnation = expected.incarnation == self.incarnation();
        if !journal_step::names_store(expected.installation == self.installation, same_incarnation) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let _guard = self.answer_guard()?;
        let standing = match expected.position {
            Position::Decision(at) => self.decision_standing(expected, at),
            Position::Checkpoint(at) => self.checkpoint_standing(expected, at),
        };
        Ok(settlement(standing, expected))
    }

    fn clock(&self) -> io::Result<Timestamp> { Ok(self.client.clock()?.now) }

    fn withheld_clock(&self) -> io::Result<Option<Timestamp>> { Ok(self.client.clock()?.withheld) }

    fn confirm_clock(&self, about: Timestamp) -> io::Result<bool> { self.client.confirm_clock(about) }

    fn rekey(&mut self, key: [u8; 32]) -> Result<(), RekeyError> {
        self.log.rekey(key).map_err(|unfinished| match unfinished {
            Unfinished::Refused(error) => RekeyError::Refused(error),
            Unfinished::Unknown(error) => RekeyError::Unknown(error),
        })
    }

    fn replay(&self, apply: &mut Replay<'_>) -> io::Result<()> {
        let _guard = self.answer_guard()?;
        let mut previous = self.root.through;
        let mut deliver = |decision: &[u8]| -> io::Result<()> {
            let ordinal = journal_step::successor(previous).ok_or(io::ErrorKind::InvalidData)?;
            apply(ordinal, decision)?;
            previous = ordinal;
            Ok(())
        };
        Root::carried(self.log.root().1, &mut deliver)?;
        let mut assembly = Assembly::default();
        self.log.replay(&mut |record| assembly.take(record.body())?.map_or(Ok(()), |decision| deliver(&decision)))?;
        if !journal_w34_step::replays_whole(previous, self.end()) { return Err(io::ErrorKind::InvalidData.into()); }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{fs, path::Path};

    use super::*;

    const ID: [u8; 16] = [1; 16];
    const KEY: [u8; 32] = [2; 32];

    fn create(path: &Path, kind: Kind, image: &[u8]) -> io::Result<Box<dyn super::Journal>> {
        super::create(path, kind, ID, &KEY, rtdb_effects::system::effects(), image)
    }

    fn open(path: &Path, kind: Kind) -> io::Result<Box<dyn super::Journal>> {
        super::open(path, kind, ID, &KEY, rtdb_effects::system::effects())
    }

    #[test]
    fn each_site_kind_keeps_its_installation_domain() {
        for (kind, tag) in [(Kind::Family, 2u8), (Kind::Installation, 3), (Kind::Attachment, 4)] {
            let expected = Sha256::new().chain_update(b"rtdb/local/installation/v1")
                .chain_update([tag]).chain_update(ID).finalize();
            assert_eq!(installation(kind, ID).as_slice(), &expected[..16]);
        }
    }

    #[test]
    fn an_interrupted_creation_does_not_open_and_starts_again() {
        let site = |path: &Path, kind| site::create_registered(path, kind).unwrap();
        // What is on the disk after a crash at each step of a creation.
        let interruptions: [&dyn Fn(&Path, Kind); 4] = [
            &|path, _| fs::create_dir(path).unwrap(),
            &|path, kind| drop(site(path, kind)),
            &|path, kind| {
                drop(site(path, kind));
                fs::create_dir(path.join("log")).unwrap();
            },
            &|path, kind| {
                drop(site(path, kind));
                fs::create_dir(path.join("log")).unwrap();
                fs::write(path.join("images/birth.image"), b"interrupted").unwrap();
            },
        ];
        for kind in [Kind::Family, Kind::Installation, Kind::Attachment] {
            for (step, interrupt) in interruptions.iter().enumerate() {
                let parent = tempfile::tempdir().unwrap();
                let path = parent.path().join("journal");
                interrupt(&path, kind);
                assert!(!site::present(&path).unwrap(), "step {step}");
                assert_eq!(open(&path, kind).err().unwrap().kind(), io::ErrorKind::NotFound, "step {step}");

                let mut journal = create(&path, kind, b"birth").unwrap();
                assert!(site::present(&path).unwrap(), "step {step}");
                assert_eq!((journal.root(), journal.end()), ((0, b"birth".as_slice()), 0), "step {step}");
                journal.append(b"first").unwrap();
                drop(journal);
                assert_eq!(create(&path, kind, b"again").err().unwrap().kind(), io::ErrorKind::AlreadyExists);
                let reopened = open(&path, kind).unwrap();
                assert_eq!((reopened.root(), reopened.end()), ((0, b"birth".as_slice()), 1), "step {step}");
            }
        }
    }

    #[test]
    fn a_creation_removes_nothing_of_another_that_is_under_way() {
        for kind in [Kind::Family, Kind::Installation, Kind::Attachment] {
            let parent = tempfile::tempdir().unwrap();
            let path = parent.path().join("journal");
            let first = site::create_registered(&path, kind).unwrap();
            fs::write(path.join("images/survivor"), b"first").unwrap();
            assert_eq!(create(&path, kind, b"second").err().unwrap().kind(), io::ErrorKind::WouldBlock);
            assert_eq!(site::create(&path).err().unwrap().kind(), io::ErrorKind::ResourceBusy);
            assert_eq!(fs::read(path.join("images/survivor")).unwrap(), b"first");
            drop(first);
            assert_eq!(site::create(&path).err().unwrap().kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(create(&path, kind, b"second").unwrap().root(), (0, b"second".as_slice()));
        }
    }

    #[test]
    fn a_standalone_creation_cannot_be_taken_over_by_a_journal() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("db");
        let first = site::create(&path)?;
        fs::write(path.join("images/survivor"), b"first")?;
        let kinds = [Kind::Family, Kind::Installation, Kind::Attachment];
        for kind in kinds {
            assert_eq!(create(&path, kind, b"second").err().unwrap().kind(), io::ErrorKind::WouldBlock);
        }
        drop(first);
        for kind in kinds {
            assert_eq!(create(&path, kind, b"second").err().unwrap().kind(), io::ErrorKind::AlreadyExists);
        }
        assert_eq!(fs::read(path.join("images").join("survivor"))?, b"first");
        let restarted = site::create(&path)?;
        assert!(fs::read_dir(path.join("images"))?.next().is_none());
        drop(log::create(restarted, ID, &KEY, own_installation(&ID)?, rtdb_effects::system::effects(), Tip::birth(Version(0)), b"first")?);
        for kind in kinds {
            assert_eq!(open(&path, kind).err().unwrap().kind(), io::ErrorKind::InvalidData);
        }
        Ok(())
    }

    #[test]
    fn a_published_journal_cannot_restart_without_its_directory() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("journal");
        drop(create(&path, Kind::Attachment, b"birth")?);
        fs::remove_dir_all(path.join("log"))?;
        assert!(site::present(&path)?);
        assert_eq!(open(&path, Kind::Attachment).err().unwrap().kind(), io::ErrorKind::NotFound);
        assert_eq!(create(&path, Kind::Attachment, b"again").err().unwrap().kind(), io::ErrorKind::AlreadyExists);
        assert!(!path.join("log").try_exists()?);
        Ok(())
    }

    #[test]
    fn interrupted_and_published_journals_belong_to_one_kind() -> io::Result<()> {
        for (kind, other) in [
            (Kind::Attachment, Kind::Family),
            (Kind::Family, Kind::Installation),
            (Kind::Installation, Kind::Attachment),
        ] {
            let parent = tempfile::tempdir()?;
            let path = parent.path().join("journal");
            let site = site::create_registered(&path, kind)?;
            fs::write(path.join("images/survivor"), b"first")?;
            let previous = path.join("images/survivor");
            drop(site);
            assert_eq!(create(&path, other, b"foreign").err().unwrap().kind(), io::ErrorKind::AlreadyExists);
            assert_eq!(fs::read(&previous)?, b"first");
            drop(create(&path, kind, b"second")?);
            assert!(!previous.try_exists()?);
            assert_eq!(open(&path, other).err().unwrap().kind(), io::ErrorKind::InvalidData);
            assert_eq!(site::open(&path).err().unwrap().kind(), io::ErrorKind::InvalidData);
            assert_eq!(open(&path, kind)?.root(), (0, b"second".as_slice()));
        }
        Ok(())
    }

    #[test]
    fn a_rekeyed_journal_opens_under_the_new_key_alone() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("journal");
        let mut journal = create(&path, Kind::Attachment, b"birth")?;
        journal.append(b"first")?;
        let next = [3; 32];
        journal.rekey(next).map_err(io::Error::other)?;
        journal.append(b"second")?;
        drop(journal);
        assert!(open(&path, Kind::Attachment).is_err());
        let journal = super::open(&path, Kind::Attachment, ID, &next, rtdb_effects::system::effects())?;
        let mut held = Vec::new();
        journal.replay(&mut |_, bytes| { held.push(bytes.to_vec()); Ok(()) })?;
        assert_eq!((journal.root(), held), ((0, b"birth".as_slice()), vec![b"first".to_vec(), b"second".to_vec()]));
        Ok(())
    }

    #[test]
    fn a_journal_that_withholds_no_reading_goes_by_the_clock_of_its_host() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let journal = create(&parent.path().join("journal"), Kind::Attachment, b"birth")?;
        let now = journal.clock()?;
        assert_eq!(journal.withheld_clock()?, None);
        assert!(journal.confirm_clock(now)?);
        assert!(journal.confirm_clock(Timestamp(now.0 + 3_600_000_000))?);
        assert!(journal.clock()? >= now);
        Ok(())
    }

    fn replayed(journal: &dyn Journal) -> io::Result<Vec<(u64, Vec<u8>)>> {
        let mut told = Vec::new();
        journal.replay(&mut |at, bytes| { told.push((at, bytes.to_vec())); Ok(()) })?;
        Ok(told)
    }

    fn held(journal: &mut dyn Journal, position: Position, bytes: &[u8]) -> io::Result<Expectation> {
        let Held(expected) = journal.commit(Write { position, bytes }).map_err(io::Error::other)?;
        Ok(expected)
    }

    #[test]
    fn a_checkpoint_of_a_prefix_keeps_the_decisions_behind_it_and_their_receipts() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("journal");
        let mut journal = create(&path, Kind::Installation, b"birth")?;
        let one = held(journal.as_mut(), Position::Decision(1), b"one")?;
        let two = held(journal.as_mut(), Position::Decision(2), b"two")?;
        let root = held(journal.as_mut(), Position::Checkpoint(1), b"root")?;
        let three = held(journal.as_mut(), Position::Decision(3), b"three")?;
        let tail = [(2, b"two".to_vec()), (3, b"three".to_vec())];
        for _ in 0..2 {
            assert_eq!((journal.root(), journal.end()), ((1, b"root".as_slice()), 3));
            assert_eq!(replayed(journal.as_ref())?, tail);
            assert_eq!(journal.settle(one)?, Settlement::Retired);
            for expected in [two, root, three] { assert_eq!(journal.settle(expected)?, Settlement::Held(Held(expected))); }
            assert_eq!(held(journal.as_mut(), Position::Decision(2), b"two")?, two);
            for position in [
                Position::Decision(1), Position::Decision(2), Position::Decision(5), Position::Checkpoint(0), Position::Checkpoint(4),
            ] {
                assert!(matches!(journal.commit(Write { position, bytes: b"other" }), Err(CommitError::Refused(_))), "{position:?}");
            }
            for foreign in [Expectation { incarnation: [0; 16], ..three }, Expectation { installation: [0; 16], ..three }] {
                assert_eq!(journal.settle(foreign).unwrap_err().kind(), io::ErrorKind::InvalidInput);
            }
            drop(journal);
            journal = open(&path, Kind::Installation)?;
        }
        held(journal.as_mut(), Position::Checkpoint(3), b"last")?;
        assert_eq!((replayed(journal.as_ref())?, journal.settle(two)?), (Vec::new(), Settlement::Retired));
        Ok(())
    }

    #[test]
    fn the_last_position_can_be_retried_but_has_no_successor() {
        let last = u64::MAX;
        assert_eq!(journal_step::successor(last - 1), Some(last));
        assert_eq!(journal_step::successor(last), None);
        assert_eq!(journal_step::digest_slot(last - 1, last), Some(0));
        assert!(matches!(journal_step::append_action(last - 1, 1, last, Some(true)), Append::Retry));
        assert!(matches!(journal_step::append_action(last - 1, 1, 0, None), Append::Covered));
        assert!(matches!(journal_step::checkpoint_action(last - 1, last, last), Checkpoint::AtEnd));
    }

    #[test]
    fn a_decision_larger_than_an_append_is_one_decision() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let path = parent.path().join("journal");
        let mut journal = create(&path, Kind::Attachment, b"birth")?;
        let large = vec![7; 32 << 20];
        let first = held(journal.as_mut(), Position::Decision(1), &large)?;
        held(journal.as_mut(), Position::Decision(2), b"small")?;
        drop(journal);
        let journal = open(&path, Kind::Attachment)?;
        assert_eq!(journal.end(), 2);
        assert_eq!(journal.settle(first)?, Settlement::Held(Held(first)));
        assert!(replayed(journal.as_ref())? == [(1, large), (2, b"small".to_vec())]);
        Ok(())
    }

    #[test]
    fn an_answer_excludes_a_checkpoint_and_a_rekey_which_change_nothing() -> io::Result<()> {
        let parent = tempfile::tempdir()?;
        let mut journal = create(&parent.path().join("journal"), Kind::Attachment, b"birth")?;
        let answer = journal.answer_guard()?;
        let write = Write { position: Position::Checkpoint(0), bytes: b"root" };
        assert!(matches!(journal.commit(write), Err(CommitError::Refused(error)) if error.kind() == io::ErrorKind::ResourceBusy));
        assert!(matches!(journal.rekey([3; 32]), Err(RekeyError::Refused(error)) if error.kind() == io::ErrorKind::ResourceBusy));
        assert_eq!(journal.root(), (0, b"birth".as_slice()));
        drop(answer);
        journal.commit(write).map_err(io::Error::other)?;
        journal.rekey([3; 32]).map_err(io::Error::other)?;
        assert_eq!(journal.root(), (0, b"root".as_slice()));
        Ok(())
    }

    #[test]
    fn a_family_is_taken_over_and_the_other_kinds_are_not() -> io::Result<()> {
        for kind in [Kind::Family, Kind::Installation, Kind::Attachment] {
            let parent = tempfile::tempdir()?;
            let path = parent.path().join("journal");
            let mut first = create(&path, kind, b"birth")?;
            held(first.as_mut(), Position::Decision(1), b"one")?;
            if !matches!(kind, Kind::Family) {
                assert_eq!(open(&path, kind).err().unwrap().kind(), io::ErrorKind::WouldBlock);
                continue;
            }
            let mut second = open(&path, kind)?;
            assert!(first.answer_guard().is_err());
            for position in [Position::Decision(2), Position::Checkpoint(1)] {
                assert!(matches!(first.commit(Write { position, bytes: b"stale" }), Err(CommitError::Refused(_))));
            }
            held(second.as_mut(), Position::Decision(2), b"two")?;
            assert_eq!(replayed(second.as_ref())?, [(1, b"one".to_vec()), (2, b"two".to_vec())]);
        }
        Ok(())
    }

    #[cfg(feature = "sim")]
    #[test]
    fn a_lost_write_settles_as_the_reopened_journal_shows_it() -> io::Result<()> {
        use std::sync::Arc;

        use crate::{DiskFaults, FaultDisk, Simulation};

        for seed in 0..4 {
            for position in [Position::Decision(2), Position::Checkpoint(1)] {
                let disk = Arc::new(FaultDisk::new(seed, DiskFaults::NONE));
                let simulation = Simulation::over(disk.clone());
                let mut journal = BoundJournal::create(Kind::Installation, ID, &KEY, rtdb_effects::system::effects(), b"birth", || {
                    simulation.create_registered(Kind::Installation)
                })?;
                let first = held(journal.as_mut(), Position::Decision(1), b"first")?;
                disk.set_faults(DiskFaults { power_loss: 1_000, torn_by_crash: 500, reordered_by_crash: 500, ..DiskFaults::NONE });
                let failure = journal.commit(Write { position, bytes: b"lost" }).unwrap_err();
                assert!(matches!(journal.commit(Write { position, bytes: b"later" }), Err(CommitError::Refused(_))));
                drop(journal);
                disk.crash();
                disk.set_faults(DiskFaults::NONE);

                let journal = BoundJournal::open(
                    Kind::Installation, ID, &KEY, rtdb_effects::system::effects(), simulation.open_registered(Kind::Installation)?,
                )?;
                let shown = match position {
                    Position::Decision(_) => journal.end() == 2,
                    Position::Checkpoint(_) => journal.root() == (1, b"lost".as_slice()),
                };
                match failure {
                    CommitError::Unknown(expected, _) => {
                        let settled = journal.settle(expected)?;
                        assert_eq!(settled == Settlement::Held(Held(expected)), shown, "seed {seed} {position:?}");
                    }
                    CommitError::Refused(_) => assert!(!shown, "seed {seed} {position:?}"),
                }
                let covered = matches!(position, Position::Checkpoint(_)) && shown;
                let expected = if covered { Settlement::Retired } else { Settlement::Held(Held(first)) };
                assert_eq!(journal.settle(first)?, expected, "seed {seed} {position:?}");
            }
        }
        Ok(())
    }
}
