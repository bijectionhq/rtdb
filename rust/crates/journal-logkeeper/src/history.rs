//! Signed history over the writer-driven journal.
//!
//! These are thin wrappers over Logkeeper's pure `journal-history` crate, so
//! RTDB crates never name keepers, ensembles, keys or signatures. A stream's
//! committed prefix is a certified head that a majority of its own ensemble at
//! that position signed, and verification walks from the journal's genesis
//! trust anchor. [`JournalTrustAnchor`] is the one RTDB type that holds a trust
//! root. Every `verify` takes it, so a proof is never checked against a value
//! it carries (S1).

use std::{
    fs::File,
    io::{self, Write},
    path::{Path, PathBuf},
};

use bytes::Bytes;
use journal_contract::{Epoch, Genesis, JournalError, Lsn, Page, Result, StreamId};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use journal_history::{self as history, Anchor, Archive, Cut, History as _, Inclusion, Leaf};
use uuid::Uuid;

use crate::StreamJournal;

mod suffix;
pub use suffix::{HistoryFrontier, HistorySuffix, HistorySuffixVerifier};

/// A timed original's evidence: the receiver's cutoff and certificate, and the
/// staging keepers' signed durability bound.
pub use journal_history::{KeeperRef, Timing};
pub use signed_logkeeper::stream::clock::{ClockBound, QuorumClock};

/// The exact sealed record and receiver cutoff a timed append proves.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TimedOriginal {
    pub stream: StreamId,
    pub epoch: Epoch,
    pub at: Lsn,
    pub payload_sha256: [u8; 32],
    pub exclusive_cutoff_micros: i64,
    pub receiver_certificate_sha256: [u8; 32],
}

impl From<TimedOriginal> for signed_logkeeper::stream::timed::TimedOriginal {
    fn from(original: TimedOriginal) -> Self {
        Self {
            stream: original.stream,
            epoch: original.epoch,
            at: original.at,
            payload_sha256: original.payload_sha256,
            exclusive_cutoff_micros: original.exclusive_cutoff_micros,
            receiver_certificate_sha256: original.receiver_certificate_sha256,
        }
    }
}

/// Where a journal is and who it trusts: the RTDB journal binding file.
#[derive(Clone, Debug)]
pub struct JournalBinding {
    /// The keepers' `logkeeper+tls://` URL.
    pub url: String,
    pub anchor: JournalTrustAnchor,
    /// The deployment's root stream.
    pub root: StreamId,
    /// The root stream's genesis, recorded before the stream is created.
    pub root_genesis: Genesis,
    /// A lower bound on the stream quota of every keeper that may serve this journal.
    pub stream_quota_bytes: Option<std::num::NonZeroU64>,
    /// The client credentials: `certificate.pem`, `private-key.pem` and `ca.pem`.
    pub tls_dir: PathBuf,
}

/// A proof that did not verify against the trust anchor it was checked with.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InvalidProof;

impl std::fmt::Display for InvalidProof {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("invalid signed history proof")
    }
}

impl std::error::Error for InvalidProof {}

/// A journal's stable identity, fixed by its anchor.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct JournalId(pub Uuid);

impl From<history::JournalId> for JournalId {
    fn from(journal: history::JournalId) -> Self {
        Self(Uuid::from_u128(journal.0))
    }
}

/// The root of trust of one journal's history: its genesis ensemble. It is
/// configured, never carried by a proof, and opaque, because Logkeeper
/// verifies every proof through it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JournalTrustAnchor(pub(crate) Anchor);

impl JournalTrustAnchor {
    /// Reads an anchor file.
    pub fn read(path: &Path) -> io::Result<Self> {
        Self::read_from(&mut File::open(path)?)
    }

    /// Reads the same anchor representation from an in-memory binding.
    pub fn read_from(input: &mut impl io::Read) -> io::Result<Self> {
        Anchor::read(input).map(Self)
    }

    /// Writes the anchor file `read` reads.
    pub fn write_to(&self, out: &mut impl Write) -> io::Result<()> {
        self.0.write_to(out)
    }

    pub fn journal(&self) -> JournalId {
        self.0.journal().into()
    }

    /// The genesis anchors share no journal, keeper identity or key.
    pub fn independent_of(&self, other: &Self) -> bool {
        self.0.independent_of(&other.0)
    }
}

/// A committed prefix of one stream: a signed head, the authority chain that
/// makes it valid, and the root of the prefix.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AuthenticatedCut(pub(crate) Cut);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VerifiedClosure {
    pub floor: Lsn,
    pub destination: Option<[u8; 32]>,
}

impl AuthenticatedCut {
    pub fn verify(&self, anchor: &JournalTrustAnchor) -> std::result::Result<(), InvalidProof> {
        self.0.verify(&anchor.0).map_err(|_| InvalidProof)
    }

    /// The latest certified writer epoch carried by the cut's authority chain.
    pub fn verified_epoch(&self, anchor: &JournalTrustAnchor) -> std::result::Result<Epoch, InvalidProof> {
        self.0.verified(&anchor.0).map(|chain| chain.checkpoint().epoch).map_err(|_| InvalidProof)
    }

    pub fn verified_grant_history(&self, anchor: &JournalTrustAnchor) -> std::result::Result<GrantHistory, InvalidProof> {
        let chain = self.0.verified(&anchor.0).map_err(|_| InvalidProof)?;
        let head = self.0.head.statement.head().ok_or(InvalidProof)?;
        let tip = chain.checkpoint();
        if tip.index != head.link { return Err(InvalidProof); }
        Ok(GrantHistory { chain, grant: tip.grant })
    }

    pub fn verified_closed_floor(&self, anchor: &JournalTrustAnchor) -> std::result::Result<Option<Lsn>, InvalidProof> {
        Ok(self.verified_closure(anchor)?.map(|closure| closure.floor))
    }

    pub fn verified_closure(&self, anchor: &JournalTrustAnchor) -> std::result::Result<Option<VerifiedClosure>, InvalidProof> {
        let terminal = self.0.verified(&anchor.0).map_err(|_| InvalidProof)?.checkpoint();
        Ok(terminal.closed_floor.filter(|_| terminal.at == self.end())
            .map(|floor| VerifiedClosure { floor, destination: terminal.close_destination }))
    }

    pub fn journal(&self) -> JournalId {
        self.0.journal().into()
    }

    pub fn stream(&self) -> StreamId {
        self.0.stream()
    }

    pub fn end(&self) -> Lsn {
        self.0.end()
    }

    pub fn root(&self) -> [u8; 32] {
        self.0.root()
    }

    /// Both cuts state the same prefix of the same stream. Their heads and
    /// authority chains may differ.
    pub fn same_prefix(&self, other: &Self) -> bool {
        self.0.same_prefix(&other.0)
    }
}

pub struct GrantHistory {
    chain: journal_history::Chain,
    grant: Option<journal_history::WriterGrant>,
}

impl GrantHistory {
    pub fn before(&self, at: Lsn) -> Option<journal_history::WriterGrant> { self.chain.grant_before(at) }
    pub fn tip(&self) -> Option<journal_history::WriterGrant> { self.grant }
    pub fn is_closed(&self) -> bool { self.chain.checkpoint().closed_floor.is_some() }
}

/// A leaf opened by a verified inclusion proof.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VerifiedLeaf {
    pub stream: StreamId,
    pub at: Lsn,
    pub writer_epoch: Epoch,
    pub payload_sha256: [u8; 32],
    pub timing: Option<Timing>,
}

impl From<&Leaf> for VerifiedLeaf {
    fn from(leaf: &Leaf) -> Self {
        Self {
            stream: leaf.stream,
            at: leaf.at,
            writer_epoch: leaf.writer_epoch,
            payload_sha256: leaf.payload_sha256,
            timing: leaf.timing,
        }
    }
}

/// The proof that one record is in a cut.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryInclusion(pub(crate) Inclusion);

impl HistoryInclusion {
    pub fn verify(
        &self,
        anchor: &JournalTrustAnchor,
    ) -> std::result::Result<VerifiedLeaf, InvalidProof> {
        self.0
            .verify(&anchor.0)
            .map(VerifiedLeaf::from)
            .map_err(|_| InvalidProof)
    }

    /// The cut this proof opens. Trust it only after `verify`.
    pub fn cut(&self) -> AuthenticatedCut {
        AuthenticatedCut(self.0.cut().clone())
    }

    /// The proof as bytes for evidence files. Read it back with `from_bytes`,
    /// then `verify` it: decoding checks the framing only.
    pub fn to_bytes(&self) -> Vec<u8> {
        let (leaf, cut) = (self.0.leaf.bytes(), self.0.cut.bytes());
        let mut out = Vec::with_capacity(12 + leaf.len() + cut.len() + 32 * self.0.path.len());
        out.extend_from_slice(&(leaf.len() as u32).to_be_bytes());
        out.extend_from_slice(&leaf);
        out.extend_from_slice(&(self.0.path.len() as u32).to_be_bytes());
        self.0.path.iter().for_each(|digest| out.extend_from_slice(digest));
        out.extend_from_slice(&(cut.len() as u32).to_be_bytes());
        out.extend_from_slice(&cut);
        out
    }

    pub fn from_bytes(mut bytes: &[u8]) -> io::Result<Self> {
        let invalid = || io::Error::new(io::ErrorKind::InvalidData, "malformed history inclusion");
        fn take<'a>(bytes: &mut &'a [u8], len: usize) -> Option<&'a [u8]> {
            let (head, tail) = bytes.split_at_checked(len)?;
            *bytes = tail;
            Some(head)
        }
        let number = |bytes: &mut &[u8]| -> Option<usize> {
            Some(u32::from_be_bytes(take(bytes, 4)?.try_into().ok()?) as usize)
        };
        let leaf_len = number(&mut bytes).ok_or_else(invalid)?;
        let leaf = Leaf::decode(take(&mut bytes, leaf_len).ok_or_else(invalid)?).map_err(|_| invalid())?;
        let path_len = number(&mut bytes).ok_or_else(invalid)?;
        let path = (0..path_len)
            .map(|_| take(&mut bytes, 32).map(|digest| <[u8; 32]>::try_from(digest).expect("32 bytes")))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(invalid)?;
        let cut_len = number(&mut bytes).ok_or_else(invalid)?;
        let cut = Cut::decode(take(&mut bytes, cut_len).ok_or_else(invalid)?).map_err(|_| invalid())?;
        if !bytes.is_empty() {
            return Err(invalid());
        }
        Ok(Self(Inclusion { leaf, path, cut }))
    }
}

/// Lowercase hexadecimal of `to_bytes`, for JSON evidence.
impl Serialize for HistoryInclusion {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let text: String = self.to_bytes().iter().map(|byte| format!("{byte:02x}")).collect();
        serializer.serialize_str(&text)
    }
}

impl<'de> Deserialize<'de> for HistoryInclusion {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        if text.len() % 2 != 0 || !text.is_ascii() {
            return Err(de::Error::custom("a history inclusion is lowercase hexadecimal"));
        }
        let bytes = (0..text.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&text[at..at + 2], 16))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(de::Error::custom)?;
        Self::from_bytes(&bytes).map_err(de::Error::custom)
    }
}

/// Every leaf through a cut: enough to prove any record offline, after the
/// records are trimmed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HistoryArchive(pub(crate) Archive);

impl HistoryArchive {
    pub fn read_from(bytes: &mut &[u8]) -> io::Result<Self> {
        Archive::read_from(bytes).map(Self)
    }

    pub fn write_to(&self, out: &mut impl Write) -> io::Result<()> {
        self.0.write_to(out)
    }

    pub fn verify(&self, anchor: &JournalTrustAnchor) -> std::result::Result<(), InvalidProof> {
        self.0.verify(&anchor.0).map_err(|_| InvalidProof)
    }

    pub fn cut(&self) -> AuthenticatedCut {
        AuthenticatedCut(self.0.cut().clone())
    }

    pub fn end(&self) -> Lsn {
        self.0.cut().end()
    }

    /// Returns the Merkle root of a prefix of an already verified archive.
    pub fn prefix_root(&self, through: Lsn) -> std::result::Result<[u8; 32], InvalidProof> {
        self.0.tree.root_at(through.0).map_err(|_| InvalidProof)
    }

    /// The archives must be verified before comparison.
    /// Merkle roots bind every field of the leaves, including timing.
    pub fn agrees_with(&self, other: &Self) -> std::result::Result<bool, InvalidProof> {
        let (earlier, later) = if self.end() <= other.end() { (self, other) } else { (other, self) };
        let cut = earlier.0.cut();
        let later_cut = later.0.cut();
        if cut.journal() != later_cut.journal() || cut.stream() != later_cut.stream() {
            return Ok(false);
        }
        let root = later.0.tree.root_at(cut.end().0).map_err(|_| InvalidProof)?;
        Ok(cut.root() == root)
    }

    /// The leaf at `at`, read from the archive's own tree. It is the signed
    /// leaf only once `verify` succeeded, which checks the root over every
    /// leaf. It costs no proof walk, so a caller comparing a whole range reads
    /// each leaf here.
    pub fn leaf(&self, at: Lsn) -> std::result::Result<VerifiedLeaf, InvalidProof> {
        match self.0.tree.leaf(at) {
            Ok(Some(leaf)) => Ok(VerifiedLeaf::from(&leaf)),
            _ => Err(InvalidProof),
        }
    }

    pub fn inclusion(&self, at: Lsn) -> std::result::Result<HistoryInclusion, InvalidProof> {
        self.0
            .inclusion(at)
            .map(HistoryInclusion)
            .map_err(|_| InvalidProof)
    }
}

/// A keeper holding a stream, with the certified head it stored. It needs no
/// quorum to serve it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Survivor(history::Survivor);

impl Survivor {
    pub fn keeper(&self) -> KeeperRef {
        self.0.keeper()
    }

    pub fn cut(&self) -> AuthenticatedCut {
        AuthenticatedCut(self.0.cut().clone())
    }

    pub fn end(&self) -> Lsn {
        self.0.cut().end()
    }
}

impl StreamJournal {
    /// Local record budget. Stream readiness is checked against its current certified roster.
    pub fn maximum_timed_original_bytes(&self) -> Option<usize> {
        self.writer.maximum_timed_original_bytes()
    }

    /// Checks the installed staging members of this application stream.
    pub async fn timed_original_capacity(&self, stream: StreamId) -> Result<Option<usize>> {
        self.writer.timed_original_capacity(stream).await
    }

    /// Signed bounds on true time from at least a majority of the stream's
    /// governing ensemble, all answering one fresh challenge.
    pub async fn sample_clock(&self, stream: StreamId) -> Result<QuorumClock> {
        self.writer.sample_clock(stream).await
    }

    /// Close record admission permanently and return the authenticated final prefix.
    pub async fn close(&self, stream: StreamId) -> Result<AuthenticatedCut> {
        let head = self.writer.close(stream).await?;
        self.closed_cut(stream, head).await.map(|(cut, _)| cut)
    }

    /// Reconcile the writer epoch and close only at the selected head and retained floor.
    pub async fn close_at(&self, stream: StreamId, head: Lsn, floor: Lsn) -> Result<AuthenticatedCut> {
        let closed = self.writer.close_at(stream, head, floor).await?;
        let (cut, closure) = self.closed_cut(stream, closed).await?;
        if cut.end() != head || closure.floor != floor { return Err(JournalError::Corrupted); }
        Ok(cut)
    }

    pub async fn close_for(&self, stream: StreamId, at: Option<(Lsn, Lsn)>, destination: [u8; 32]) -> Result<AuthenticatedCut> {
        let closed = self.writer.close_for(stream, at, destination).await?;
        let (cut, closure) = self.closed_cut(stream, closed).await?;
        if closure.destination != Some(destination) || at.is_some_and(|at| at != (cut.end(), closure.floor)) {
            return Err(JournalError::Corrupted);
        }
        Ok(cut)
    }

    async fn closed_cut(&self, stream: StreamId, head: Lsn) -> Result<(AuthenticatedCut, VerifiedClosure)> {
        let cut = self.cut(stream, head).await?;
        if let Some(closure) = cut.verified_closure(&self.anchor).map_err(|_| JournalError::Corrupted)? {
            return Ok((cut, closure));
        }
        let (authority, _) = self.writer.verified_authority(stream).await?;
        let AuthenticatedCut(cut) = cut;
        if authority.links.len() < cut.authority.links.len() { return Err(JournalError::Unavailable); }
        let terminal = AuthenticatedCut(Cut { authority, ..cut });
        let closure = terminal.verified_closure(&self.anchor).map_err(|_| JournalError::Corrupted)?
            .ok_or(JournalError::Unavailable)?;
        Ok((terminal, closure))
    }

    /// A verified cut of `stream` at exactly `size`, once some certified head
    /// covers it.
    pub async fn cut(&self, stream: StreamId, size: Lsn) -> Result<AuthenticatedCut> {
        self.writer.cut(stream, size).await
            .map(AuthenticatedCut)
    }

    /// A verified proof of the record at `at` under the cut at `size`.
    pub async fn inclusion(
        &self,
        stream: StreamId,
        at: Lsn,
        size: Lsn,
    ) -> Result<HistoryInclusion> {
        self.writer
            .inclusion(stream, at, size)
            .await
            .map(HistoryInclusion)
    }

    /// A verified archive of every leaf of `stream` through `size`.
    pub async fn archive(&self, stream: StreamId, size: Lsn) -> Result<HistoryArchive> {
        self.writer.archive(stream, size).await
            .map(HistoryArchive)
    }

    /// The three voters in the stream's verified authority chain.
    pub async fn verified_ensemble(&self, stream: StreamId) -> Result<[KeeperRef; 3]> {
        let (_, keepers) = self.writer.verified_authority(stream).await?;
        Ok(keepers.map(KeeperRef::new))
    }

    /// The latest certified seal, including seals at which nobody appended a record.
    pub async fn verified_writer_epoch(&self, stream: StreamId) -> Result<Epoch> {
        let (authority, _) = self.writer.verified_authority(stream).await?;
        let chain = authority.verify(&self.anchor().0, stream).map_err(|_| journal_contract::JournalError::Unavailable)?;
        Ok(chain.checkpoint().epoch)
    }

    /// Every keeper holding `stream` with a stored certified head that
    /// verifies, highest cut first. It needs no quorum.
    pub async fn survivors(&self, stream: StreamId) -> Result<Vec<Survivor>> {
        Ok(self
            .writer
            .survivors(stream)
            .await?
            .into_iter()
            .map(Survivor)
            .collect())
    }

    /// Records from one survivor, never past its certified cut.
    pub async fn salvage_read(
        &self,
        survivor: &Survivor,
        from: Lsn,
        max: usize,
    ) -> Result<Page> {
        self.writer.salvage_read(&survivor.0, from, max).await
    }

    /// Every leaf through one survivor's certified cut, verifiable offline.
    pub async fn salvage_archive(
        &self,
        survivor: &Survivor,
    ) -> Result<HistoryArchive> {
        self.writer
            .salvage_archive(&survivor.0)
            .await
            .map(HistoryArchive)
    }

    /// Appends the timed original `original` under the caller's sealed epoch
    /// and returns its proof: an inclusion whose leaf carries the timing. A
    /// timed original is its own journal entry and is never batched. A retry
    /// of one that committed returns its inclusion.
    pub async fn append_timed_original(
        &self,
        original: TimedOriginal,
        payload: Bytes,
    ) -> Result<HistoryInclusion> {
        self.writer
            .append_timed_original(original.into(), payload)
            .await
            .map(HistoryInclusion)
    }

    /// The inclusion of a committed timed original. Any reader can prove it,
    /// after the writer has been replaced too.
    pub async fn prove_timed_original(&self, original: TimedOriginal) -> Result<HistoryInclusion> {
        self.writer
            .prove_timed_original(original.into())
            .await
            .map(HistoryInclusion)
    }
}
