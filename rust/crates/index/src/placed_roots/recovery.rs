//! Open a placed root over a verified chain of fenced segments.

use logkeeper_contract::{
    Checkpoint, CheckpointEvidence, Head, HeadVersion, IdentityVerifier, Predecessor, Refusal, SegmentRef,
    Versioned, Writer, root_digest,
};
use rtdb_log::{DatabaseLog, log_anomaly, write_anomaly};
use rtdb_storage::ObjectStore;
use rtdb_types::{Anomaly, Result};

use super::ColdImage;

/// A `Hot` head this node's CAS installed, with the capability to write its segment that the seal returned: the one
/// writer that appends to it.
pub struct Won {
    pub log: DatabaseLog,
    pub writer: Box<dyn Writer>,
    /// The head's version after the CAS, which the writer's next seal expects.
    pub version: HeadVersion,
    /// The root the writer opens from: on a wake, the `Cold` head the CAS replaced; on a failover or a move, what
    /// [`Won::failover`] finds.
    pub root: ColdImage,
    /// The fenced segments that hold the records between `root` and the writer's segment, oldest first: empty on a wake.
    pub tail: Vec<SegmentRef>,
}

impl Won {
    /// The segment this writer alone appends to.
    pub fn segment(&self) -> &SegmentRef { self.writer.segment() }

    /// The `Won` of a failover, a move or a reseal onto new members, where the CAS that returned `won` and `writer`
    /// replaced a `Hot` head: walks the genesis predecessors from the genesis `won` carries down to the newest root
    /// object, and takes every fenced segment above that root as the tail. Each step checks the recorded end against the
    /// fence certificate the predecessor's members signed, and refuses `rtdb/predecessor-unsigned` otherwise.
    /// A walk that reaches the genesis of a woken root opens from that root's object. Refuses `rtdb/root-missing` when
    /// no root object covers the walk, and `rtdb/root-mismatch` when the object at the woken root's position is not
    /// the root its genesis names by digest. Refuses `rtdb/no-writer` unless `writer` writes the segment `won` names.
    pub async fn failover(log: DatabaseLog, writer: Box<dyn Writer>, store: &dyn ObjectStore, won: Versioned<Head>) -> Result<Self> {
        let Some(current) = won.value.segment() else { return Err(rtdb_log::no_writer()) };
        if current.id != writer.segment().id {
            return Err(rtdb_log::no_writer());
        }
        let (root, tail) = walk(&log, store, &current).await?;
        Ok(Self { log, writer, version: won.version, root, tail })
    }
}

/// The root a writer of `current` opens from and the fenced segments above it, oldest first ([`Won::failover`]).
pub async fn walk(log: &DatabaseLog, store: &dyn ObjectStore, current: &SegmentRef) -> Result<(ColdImage, Vec<SegmentRef>)> {
    let reads = log.reads.as_ref();
    let verifier = log.verifier.as_ref();
    let newest = super::newest_object(store, log.database()).await?;
    let mut tail = Vec::new();
    let mut segment = current.clone();
    let root = loop {
        let covering = newest.as_ref().filter(|image| image.through >= segment.genesis.predecessor_end());
        match (&segment.genesis.predecessor, covering) {
            (predecessor, Some(image)) => {
                if names(predecessor, image).is_some_and(|named| !named) {
                    return Err(Anomaly::fault("rtdb/root-mismatch", "The root object is not the root the genesis continues"));
                }
                // The segments below the one this walk stops at are covered by the root but still in the head
                // chain. Each an earlier writer has not dropped (its K_S live, so its genesis and records still read)
                // joins the tail, so this writer's drop sweep deletes its K_S under the next covering checkpoint.
                let mut above = segment.clone();
                while let Predecessor::Segment { .. } = &above.genesis.predecessor
                    && let Ok(Some(older)) = reads.predecessor(&above).await
                    && continues(&older, &above.genesis.predecessor, verifier)
                    && !matches!(reads.read(&older, older.genesis.base, 1).await, Err(Refusal::Punctured))
                {
                    tail.push(older.clone());
                    above = older;
                }
                break image.clone();
            }
            (Predecessor::Segment { .. }, None) => {
                let older = reads.predecessor(&segment).await.map_err(log_anomaly)?
                    .ok_or_else(|| Anomaly::fault("rtdb/genesis-missing", "A segment's predecessor has no genesis"))?;
                if !continues(&older, &segment.genesis.predecessor, verifier) {
                    return Err(Anomaly::fault("rtdb/predecessor-unsigned",
                        "A segment's recorded predecessor end is not what that predecessor's members fenced"));
                }
                tail.push(older.clone());
                segment = older;
            }
            // A database's birth root carries its window, so only its root object, written before its first append,
            // can stand for it.
            (Predecessor::Root { .. } | Predecessor::Checkpoint(_) | Predecessor::Empty, None) => {
                return Err(Anomaly::fault("rtdb/root-missing", "The root a genesis continues has no root object"));
            }
        }
    };
    tail.reverse();
    Ok((root, tail))
}

/// A writer withdrawn from its database, with the capability to write its segment: what
/// its self-seal consumes.
pub struct Withdrawn {
    pub log: DatabaseLog,
    pub writer: Box<dyn Writer>,
}

/// A self-seal that did not install a segment. `withdrawn` is the capability back when Logkeeper refused before it sent
/// any fence, so the old segment is still writable; `None` once it may have been fenced.
pub struct ResealRefused {
    pub anomaly: Anomaly,
    pub withdrawn: Option<Withdrawn>,
}

impl From<Anomaly> for ResealRefused {
    fn from(anomaly: Anomaly) -> Self { Self { anomaly, withdrawn: None } }
}

impl Withdrawn {
    /// The writer's self-seal (SPEC r4 Q1(a)): seals its segment onto fresh members and a fresh key through the
    /// capability, handing over `checkpoint`, the newest one a root object carries in that segment, and returns the
    /// `Won` a fresh database opens with.
    pub async fn reseal(self, store: &dyn ObjectStore) -> std::result::Result<Won, ResealRefused> {
        let checkpoint = match super::newest_checkpoint_in(store, self.log.database(), self.writer.segment().id).await {
            Ok(checkpoint) => checkpoint,
            Err(anomaly) => return Err(ResealRefused { anomaly, withdrawn: Some(self) }),
        };
        let Withdrawn { log, writer } = self;
        let writer = match writer.reseal(checkpoint).await {
            Ok(writer) => writer,
            Err(failed) => {
                let withdrawn = failed.writer.map(|writer| Withdrawn { log: log.clone(), writer });
                return Err(ResealRefused { anomaly: write_anomaly(failed.error), withdrawn });
            }
        };
        let won = log.head().await.map_err(log_anomaly)?;
        Ok(Won::failover(log, writer, store, won).await?)
    }
}

/// The segment a park sealed Cold that its parker did not drop, as a crash between the seal and the drop leaves it, or a
/// suspended park whose tail reading was not recorded: the park's checkpoint names it, and no head does. A woken writer
/// takes it into its tail, and a cold restore drops it before re-rooting. `None` once it is dropped, or for a checkpoint
/// of another database's log, such as a fork parent's.
pub async fn parked_undropped(log: &DatabaseLog, checkpoint: &Checkpoint) -> Result<Option<SegmentRef>> {
    let (CheckpointEvidence::Sealed { genesis, .. } | CheckpointEvidence::Committed { genesis, .. }) = &checkpoint.evidence;
    if genesis.db != log.db {
        return Ok(None);
    }
    let segment = match log.reads.genesis(genesis.id(), &genesis.members).await {
        Ok(segment) => segment,
        Err(Refusal::NotFound) => return Ok(None),
        Err(error) => return Err(log_anomaly(error)),
    };
    Ok(match log.reads.read(&segment, segment.genesis.base, 1).await {
        Err(Refusal::Punctured) => None,
        _ => Some(segment),
    })
}

/// Whether the root `predecessor` wakes from is `image`: `None` when it names no root at `image`'s position.
fn names(predecessor: &Predecessor, image: &ColdImage) -> Option<bool> {
    match predecessor {
        Predecessor::Root { digest, through, .. } if *through == image.through => Some(root_digest(&image.root) == *digest),
        Predecessor::Checkpoint(checkpoint) if checkpoint.through == image.through => Some(checkpoint.names(&image.root)),
        _ => None,
    }
}

/// Whether `predecessor`, a genesis's record of the segment it continues, is `older` as its members fenced it: the
/// same segment, base and members, and an end and chain the fence certificate's replies recover.
fn continues(older: &SegmentRef, predecessor: &Predecessor, verifier: &dyn IdentityVerifier) -> bool {
    let Predecessor::Segment { id, base, end, members, chain, fence, .. } = predecessor else { return false };
    older.id == *id && older.genesis.base == *base && older.genesis.members == *members
        && fence.check_for(older.id, older.genesis.predecessor_end(), &older.genesis.members, verifier).is_ok_and(|(recovered, at, _)| recovered == *end && at == *chain)
}

