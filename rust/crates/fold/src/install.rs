use rtdb_types::{TableRef, kernel::{Entry, Incarnation}};

use crate::{
    admission_bounds::{SuffixVerdict, published_in_evidence, fold_matches, suffix_verdict},
    codec::{Codec, Decoded, supported_codec},
    cursor::{ChainEntry, Cursor, Decision},
    digest::Digest,
    history::{Delivery, Folded, Machine, StepError, step},
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Capture(ImageAnchor);

impl Capture {
    pub fn anchor(&self) -> &ImageAnchor {
        &self.0
    }

    pub fn into_anchor(self) -> ImageAnchor {
        self.0
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageAnchor {
    pub incarnation: Incarnation,
    pub through: u64,
    pub chain: Digest,
    pub replay_from: Option<u64>,
    pub window: Vec<ChainEntry>,
}

pub fn capture(cursor: &Cursor) -> Capture {
    Capture(ImageAnchor {
        incarnation: cursor.incarnation(),
        through: cursor.cut(),
        chain: cursor.chain(),
        replay_from: cursor.replay_from(),
        window: cursor.chain_window().collect(),
    })
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Refusal {
    Unverified,
    Unpublished,
    IncarnationMismatch,
    RootMismatch,
    CodecUnsupported,
    HeaderMismatch,
    FoldMismatch,
    Regressed,
    Trimmed,
    InexactSuffix,
    InvalidWindow,
    ReusedIncarnation,
    InvalidLineage,
    /// The image's catalog has rows of `table` neither flushed nor below `through`, so replay from
    /// `through + 1` would miss them.
    ImageIncomplete { table: TableRef },
}

/// One table's flush marks as the image's catalog records them.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ImageTable {
    pub table: TableRef,
    pub last_write: u64,
    pub flushed: u64,
}

/// `image_complete`: every table's last write is flushed, and no flush runs past the published cut.
pub fn image_complete(through: u64, tables: &[ImageTable]) -> Result<(), Refusal> {
    match tables.iter().find(|t| !(t.last_write <= t.flushed && t.flushed <= through)) {
        Some(t) => Err(Refusal::ImageIncomplete { table: t.table.clone() }),
        None => Ok(()),
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EvidenceKind {
    Restart,
    Survivor,
    Archive,
    Fork,
    Lossless,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Evidence {
    pub kind: EvidenceKind,
    pub incarnation: Incarnation,
    pub floor: u64,
    pub head: u64,
}

pub struct CandidateSummary<'a> {
    pub evidence: Option<Evidence>,
    pub publish_at: u64,
    pub root_published: &'a ImageHeader,
    pub decoded: &'a ImageHeader,
    pub current_codec: u64,
    pub target: u64,
    pub suffix: Option<(u64, u64)>,
    pub tables: &'a [ImageTable],
}

pub struct ImageHeader {
    pub incarnation: Incarnation,
    pub through: u64,
    pub chain: Digest,
    pub root: Digest,
    pub codec: u64,
    pub fold: Digest,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CutPlan {
    evidence: Evidence,
    through: u64,
    target: u64,
}

impl CutPlan {
    pub fn through(&self) -> u64 {
        self.through
    }

    pub fn target(&self) -> u64 {
        self.target
    }

    pub fn evidence(&self) -> Evidence {
        self.evidence
    }
}

pub fn admit(summary: &CandidateSummary<'_>) -> Result<CutPlan, Refusal> {
    let evidence = summary.evidence.ok_or(Refusal::Unverified)?;
    let root_published = summary.root_published;
    let decoded = summary.decoded;
    if !published_in_evidence(
        evidence.floor,
        evidence.head,
        summary.publish_at,
        root_published.through,
    ) {
        return Err(Refusal::Unpublished);
    }
    if evidence.incarnation != root_published.incarnation || root_published.incarnation != decoded.incarnation
    {
        return Err(Refusal::IncarnationMismatch);
    }
    if root_published.root != decoded.root {
        return Err(Refusal::RootMismatch);
    }
    if !supported_codec(summary.current_codec, root_published.codec) {
        return Err(Refusal::CodecUnsupported);
    }
    if root_published.through != decoded.through
        || root_published.chain != decoded.chain
        || root_published.codec != decoded.codec
    {
        return Err(Refusal::HeaderMismatch);
    }
    if !fold_matches(&root_published.fold, &decoded.fold) {
        return Err(Refusal::FoldMismatch);
    }
    image_complete(root_published.through, summary.tables)?;
    let target = summary.target;
    if target < root_published.through || target > evidence.head {
        return Err(Refusal::Regressed);
    }

    match suffix_verdict(root_published.through, target, evidence.floor, summary.suffix) {
        SuffixVerdict::Exact => {}
        SuffixVerdict::Trimmed => return Err(Refusal::Trimmed),
        SuffixVerdict::Inexact => return Err(Refusal::InexactSuffix),
    }
    Ok(CutPlan {
        evidence,
        through: root_published.through,
        target,
    })
}

pub struct Candidate<V> {
    pub evidence: Option<Evidence>,
    pub publish_at: u64,
    pub root_published: ImageHeader,
    pub current_codec: u64,
    pub target: u64,
    pub target_chain: Digest,
    pub suffix: Vec<Delivery<V>>,
}

pub struct VerifiedCut<M: Machine> {
    plan: CutPlan,
    base: Folded<M>,
    suffix: Vec<Delivery<M::Value>>,
}

impl<M: Machine> VerifiedCut<M> {
    pub fn plan(&self) -> CutPlan {
        self.plan
    }

    pub fn suffix(&self) -> &[Delivery<M::Value>] {
        &self.suffix
    }
}

pub struct ReplayCursor {
    cursor: Cursor,
    evidence: Evidence,
}

impl ReplayCursor {
    fn restore(anchor: ImageAnchor, evidence: Evidence) -> Result<Self, Refusal> {
        let cursor = Cursor::from_capture(
            anchor.incarnation,
            anchor.through,
            anchor.chain,
            anchor.replay_from,
            anchor.window,
        )
        .ok_or(Refusal::InvalidWindow)?;
        Ok(Self { cursor, evidence })
    }

    pub fn cursor(&self) -> &Cursor {
        &self.cursor
    }

    pub fn advance<V>(&mut self, frame: &Delivery<V>) -> Result<(), Refusal> {
        match frame.decide(&self.cursor) {
            Decision::Apply => {
                let at = frame.at().0;
                if at < self.evidence.floor {
                    return Err(Refusal::Trimmed);
                }
                if at > self.evidence.head {
                    return Err(Refusal::Regressed);
                }
                frame.advance(&mut self.cursor);
                Ok(())
            }
            Decision::Gap | Decision::Skip => Err(Refusal::InexactSuffix),
            Decision::Regressed => Err(Refusal::Regressed),
        }
    }
}

fn decoded_header<M>(decoded: &Decoded<M>) -> ImageHeader {
    ImageHeader {
        incarnation: decoded.capture.incarnation,
        through: decoded.capture.through,
        chain: decoded.capture.chain,
        root: decoded.root,
        codec: decoded.version,
        fold: decoded.fold,
    }
}

/// Opens the authenticated image prefix for classification of subsequent deliveries.
pub fn replay_cursor<M>(
    evidence: Evidence,
    publish_at: u64,
    root_published: &ImageHeader,
    current_codec: u64,
    decoded: &Decoded<M>,
) -> Result<ReplayCursor, Refusal> {
    admit(&CandidateSummary {
        evidence: Some(evidence),
        publish_at,
        root_published,
        decoded: &decoded_header(decoded),
        current_codec,
        target: root_published.through,
        suffix: None,
        tables: &decoded.tables,
    })?;
    ReplayCursor::restore(decoded.capture.clone(), evidence)
}

#[derive(Debug)]
pub enum VerifyImageError<E> {
    Decode(E),
    Refused(Refusal),
}

pub fn verify_image<C: Codec>(
    codec: &C,
    image: &C::Image,
    candidate: Candidate<<C::Machine as Machine>::Value>,
) -> Result<VerifiedCut<C::Machine>, VerifyImageError<C::Error>> {
    let decoded = codec.restore(image).map_err(VerifyImageError::Decode)?;
    verify_cut(candidate, decoded).map_err(VerifyImageError::Refused)
}

pub fn verify_cut<M: Machine>(
    candidate: Candidate<M::Value>,
    decoded: Decoded<M>,
) -> Result<VerifiedCut<M>, Refusal> {
    let suffix = candidate
        .suffix
        .first()
        .zip(candidate.suffix.last())
        .map(|(first, last)| (first.at().0, last.at().0));
    let plan = admit(&CandidateSummary {
        evidence: candidate.evidence,
        publish_at: candidate.publish_at,
        root_published: &candidate.root_published,
        decoded: &decoded_header(&decoded),
        current_codec: candidate.current_codec,
        target: candidate.target,
        suffix,
        tables: &decoded.tables,
    })?;

    let mut verified_cursor = ReplayCursor::restore(decoded.capture, plan.evidence())?;
    let base_cursor = verified_cursor.cursor().clone();
    for frame in &candidate.suffix {
        verified_cursor.advance(frame)?;
        if frame.at().0 == candidate.publish_at {
            let Some(Entry::RootPublish(root_publish)) = frame.entry() else {
                return Err(Refusal::Unpublished);
            };
            let header = &candidate.root_published;
            if root_publish.through.0 != header.through
                || root_publish.chain != header.chain
                || root_publish.root != header.root
                || root_publish.codec != header.codec
                || root_publish.fold != header.fold
            {
                return Err(Refusal::Unpublished);
            }
        }
    }
    if verified_cursor.cursor().chain() != candidate.target_chain {
        return Err(Refusal::Regressed);
    }

    Ok(VerifiedCut {
        plan,
        base: Folded {
            cursor: base_cursor,
            machine: decoded.machine,
            intake: decoded.intake,
        },
        suffix: candidate.suffix,
    })
}

#[derive(Debug)]
pub enum InstallError<R, I> {
    Refused(Refusal),
    Retry(R),
    Invalid(I),
}

pub fn install<M: Machine>(
    cut: VerifiedCut<M>,
) -> Result<Folded<M>, InstallError<M::Retry, M::Invalid>> {
    let mut folded = cut.base;
    for frame in cut.suffix {
        folded = match step(folded, &frame) {
            Ok((folded, _)) => folded,
            Err(StepError::Gap { .. }) => {
                return Err(InstallError::Refused(Refusal::InexactSuffix));
            }
            Err(StepError::Regressed) => return Err(InstallError::Refused(Refusal::Regressed)),
            Err(StepError::Retry { cause, .. }) => return Err(InstallError::Retry(cause)),
            Err(StepError::Invalid(cause)) => return Err(InstallError::Invalid(cause)),
        };
    }
    Ok(folded)
}

pub fn genesis<M: Machine>(
    cut: VerifiedCut<M>,
    incarnation: Incarnation,
    first: &Delivery<M::Value>,
) -> Result<Folded<M>, InstallError<M::Retry, M::Invalid>> {
    if incarnation == cut.plan.evidence.incarnation {
        return Err(InstallError::Refused(Refusal::ReusedIncarnation));
    }
    let Some(Entry::Lineage(lineage)) = first.entry() else {
        return Err(InstallError::Refused(Refusal::InvalidLineage));
    };
    let mut cursor = Cursor::new(incarnation);
    if lineage.predecessor.incarnation != cut.plan.evidence.incarnation
        || lineage.predecessor.through.0 != cut.plan.target()
        || first.decide(&cursor) != Decision::Apply
    {
        return Err(InstallError::Refused(Refusal::InvalidLineage));
    }
    let mut inherited = install(cut)?;
    first.advance(&mut cursor);
    inherited.cursor = cursor;
    Ok(inherited)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn header() -> ImageHeader {
        ImageHeader {
            incarnation: Incarnation([1; 32]),
            through: 5,
            chain: [2; 32],
            root: [3; 32],
            codec: 4,
            fold: [6; 32],
        }
    }

    fn summary<'a>(
        root_published: &'a ImageHeader,
        decoded: &'a ImageHeader,
    ) -> CandidateSummary<'a> {
        CandidateSummary {
            evidence: Some(Evidence {
                kind: EvidenceKind::Restart,
                incarnation: Incarnation([1; 32]),
                floor: 6,
                head: 8,
            }),
            publish_at: 6,
            root_published,
            decoded,
            current_codec: 5,
            target: 8,
            suffix: Some((6, 8)),
            tables: &[],
        }
    }

    #[test]
    fn admission_binds_the_image_and_exact_retained_suffix() {
        let header = header();
        let mut candidate = summary(&header, &header);
        assert!(admit(&candidate).is_ok());
        candidate.suffix = Some((7, 8));
        assert_eq!(admit(&candidate), Err(Refusal::InexactSuffix));
        candidate.suffix = Some((5, 8));
        assert_eq!(admit(&candidate), Err(Refusal::Trimmed));
        candidate.suffix = None;
        assert_eq!(admit(&candidate), Err(Refusal::InexactSuffix));
        candidate.target = 5;
        assert!(admit(&candidate).is_ok());
        candidate.target = 9;
        assert_eq!(admit(&candidate), Err(Refusal::Regressed));
    }

    #[test]
    fn admission_refuses_an_image_with_an_unflushed_or_overrun_table() {
        let header = header();
        let table = |last_write, flushed| ImageTable { table: TableRef::new("public", "docs"), last_write, flushed };
        let complete = [table(3, 4), table(5, 5)];
        let mut candidate = summary(&header, &header);
        candidate.tables = &complete;
        assert!(admit(&candidate).is_ok());
        let incomplete = [[table(3, 4), table(5, 4)], [table(3, 4), table(6, 6)]];
        for marks in &incomplete {
            candidate.tables = marks;
            assert_eq!(admit(&candidate), Err(Refusal::ImageIncomplete { table: TableRef::new("public", "docs") }));
        }
    }

    #[test]
    fn admission_refuses_images_with_mismatched_metadata() {
        let root_published = header();
        let mismatched = ImageHeader {
            root: [8; 32],
            ..header()
        };
        assert_eq!(
            admit(&summary(&root_published, &mismatched)),
            Err(Refusal::RootMismatch)
        );
        let mut mismatched = header();
        mismatched.fold[31] ^= 1;
        assert_eq!(
            admit(&summary(&root_published, &mismatched)),
            Err(Refusal::FoldMismatch)
        );
        let mismatched = ImageHeader {
            ..header()
        };
        assert_eq!(
            admit(&summary(&root_published, &mismatched)),
            Err(Refusal::HeaderMismatch)
        );
    }

    struct Count(usize);

    impl Machine for Count {
        type Value = ();
        type Prepared = ();
        type Retry = ();
        type Invalid = ();

        fn prepare(&self, _: &rtdb_types::kernel::Batch<()>) -> Result<(), ()> {
            Ok(())
        }

        fn apply(self, _: rtdb_types::kernel::Pos, _: ()) -> Result<Self, ()> {
            Ok(Self(self.0 + 1))
        }
    }

    fn framed(at: u64, cursor: &Cursor, entry: Entry<()>) -> Delivery<()> {
        use rtdb_types::kernel::{Framed, Header, Pos, StoredEntry};
        Delivery::Admitted(Framed {
            at: Pos(at),
            header: Header {
                prev: cursor.chain(),
                replay_from: cursor.replay_from().map(Pos),
            },
            stored: StoredEntry {
                entry,
                digest: crate::digest::stored_frame_digest(&at.to_be_bytes()),
            },
        })
    }

    fn batch() -> Entry<()> {
        Entry::Batch(rtdb_types::kernel::Batch {
            t: rtdb_types::Timestamp(1),
            ops: vec![],
            key: None,
            intake: None,
        })
    }

    #[test]
    fn install_replays_only_the_certified_suffix_from_the_decoded_image() {
        use rtdb_types::kernel::{RootPublish, Pos};

        let incarnation = Incarnation([1; 32]);
        let folded = Folded::start(incarnation, Count(0));
        let first = framed(1, folded.cursor(), batch());
        let (folded, _) = step(folded, &first).ok().unwrap();
        let base = capture(folded.cursor()).into_anchor();
        let root_publication = RootPublish {
            through: Pos(1),
            root: [2; 32],
            codec: 4,
            chain: base.chain,
            fold: [3; 32],
            t_through: rtdb_types::Timestamp(1),
        };
        let second = framed(2, folded.cursor(), Entry::RootPublish(root_publication));
        let (after_publish, _) = step(folded, &second).ok().unwrap();
        let third = framed(3, after_publish.cursor(), batch());
        let (expected, _) = step(after_publish, &third).ok().unwrap();

        let candidate = Candidate {
            evidence: Some(Evidence {
                kind: EvidenceKind::Restart,
                incarnation,
                floor: 2,
                head: 3,
            }),
            publish_at: 2,
            root_published: ImageHeader {
                incarnation,
                through: 1,
                chain: base.chain,
                root: [2; 32],
                codec: 4,
                fold: [3; 32],
            },
            current_codec: 5,
            target: 3,
            target_chain: expected.cursor().chain(),
            suffix: vec![second, third],
        };
        let mut decoded = Decoded {
            capture: base,
            machine: Count(1),
            intake: crate::intake::Watermarks::default(),
            version: 4,
            root: [2; 32],
            fold: [3; 32],
            tables: vec![],
        };
        let open = |decoded: &Decoded<Count>| {
            replay_cursor(
                candidate.evidence.unwrap(),
                candidate.publish_at,
                &candidate.root_published,
                candidate.current_codec,
                decoded,
            )
        };
        let root = decoded.root;
        decoded.root = [9; 32];
        assert!(matches!(open(&decoded), Err(Refusal::RootMismatch)));
        decoded.root = root;
        let mut replay = open(&decoded).unwrap();
        assert_eq!(
            replay.advance(&candidate.suffix[1]),
            Err(Refusal::InexactSuffix)
        );
        assert_eq!(replay.cursor().cut(), 1);
        replay.advance(&candidate.suffix[0]).unwrap();
        assert_eq!(
            replay.advance(&candidate.suffix[0]),
            Err(Refusal::InexactSuffix)
        );
        replay.advance(&candidate.suffix[1]).unwrap();
        assert_eq!(replay.cursor(), expected.cursor());
        let beyond = framed(4, replay.cursor(), batch());
        assert_eq!(replay.advance(&beyond), Err(Refusal::Regressed));
        assert_eq!(replay.cursor(), expected.cursor());
        assert_eq!(decoded.machine.0, 1);

        let verified = verify_cut(candidate, decoded).unwrap();
        assert_eq!(verified.suffix().len(), 2);
        let installed = install(verified).unwrap();
        assert_eq!(installed.cursor(), expected.cursor());
        assert_eq!(installed.machine().0, expected.machine().0);
    }

    #[test]
    fn successor_requires_a_fresh_incarnation_and_the_exact_predecessor_cut() {
        use rtdb_types::kernel::{Cut, ForkEdge, Pos};

        let predecessor = Incarnation([1; 32]);
        let successor = Incarnation([2; 32]);
        let verified_predecessor = || {
            let cursor = Cursor::new(predecessor);
            let image = ImageHeader {
                incarnation: predecessor,
                through: 0,
                chain: cursor.chain(),
                root: [3; 32],
                codec: 4,
                fold: [5; 32],
            };
            verify_cut(
                Candidate {
                    evidence: Some(Evidence {
                        kind: EvidenceKind::Archive,
                        incarnation: predecessor,
                        floor: 1,
                        head: 1,
                    }),
                    publish_at: 1,
                    root_published: image,
                    current_codec: 5,
                    target: 0,
                    target_chain: cursor.chain(),
                    suffix: vec![],
                },
                Decoded {
                    capture: capture(&cursor).into_anchor(),
                    machine: Count(0),
                    intake: crate::intake::Watermarks::default(),
                    version: 4,
                    root: [3; 32],
                    fold: [5; 32],
                    tables: vec![],
                },
            )
            .unwrap()
        };
        let lineage = |through| {
            framed(
                1,
                &Cursor::new(successor),
                Entry::Lineage(ForkEdge {
                    predecessor: Cut {
                        incarnation: predecessor,
                        through,
                    },
                    evidence: [6; 32],
                }),
            )
        };
        let initialized = genesis(verified_predecessor(), successor, &lineage(Pos(0))).unwrap();
        assert_eq!(initialized.cursor().incarnation(), successor);
        assert_eq!(initialized.cursor().cut(), 1);
        assert!(matches!(
            genesis(verified_predecessor(), successor, &lineage(Pos(1))),
            Err(InstallError::Refused(Refusal::InvalidLineage))
        ));
        assert!(matches!(
            genesis(verified_predecessor(), predecessor, &lineage(Pos(0))),
            Err(InstallError::Refused(Refusal::ReusedIncarnation))
        ));
    }
}
