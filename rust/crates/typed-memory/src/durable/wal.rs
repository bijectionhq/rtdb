//! The open WAL of one directory. It answers a decision only once every
//! decision up to it has crossed the barrier of each file that a later opening
//! can read, and after one uncertain write it answers nothing more.
#![allow(unexpected_cfgs)]

use super::checkpoint_step::{self, Publication};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// The bytes that were appended to `file`.
    pub uninterp spec fn holds<F>(file: F) -> Seq<u8>;

    /// The bytes of `file` that survive a crash.
    pub uninterp spec fn synced<F>(file: F) -> Seq<u8>;

    pub open spec fn settled<F>(file: F) -> bool {
        synced(file) == holds(file)
    }

    impl<F> Log<F> {
        /// Every byte that this log took, written or not.
        pub closed spec fn accepted(&self) -> Seq<u8> {
            holds(self.file) + self.buffer@
        }

        pub closed spec fn pending(&self) -> Seq<u8> {
            self.buffer@
        }

        /// The stream a promoted mirror would carry, including pending decisions.
        pub closed spec fn mirror_stream(&self) -> Seq<u8> {
            match self.mirror {
                Some(file) => holds(file) + self.buffer@,
                None => Seq::empty(),
            }
        }

        pub closed spec fn decisions(&self) -> u64 {
            self.sequence
        }

        pub closed spec fn grouped(&self) -> bool {
            self.grouping
        }

        pub closed spec fn has_mirror(&self) -> bool {
            self.mirror is Some
        }

        pub closed spec fn has_stopped(&self) -> bool {
            self.failed
        }

        /// Every accepted byte survives a crash, in the file and in its mirror.
        pub closed spec fn answered(&self) -> bool {
            !self.failed && synced(self.file) == self.accepted() && self.files_settled()
        }

        pub closed spec fn files_settled(&self) -> bool {
            settled(self.file) && (self.mirror matches Some(mirror) ==> settled(mirror))
        }

        /// A log that has not stopped and buffers nothing has nothing left to sync.
        pub closed spec fn wf(&self) -> bool {
            !self.failed && self.buffer@.len() == 0 ==> self.files_settled()
        }
    }
}

/// An open file. Each contract is what the operating system promises, and a
/// failure promises nothing.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Medium: Sized {
    type Error;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok ==> holds(*final(self)) == holds(*old(self)) + bytes@,
    ))]
    fn append(&mut self, bytes: &[u8]) -> Result<(), Self::Error>;

    /// After success every byte that was appended before survives a crash.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok ==> holds(*final(self)) == holds(*old(self)) && settled(*final(self)),
    ))]
    fn barrier(&mut self) -> Result<(), Self::Error>;
}

/// Why the log took no more.
pub enum Stop<E> {
    /// It had stopped before.
    Stopped,
    /// No sequence is left.
    Exhausted,
    File(E),
    Injected,
}

/// A group has ended and its replies may leave.
pub struct Ended(());

pub(super) enum FinishError<E> {
    UnfinishedClock,
    Log(Stop<E>),
}

pub struct Log<F> {
    file: F,
    /// The file that a running checkpoint puts in place of `file`.
    mirror: Option<F>,
    /// What was accepted since the last write.
    buffer: Vec<u8>,
    grouping: bool,
    failed: bool,
    sequence: u64,
    #[cfg(any(test, feature = "test-support"))]
    pub sync_count: usize,
    #[cfg(any(test, feature = "test-support"))]
    pub fail_sync: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<F: Medium> Log<F> {
    /// The log of `file`, whose bytes all crossed its barrier and end with the decision `sequence`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires settled(file),
        ensures out.wf(), out.decisions() == sequence, !out.has_stopped(), !out.has_mirror(),
            !out.grouped(), out.pending().len() == 0, out.answered(), out.accepted() == holds(file),
    ))]
    pub fn opened(file: F, sequence: u64) -> Self {
        let log = Self {
            file,
            mirror: None,
            buffer: Vec::new(),
            grouping: false,
            failed: false,
            sequence,
            #[cfg(any(test, feature = "test-support"))]
            sync_count: 0,
            #[cfg(any(test, feature = "test-support"))]
            fail_sync: false,
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(log.accepted() =~= holds(log.file)); }
        log
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.decisions()))]
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has_stopped()))]
    pub fn stopped(&self) -> bool {
        self.failed
    }

    /// The sequence of the next decision, if one is left.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(next) ==> next == self.decisions() + 1,
        out is None ==> self.decisions() == u64::MAX,
    ))]
    pub fn next(&self) -> Option<u64> {
        if self.sequence == u64::MAX { None } else { Some(self.sequence + 1) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.has_mirror()))]
    pub fn mirrored(&self) -> bool {
        self.mirror.is_some()
    }

    /// Whether the log stands between two decisions, with one file.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures out ==> self.answered() && !self.has_mirror() && !self.grouped(),
            out <==> (!self.has_stopped() && !self.grouped()
                && !self.has_mirror() && self.pending().len() == 0),
    ))]
    pub fn idle(&self) -> bool {
        let idle = !self.failed && !self.grouping && self.mirror.is_none() && self.buffer.is_empty();
        #[cfg(verus_keep_ghost)]
        proof! { if idle { assert(self.accepted() =~= holds(self.file)); } }
        idle
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).wf(), final(self).has_stopped(), final(self).decisions() == old(self).decisions(),
        final(self).accepted() == old(self).accepted(), final(self).grouped() == old(self).grouped(),
        final(self).has_mirror() == old(self).has_mirror(),
        final(self).mirror_stream() == old(self).mirror_stream(),
    ))]
    pub fn stop(&mut self) {
        self.failed = true;
    }

    /// Takes one decision. Outside a group it has survived a crash when this answers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            out is Ok ==> final(self).accepted() == old(self).accepted() + head@ + body@
                && final(self).decisions() == old(self).decisions() + 1
                && (old(self).grouped() || final(self).answered()),
            out is Ok ==> final(self).has_mirror() == old(self).has_mirror(),
            out is Ok && old(self).has_mirror() ==> final(self).mirror_stream()
                == old(self).mirror_stream() + head@ + body@,
            out is Err ==> final(self).has_stopped(),
    ))]
    pub fn record(&mut self, head: &[u8], body: &[u8]) -> Result<(), Stop<F::Error>> {
        if self.failed {
            return Err(Stop::Stopped);
        }
        let Some(sequence) = self.next() else {
            self.failed = true;
            return Err(Stop::Exhausted);
        };
        self.sequence = sequence;
        self.buffer.extend_from_slice(head);
        self.buffer.extend_from_slice(body);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.buffer@ =~= old(self).buffer@ + head@ + body@);
            assert(self.accepted() =~= old(self).accepted() + head@ + body@);
            if self.has_mirror() {
                assert(self.mirror_stream() =~= old(self).mirror_stream() + head@ + body@);
            }
        }
        if self.grouping {
            return Ok(());
        }
        self.flush()
    }

    /// A checkpoint or rotation must cover every clock that was folded into the live state.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures
            out <==> (*clock is None && !self.has_stopped() && !self.grouped()
                && !self.has_mirror() && self.pending().len() == 0),
            out ==> self.answered(),
    ))]
    pub(super) fn between_turns(&self, clock: &Option<Vec<u8>>) -> bool {
        self.idle() && clock.is_none()
    }

    /// Later decisions wait for the group barrier. A stopped log starts no group.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(),
            final(self).grouped() == !old(self).has_stopped(),
            final(self).has_mirror() == old(self).has_mirror(),
            final(self).mirror_stream() == old(self).mirror_stream(),
            final(self).has_stopped() == old(self).has_stopped(),
            final(self).accepted() == old(self).accepted(),
            final(self).decisions() == old(self).decisions(),
    ))]
    pub fn begin_group(&mut self) {
        self.grouping = !self.failed;
    }

    /// An installed clock without a journal decision makes acknowledgement unsafe.
    /// Stop before the barrier so neither a live group nor an earlier stop can release a reply.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            (out matches Err(FinishError::UnfinishedClock)) <==> (*clock is Some),
            *clock is Some ==> final(self).accepted() == old(self).accepted()
                && final(self).decisions() == old(self).decisions()
                && final(self).has_mirror() == old(self).has_mirror()
                && final(self).mirror_stream() == old(self).mirror_stream()
                && final(self).grouped() == old(self).grouped(),
            *clock is None ==> !final(self).grouped(),
            out is Err ==> final(self).has_stopped(),
            out is Ok ==> final(self).has_stopped() == old(self).has_stopped(),
            out is Ok ==> *clock is None && final(self).accepted() == old(self).accepted()
                && final(self).decisions() == old(self).decisions()
                && final(self).has_mirror() == old(self).has_mirror()
                && final(self).mirror_stream() == old(self).mirror_stream()
                && (final(self).answered() || old(self).has_stopped() && !old(self).grouped()),
    ))]
    pub(super) fn finish_turn(&mut self, clock: &Option<Vec<u8>>) -> Result<Ended, FinishError<F::Error>> {
        if clock.is_some() {
            self.stop();
            return Err(FinishError::UnfinishedClock);
        }
        match self.end_group() {
            Ok(ended) => Ok(ended),
            Err(error) => Err(FinishError::Log(error)),
        }
    }

    /// Ends the group. A log that had stopped before it took no decision in it,
    /// and its replies are refusals.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            !final(self).grouped(),
            out is Ok ==> final(self).has_mirror() == old(self).has_mirror()
                && final(self).mirror_stream() == old(self).mirror_stream(),
            out is Ok ==> final(self).accepted() == old(self).accepted()
                && final(self).decisions() == old(self).decisions()
                && (final(self).answered() || old(self).has_stopped() && !old(self).grouped()),
            out is Ok ==> final(self).has_stopped() == old(self).has_stopped(),
            out is Err ==> final(self).has_stopped(),
    ))]
    fn end_group(&mut self) -> Result<Ended, Stop<F::Error>> {
        if self.failed && !self.grouping {
            return Ok(Ended(()));
        }
        match self.flush() {
            Ok(()) => Ok(Ended(())),
            Err(stop) => Err(stop),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            !final(self).grouped(),
            out is Ok ==> final(self).has_mirror() == old(self).has_mirror()
                && final(self).mirror_stream() == old(self).mirror_stream(),
            out is Ok ==> final(self).answered()
                && final(self).accepted() == old(self).accepted()
                && final(self).decisions() == old(self).decisions(),
            out is Ok ==> final(self).has_stopped() == old(self).has_stopped(),
            out is Err ==> final(self).has_stopped(),
    ))]
    fn flush(&mut self) -> Result<(), Stop<F::Error>> {
        self.grouping = false;
        if self.failed {
            return Err(Stop::Stopped);
        }
        if self.buffer.is_empty() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.accepted() =~= holds(self.file)); }
            return Ok(());
        }
        // Any uncertain write stops the log, also one to a mirror that may
        // become the recovery WAL.
        match self.write_out() {
            Ok(()) => Ok(()),
            Err(stop) => {
                self.failed = true;
                Err(stop)
            },
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        final(self).failed == old(self).failed,
        final(self).grouped() == old(self).grouped(),
        out is Ok ==> final(self).has_mirror() == old(self).has_mirror()
            && final(self).mirror_stream() == old(self).mirror_stream(),
        final(self).decisions() == old(self).decisions(),
        out is Ok ==> final(self).buffer@.len() == 0 && final(self).files_settled()
            && synced(final(self).file) == old(self).accepted()
            && final(self).accepted() == old(self).accepted(),
    ))]
    fn write_out(&mut self) -> Result<(), Stop<F::Error>> {
        if let Err(error) = self.file.append(self.buffer.as_slice()) {
            return Err(Stop::File(error));
        }
        if let Some(mut mirror) = self.mirror.take() {
            let written = write_synced(&mut mirror, self.buffer.as_slice());
            self.mirror = Some(mirror);
            if let Err(error) = written {
                return Err(Stop::File(error));
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        {
            self.sync_count += 1;
            if self.fail_sync {
                return Err(Stop::Injected);
            }
        }
        if let Err(error) = self.file.barrier() {
            return Err(Stop::File(error));
        }
        self.buffer.clear();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.accepted() =~= holds(self.file));
            assert(self.mirror_stream() =~= old(self).mirror_stream());
        }
        Ok(())
    }

    /// Writes every later decision to `mirror` too.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(), settled(mirror),
        ensures final(self).has_mirror(),
            final(self).mirror_stream() == holds(mirror) + old(self).pending(),
            final(self).grouped() == old(self).grouped(),
            final(self).wf(), final(self).has_stopped() == old(self).has_stopped(),
            final(self).accepted() == old(self).accepted(), final(self).decisions() == old(self).decisions(),
    ))]
    pub fn mirror_to(&mut self, mirror: F) {
        self.mirror = Some(mirror);
    }

    /// Ends the mirror, and with `switch` writes to it alone from here on.
    /// Answers whether there was one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures out == old(self).has_mirror(), !final(self).has_mirror(),
            final(self).pending() == old(self).pending(),
            final(self).accepted() == (if switch && out {
                old(self).mirror_stream()
            } else {
                old(self).accepted()
            }),
            final(self).grouped() == old(self).grouped(),
            final(self).wf(), final(self).has_stopped() == old(self).has_stopped(),
            final(self).decisions() == old(self).decisions(),
    ))]
    pub fn end_mirror(&mut self, switch: bool) -> bool {
        let Some(mirror) = self.mirror.take() else { return false };
        if switch {
            self.file = mirror;
        }
        true
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(), !final(self).has_mirror(),
            final(self).decisions() == old(self).decisions(),
            final(self).grouped() == old(self).grouped(),
            final(self).accepted() == (if old(self).has_mirror() && !(publication is Copying) {
                old(self).mirror_stream()
            } else {
                old(self).accepted()
            }),
            (out is Some) == (old(self).has_mirror() && !(publication is Uncertain)),
            out matches Some((sequence, retired)) ==> {
                &&& sequence == (if publication is Settled { captured } else { previous })
                &&& retired@ == (if publication is Settled { eligible@ } else { Seq::empty() })
            },
            final(self).has_stopped() == (old(self).has_stopped() || (out is None)),
    ))]
    pub(super) fn complete_publication<T>(
        &mut self, publication: Publication, previous: u64, captured: u64, eligible: Vec<T>,
    ) -> Option<(u64, Vec<T>)> {
        let switch = checkpoint_step::switches(publication);
        if checkpoint_step::must_stop(publication, self.end_mirror(switch)) {
            self.stop();
            return None;
        }
        let retired = if matches!(publication, Publication::Settled) { eligible } else { Vec::new() };
        Some((checkpoint_step::covered(publication, previous, captured), retired))
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn publication_chooses_the_recovery_file_and_the_checkpoint_together() {
    struct Stream(u8);
    impl Medium for Stream {
        type Error = ();
        fn append(&mut self, _: &[u8]) -> Result<(), ()> { unreachable!() }
        fn barrier(&mut self) -> Result<(), ()> { unreachable!() }
    }
    for (publication, primary, previous, checkpoint) in [
        (Publication::Copying, 1, 2, Some((2, vec![]))),
        (Publication::Uncertain, 2, 2, None),
        (Publication::Settled, 2, 2, Some((7, vec![1, 4]))),
        (Publication::Copying, 1, 7, Some((7, vec![]))),
        (Publication::Settled, 2, 7, Some((7, vec![1, 4]))),
    ] {
        let mut log = Log::opened(Stream(1), 9);
        log.mirror_to(Stream(2));
        assert_eq!(log.complete_publication(publication, previous, 7, vec![1, 4]), checkpoint);
        assert_eq!(log.file.0, primary);
        assert_eq!(log.sequence(), 9);
        assert_eq!(log.stopped(), checkpoint.is_none());
        assert!(!log.mirrored());
        assert_eq!(log.complete_publication(Publication::Settled, 7, 9, vec![8]), None);
        assert!(log.stopped());
        assert!(log.finish_turn(&None).is_ok());
        assert!(log.stopped());
    }
}

/// Appends `bytes` and syncs the file.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok ==> holds(*final(file)) == holds(*old(file)) + bytes@ && settled(*final(file)),
))]
fn write_synced<F: Medium>(file: &mut F, bytes: &[u8]) -> Result<(), F::Error> {
    match file.append(bytes) {
        Ok(()) => file.barrier(),
        Err(error) => Err(error),
    }
}

/// Only covered frames can stream through scratch space without retaining a body.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (number <= checkpoint)))]
// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.covered
pub(super) fn covered(number: u64, checkpoint: u64) -> bool {
    number <= checkpoint
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.follows
pub(super) open spec fn follows_frame(previous: Option<u64>, number: u64, checkpoint: u64) -> bool {
    match previous {
        Some(prior) => number as nat == prior as nat + 1,
        None => 0 < number && number as nat <= checkpoint as nat + 1,
    }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.head
pub(super) open spec fn recovered_sequence_spec(previous: Option<u64>, checkpoint: u64) -> u64 {
    match previous {
        Some(prior) => if prior > checkpoint { prior } else { checkpoint },
        None => checkpoint,
    }
}

}

pub(super) enum Chain {
    Continuous,
    Noncontiguous,
    MissingPrefix,
}

/// The first frame may overlap the checkpoint or start at its successor.
/// Every later frame must be the exact successor, even in a covered prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Continuous) == follows_frame(previous, number, checkpoint),
    previous matches Some(prior) ==> (
        ((out is Continuous) == (number as int == prior as int + 1))
        && ((out is Noncontiguous) == (number as int != prior as int + 1))
    ),
    previous is None ==> (
        ((out is Continuous) == (0 < number && number as int <= checkpoint as int + 1))
        && ((out is Noncontiguous) == (number == 0))
        && ((out is MissingPrefix) == (number as int > checkpoint as int + 1))
    ),
))]
pub(super) fn chain(previous: Option<u64>, number: u64, checkpoint: u64) -> Chain {
    if let Some(prior) = previous {
        if prior < u64::MAX && number == prior + 1 {
            Chain::Continuous
        } else {
            Chain::Noncontiguous
        }
    } else if number == 0 {
        Chain::Noncontiguous
    } else if checkpoint < u64::MAX && number > checkpoint + 1 {
        Chain::MissingPrefix
    } else {
        Chain::Continuous
    }
}

/// Empty and fully covered logs retain the checkpoint sequence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == recovered_sequence_spec(previous, checkpoint),
    out >= checkpoint,
    previous is None ==> out == checkpoint,
    previous matches Some(last) ==> out >= last && (out == last || out == checkpoint),
))]
pub(super) fn recovered_sequence(previous: Option<u64>, checkpoint: u64) -> u64 {
    match previous {
        Some(last) if last > checkpoint => last,
        _ => checkpoint,
    }
}

/// Replay must make progress without reading past either the frame or the buffer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= remaining, out <= capacity,
    out == remaining || out == capacity,
    remaining > 0 && capacity > 0 ==> out > 0,
))]
pub(super) fn read_width(remaining: u64, capacity: u64) -> u64 {
    if remaining < capacity { remaining } else { capacity }
}

/// The declared size is untrusted and may overflow even when the header fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> payload as int + size as int > length as int,
    out matches Some(end) ==> end == payload as int + size as int && end <= length,
))]
pub(super) fn frame_end(payload: u64, size: u64, length: u64) -> Option<u64> {
    if payload > length || size > length - payload {
        None
    } else {
        Some(payload + size)
    }
}

/// Check both the checkpoint owner and every decoded snapshot against the requested database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (stored@ == requested@)))]
pub(super) fn same_database(stored: [u8; 16], requested: [u8; 16]) -> bool {
    let equal = stored == requested;
    #[cfg(verus_keep_ghost)]
    proof! { if equal { assert(stored@ =~= requested@); } }
    equal
}

/// The standalone profile rejects a hosted checkpoint even for the right database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (stored@ == requested@ && host_key@ == [0u8; 32usize]@ && metadata == 0),
))]
pub(super) fn local_checkpoint(stored: [u8; 16], requested: [u8; 16], host_key: [u8; 32], metadata: usize) -> bool {
    let local = host_key == checkpoint_step::standalone_key();
    #[cfg(verus_keep_ghost)]
    proof! { if local { assert(host_key@ =~= [0u8; 32usize]@); } }
    same_database(stored, requested) && local && metadata == 0
}

/// A matching cut alone cannot distinguish two decisions at the same position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (position == expected_position && digest@ == expected_digest@),
))]
pub(super) fn stamp_matches(
    position: u64, digest: [u8; 32], expected_position: u64, expected_digest: [u8; 32],
) -> bool {
    let same_image = digest == expected_digest;
    #[cfg(verus_keep_ghost)]
    proof! { if same_image { assert(digest@ =~= expected_digest@); } }
    position == expected_position && same_image
}
