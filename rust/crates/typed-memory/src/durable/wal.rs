//! A passive batch of whole decisions. Replies wait for durable acceptance of every record.
#![allow(unexpected_cfgs)]
use super::checkpoint_step;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// The bytes that were appended to `file`.
    pub uninterp spec fn holds<F>(file: F) -> Seq<Vec<u8>>;

    /// The bytes of `file` that survive a crash.
    pub uninterp spec fn synced<F>(file: F) -> Seq<Vec<u8>>;

    pub open spec fn settled<F>(file: F) -> bool {
        synced(file) == holds(file)
    }

    impl<F> Log<F> {
        /// Every record that this log took, written or not.
        pub closed spec fn accepted(&self) -> Seq<Vec<u8>> {
            self.confirmed@ + self.buffer@
        }

        pub closed spec fn pending(&self) -> Seq<Vec<u8>> {
            self.buffer@
        }

        pub closed spec fn decisions(&self) -> u64 {
            self.sequence
        }

        pub closed spec fn grouped(&self) -> bool {
            self.grouping
        }

        pub closed spec fn has_stopped(&self) -> bool {
            self.failed
        }

        /// The opening was settled and every successful append extended it durably.
        pub closed spec fn faithful(&self) -> bool {
            self.agrees@
        }

        /// Physical premise for one successful append, independent of the reply.
        pub closed spec fn persisted(&self, before: &Self, batch: Seq<Vec<u8>>) -> bool {
            holds(self.file) == holds(before.file) + batch && settled(self.file)
        }

        /// Every accepted decision survives a crash.
        pub closed spec fn answered(&self) -> bool {
            !self.failed && synced(self.file) == self.accepted() && settled(self.file)
        }

        pub closed spec fn acknowledgements(&self) -> Seq<Vec<u8>> {
            self.confirmed@
        }

        /// A live reply covers all accepted bytes. Crash survival also needs faithful storage.
        pub open spec fn acknowledged(&self) -> bool {
            !self.has_stopped() && self.acknowledgements() == self.accepted() && (self.faithful() ==> self.answered())
        }

        pub closed spec fn wf(&self) -> bool {
            !self.failed && self.faithful() ==> holds(self.file) == self.confirmed@ && settled(self.file)
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Medium: Sized {
    type Error;

    /// Upper bound for each complete framed decision or replacement root.
    fn object_limit(&self) -> usize;

    /// The bound of one framed decision, where a decision may be less than a root.
    fn record_limit(&self) -> usize { self.object_limit() }

    /// The bound of a root behind a decision that adds to the database, where the host set one.
    fn growth_limit(&self) -> usize { self.object_limit() }

    /// Success reports the complete batch held through the given ordinal.
    /// The WAL checks its own transitions for arbitrary replies from this port.
    fn append(&mut self, through: u64, records: &[Vec<u8>]) -> Result<(), Self::Error>;

    #[cfg(any(test, feature = "test-support"))]
    fn append_losing_reply(&mut self, through: u64, records: &[Vec<u8>]) -> Result<(), Self::Error> {
        self.append(through, records)
    }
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

pub(super) enum FinishError<E> {
    UnfinishedClock,
    Log(Stop<E>),
}

pub struct Log<F> {
    pub(super) file: F,
    /// What was accepted since the last write.
    buffer: Vec<Vec<u8>>,
    /// The opening prefix followed by exactly the batches acknowledged by the medium.
    #[cfg(verus_keep_ghost)]
    confirmed: Ghost<Seq<Vec<u8>>>,
    #[cfg(verus_keep_ghost)]
    agrees: Ghost<bool>,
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
        ensures out.wf(), out.faithful(), out.acknowledged(), out.decisions() == sequence, !out.has_stopped(),
            !out.grouped(), out.pending().len() == 0, out.answered(), out.accepted() == holds(file),
    ))]
    pub fn opened(file: F, sequence: u64) -> Self {
        let log = Self {
            #[cfg(verus_keep_ghost)]
            confirmed: verus_exec_expr!(Ghost(holds(file))),
            #[cfg(verus_keep_ghost)]
            agrees: verus_exec_expr!(Ghost(true)),
            file,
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

    /// Whether the log stands between two decisions, with one file.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.wf(),
        ensures out ==> self.acknowledged() && !self.grouped(),
            out <==> (!self.has_stopped() && !self.grouped()
                && self.pending().len() == 0),
    ))]
    pub fn idle(&self) -> bool {
        let idle = !self.failed && !self.grouping && self.buffer.is_empty();
        #[cfg(verus_keep_ghost)]
        proof! { if idle { assert(self.accepted() =~= self.confirmed@); } }
        idle
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).wf(), final(self).has_stopped(), final(self).decisions() == old(self).decisions(),
        final(self).faithful() == old(self).faithful(),
        final(self).accepted() == old(self).accepted(), final(self).grouped() == old(self).grouped(),
        final(self).pending() == old(self).pending(),
        final(self).acknowledgements() == old(self).acknowledgements(),
    ))]
    pub fn stop(&mut self) {
        self.failed = true;
    }

    /// Takes one decision. Outside a group it waits for the medium to acknowledge the batch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            old(self).grouped() && !old(self).has_stopped() && old(self).decisions() < u64::MAX
                ==> out is Ok && final(self).grouped()
                    && final(self).pending() == old(self).pending().push(record)
                    && final(self).acknowledgements() == old(self).acknowledgements(),
            out is Ok ==> final(self).accepted() == old(self).accepted() + seq![record]
                && final(self).decisions() == old(self).decisions() + 1
                && (old(self).grouped() || final(self).acknowledged()),
            out is Ok ==> final(self).faithful() == (old(self).faithful() &&
                (old(self).grouped() || final(self).persisted(old(self), old(self).pending().push(record)))),
            out is Err ==> final(self).has_stopped(),
    ))]
    pub fn record(&mut self, record: Vec<u8>) -> Result<(), Stop<F::Error>> {
        if self.failed {
            return Err(Stop::Stopped);
        }
        let Some(sequence) = self.next() else {
            self.failed = true;
            return Err(Stop::Exhausted);
        };
        self.sequence = sequence;
        self.buffer.push(record);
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
                && self.pending().len() == 0),
            out ==> self.acknowledged(),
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
            final(self).pending() == old(self).pending(),
            final(self).acknowledgements() == old(self).acknowledgements(),
            final(self).faithful() == old(self).faithful(),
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
                && final(self).grouped() == old(self).grouped(),
            *clock is None ==> !final(self).grouped(),
            out is Ok ==> final(self).pending().len() == 0,
            out is Err ==> final(self).pending() == old(self).pending()
                && final(self).acknowledgements() == old(self).acknowledgements(),
            out is Err ==> final(self).has_stopped(),
            old(self).has_stopped() ==> out is Err,
            out is Ok ==> final(self).has_stopped() == old(self).has_stopped(),
            out is Ok ==> *clock is None && final(self).accepted() == old(self).accepted()
                && final(self).decisions() == old(self).decisions()
                && final(self).acknowledged(),
            out is Ok ==> final(self).faithful() == (old(self).faithful() &&
                (old(self).pending().len() == 0 || final(self).persisted(old(self), old(self).pending()))),
    ))]
    pub(super) fn finish_turn(&mut self, clock: &Option<Vec<u8>>) -> Result<(), FinishError<F::Error>> {
        if clock.is_some() {
            self.stop();
            return Err(FinishError::UnfinishedClock);
        }
        match self.flush() {
            Ok(()) => Ok(()),
            Err(error) => Err(FinishError::Log(error)),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(),
            !final(self).grouped(),
            out is Ok ==> final(self).pending().len() == 0,
            out is Err ==> final(self).pending() == old(self).pending()
                && final(self).acknowledgements() == old(self).acknowledgements(),
            out is Ok ==> final(self).faithful() == (old(self).faithful() &&
                (old(self).pending().len() == 0 || final(self).persisted(old(self), old(self).pending()))),
            out is Ok ==> final(self).acknowledged()
                && final(self).accepted() == old(self).accepted()
                && final(self).decisions() == old(self).decisions(),
            out is Ok ==> final(self).has_stopped() == old(self).has_stopped(),
            old(self).has_stopped() ==> out is Err,
            out is Err ==> final(self).has_stopped(),
    ))]
    fn flush(&mut self) -> Result<(), Stop<F::Error>> {
        self.grouping = false;
        if self.failed {
            return Err(Stop::Stopped);
        }
        if self.buffer.is_empty() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(self.accepted() =~= self.confirmed@); }
            return Ok(());
        }
        match self.write_out() {
            Ok(()) => Ok(()),
            Err(stop) => {
                self.failed = true;
                Err(stop)
            },
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(), !old(self).has_stopped(), old(self).pending().len() > 0,
        ensures
            final(self).failed == old(self).failed,
            final(self).grouped() == old(self).grouped(),
            final(self).decisions() == old(self).decisions(),
            out is Err ==> final(self).pending() == old(self).pending()
                && final(self).acknowledgements() == old(self).acknowledgements(),
            out is Ok ==> final(self).wf() && final(self).acknowledged()
                && final(self).pending().len() == 0 && final(self).accepted() == old(self).accepted(),
            out is Ok ==> final(self).faithful() == (old(self).faithful() &&
                final(self).persisted(old(self), old(self).pending())),
    ))]
    fn write_out(&mut self) -> Result<(), Stop<F::Error>> {
        #[cfg(any(test, feature = "test-support"))]
        if self.fail_sync {
            self.sync_count += 1;
            self.file.append_losing_reply(self.sequence, self.buffer.as_slice()).map_err(Stop::File)?;
            return Err(Stop::Injected);
        }
        #[cfg(verus_keep_ghost)]
        let before = verus_exec_expr!(Ghost(holds(self.file)));
        let batch = self.buffer.as_slice();
        let reply = self.file.append(self.sequence, batch);
        #[cfg(verus_keep_ghost)]
        proof! {
            if reply is Ok {
                self.agrees = Ghost(self.agrees@ && holds(self.file) == before@ + batch@ && settled(self.file));
                self.confirmed = Ghost(self.confirmed@ + batch@);
            }
        }
        if let Err(error) = reply {
            return Err(Stop::File(error));
        }
        #[cfg(any(test, feature = "test-support"))]
        {
            self.sync_count += 1;
        }
        self.buffer.clear();
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self.accepted() =~= self.confirmed@);
        }
        Ok(())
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
