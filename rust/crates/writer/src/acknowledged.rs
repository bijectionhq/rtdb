//! Acknowledgment binds a nonempty interval of sealed writes to its exact end.
//! The interior identity and stored-byte charge follow the write through Apply.
//! Only the last accepted record supplies the distinct read-back hash.
//! [`stored`] compares each frame with the record the log settled at its place, by position and plaintext commitment.

#![allow(unexpected_cfgs)]

use rtdb_log::segment_log::retained_charge;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub struct Cut {
    pub log_number: u128,
    pub epoch: u64,
    pub through: u64,
}

pub(crate) struct Frame<W> {
    pub(crate) write: W,
    pub(crate) charge: u64,
    pub(crate) digest: [u8; 32],
    /// The plaintext commitment of the record sealed from this write.
    pub(crate) commit: [u8; 32],
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<W> Frame<W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.write == write, out.digest == digest, out.charge > 0, out.commit == commit,
        out.charge == if bytes.len() == 0 { 1 } else { bytes.len() as u64 },
    ))]
    pub(crate) fn new(write: W, bytes: &[u8], digest: [u8; 32], commit: [u8; 32]) -> Self {
        Self { write, charge: retained_charge(bytes.len()), digest, commit }
    }
}

pub struct Acknowledged<W> {
    cut: Cut,
    frames: Vec<Frame<W>>,
    tail: [u8; 32],
}

/// The interval and writer epoch of one acknowledged group. Only [`Acknowledged::settled`] forms it, so a value names
/// entries the log acknowledged. It outlives the frames, which Apply consumes.
pub(crate) struct Settled {
    before: u64,
    through: u64,
    epoch: u64,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Settled {
        /// The position before the first entry, the last entry's position, and the epoch.
        pub(crate) closed spec fn group(&self) -> (u64, u64, u64) { (self.before, self.through, self.epoch) }
    }

    /// `read` returns the position and the plaintext commitment that `model` names for each record.
    pub(crate) open spec fn reads<R, Read: Fn(&R) -> (u64, [u8; 32])>(
        records: Seq<R>, read: Read, model: spec_fn(R) -> (u64, [u8; 32]),
    ) -> bool {
        &&& forall|i: int| 0 <= i < records.len() ==> #[trigger] call_requires(read, (&records[i],))
        &&& forall|i: int, reply: (u64, [u8; 32])| 0 <= i < records.len()
            && #[trigger] call_ensures(read, (&records[i],), reply) ==> reply == model(records[i])
    }

    /// Frame `i` is the record at place `i`: the same position and the same commitment.
    pub(crate) open spec fn same_records<W, R>(
        frames: Seq<Frame<W>>, stamps: Seq<(u64, u64)>, records: Seq<R>, model: spec_fn(R) -> (u64, [u8; 32]),
    ) -> bool {
        &&& frames.len() == records.len()
        &&& forall|i: int| 0 <= i < frames.len() ==>
            model(#[trigger] records[i]) == (stamps[i].0, frames[i].commit)
    }

    impl<W> Acknowledged<W> {
        pub(crate) closed spec fn cut_value(&self) -> Cut { self.cut }
        pub(crate) closed spec fn frame_values(&self) -> Seq<Frame<W>> { self.frames@ }
        pub(crate) closed spec fn tail_bytes(&self) -> Seq<u8> { self.tail@ }

        #[verifier::type_invariant]
        closed spec fn positive_interval(&self) -> bool {
            0 < self.frames@.len() <= self.cut.through
        }
    }

    pub(crate) open spec fn projects<W, Project: Fn(&W) -> (u64, u64)>(
        frames: Seq<Frame<W>>, project: Project, stamps: Seq<(u64, u64)>,
    ) -> bool {
        &&& frames.len() == stamps.len()
        &&& forall|i: int| 0 <= i < frames.len() ==> #[trigger] call_requires(project, (&frames[i].write,))
        &&& forall|i: int, reply: (u64, u64)| 0 <= i < frames.len()
            && #[trigger] call_ensures(project, (&frames[i].write,), reply) ==> reply == stamps[i]
    }

    pub(crate) type Relation<W, A> = spec_fn(W, A) -> bool;

    pub(crate) open spec fn compares<W, A, F: Fn(&W, &A) -> bool>(
        frames: Seq<Frame<W>>, waiters: Seq<A>, test: F, relation: Relation<W, A>,
    ) -> bool {
        &&& forall|i: int| 0 <= i < frames.len() && i < waiters.len() ==>
            #[trigger] call_requires(test, (&frames[i].write, &waiters[i]))
        &&& forall|i: int, b: bool| 0 <= i < frames.len() && i < waiters.len() &&
            #[trigger] call_ensures(test, (&frames[i].write, &waiters[i]), b) ==>
                b == relation(frames[i].write, waiters[i])
    }

    pub(crate) open spec fn contiguous(cut: Cut, stamps: Seq<(u64, u64)>) -> bool {
        &&& 0 < stamps.len() <= cut.through
        &&& forall|i: int| 0 <= i < stamps.len() ==> {
            &&& (#[trigger] stamps[i]).0 == cut.through - stamps.len() + 1 + i
            &&& stamps[i].1 == cut.epoch
        }
    }
}

impl<W> Acknowledged<W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.frame_values()))]
    pub(crate) fn frames(&self) -> &[Frame<W>] {
        &self.frames
    }

    /// A frame awaiting Apply still carries its receipt namespace and
    /// request. Pair every occurrence here, while both are available.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires compares(self.frame_values(), waiters@, test, relation@),
        ensures out == (self.frame_values().len() == waiters@.len() &&
            forall|i: int| 0 <= i < waiters@.len() ==>
                (relation@)((#[trigger] self.frame_values()[i]).write, waiters@[i])),
    ))]
    pub(crate) fn for_waiters<A, F: Fn(&W, &A) -> bool>(
        &self, waiters: &[A], test: F,
        #[cfg(verus_keep_ghost)] relation: Ghost<Relation<W, A>>,
    ) -> bool {
        let frames = self.frames();
        if frames.len() != waiters.len() { return false; }
        let mut i = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                frames@ == self.frame_values(),
                i <= frames@.len() == waiters@.len(),
                compares(frames@, waiters@, test, relation@),
                forall|j: int| 0 <= j < i ==> (relation@)((#[trigger] frames@[j]).write, waiters@[j]),
            decreases frames@.len() - i,
        ))]
        while i < frames.len() {
            let frame = &frames[i].write;
            let waiter = &waiters[i];
            let paired = test(frame, waiter);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(call_ensures(test, (frame, waiter), paired));
                assert((relation@)(*frame, *waiter) == paired);
            }
            if !paired { return false; }
            i += 1;
        }
        true
    }

    /// The open lower endpoint exists even for a group ending at u64::MAX.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out + self.frame_values().len() == self.cut_value().through,
        out < self.cut_value().through,
    ))]
    pub(crate) fn before(&self) -> u64 {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        self.cut.through - self.frames.len() as u64
    }

    /// The group this value acknowledges.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.group().0 + self.frame_values().len() == self.cut_value().through,
        out.group().0 < out.group().1,
        out.group().1 == self.cut_value().through, out.group().2 == self.cut_value().epoch,
    ))]
    pub(crate) fn settled(&self) -> Settled {
        Settled { before: self.before(), through: self.cut.through, epoch: self.cut.epoch }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.cut_value().epoch == epoch && self.cut_value().through == through
            && self.frame_values().len() == count),
    ))]
    pub(crate) fn confirms(&self, epoch: u64, through: u64, count: usize) -> bool {
        self.cut.epoch == epoch && self.cut.through == through && self.frames.len() == count
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 == self.cut_value(), out.1@ == self.frame_values(), out.2@ == self.tail_bytes(),
    ))]
    pub(crate) fn into_parts(self) -> (Cut, Vec<Frame<W>>, [u8; 32]) {
        (self.cut, self.frames, self.tail)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Settled {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.group().0))]
    pub(crate) fn before(&self) -> u64 { self.before }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.group().1))]
    pub(crate) fn through(&self) -> u64 { self.through }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.group().2))]
    pub(crate) fn epoch(&self) -> u64 { self.epoch }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*left == *right)))]
fn same_commit(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let same = *left == *right;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(*left =~= *right); } }
    same
}

/// Whether the frames are exactly the records the log settled, in order. The position and the epoch of a frame say
/// which entry was judged; only the commitment says that this entry's bytes are the ones the keepers hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(stamps): Ghost<Seq<(u64, u64)>>, Ghost(model): Ghost<spec_fn(R) -> (u64, [u8; 32])>
    requires
        projects(frames@, project, stamps),
        reads(records@, read, model),
    ensures out == same_records(frames@, stamps, records@, model),
))]
pub(crate) fn stored<W, R, Project: Fn(&W) -> (u64, u64), Read: Fn(&R) -> (u64, [u8; 32])>(
    frames: &[Frame<W>], records: &[R], project: Project, read: Read,
) -> bool {
    if frames.len() != records.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= frames@.len() == records@.len(),
            projects(frames@, project, stamps),
            reads(records@, read, model),
            forall|j: int| 0 <= j < i ==> model(#[trigger] records@[j]) == (stamps[j].0, frames@[j].commit),
        decreases frames@.len() - i,
    ))]
    while i < frames.len() {
        let frame = &frames[i];
        let record = &records[i];
        let (at, epoch) = project(&frame.write);
        let (stored_at, held) = read(record);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(project, (&frames@[i as int].write,), (at, epoch)));
            assert(stamps[i as int] == (at, epoch));
            assert(call_ensures(read, (&records@[i as int],), (stored_at, held)));
            assert(model(records@[i as int]) == (stored_at, held));
        }
        if at != stored_at || !same_commit(&frame.commit, &held) { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (next > 0 && next as int + offset as int == at as int && writer_epoch == entry_epoch),
))]
pub(crate) fn admits_entry(next: u64, offset: usize, at: u64, writer_epoch: u64, entry_epoch: u64) -> bool {
    next > 0 && next.checked_add(offset as u64) == Some(at) && writer_epoch == entry_epoch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(stamps): Ghost<Seq<(u64, u64)>>
    requires projects(frames@, project, stamps),
    ensures
        out.is_some() == (observed == cut.through && contiguous(cut, stamps)),
        out matches Some(accepted) ==> accepted.cut_value() == cut
            && accepted.frame_values() == frames@ && accepted.tail_bytes() == tail@,
))]
pub(crate) fn bind<W, Project: Fn(&W) -> (u64, u64)>(
    cut: Cut, observed: u64, frames: Vec<Frame<W>>, tail: [u8; 32], project: Project,
) -> Option<Acknowledged<W>> {
    if observed != cut.through || frames.is_empty() || frames.len() as u64 > cut.through {
        return None;
    }
    let first = cut.through - frames.len() as u64 + 1;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            projects(frames@, project, stamps),
            0 < frames@.len() <= cut.through,
            i <= frames@.len(),
            first == cut.through - frames@.len() + 1,
            observed == cut.through,
            forall|j: int| 0 <= j < i ==> (#[trigger] stamps[j]).0 == first + j && stamps[j].1 == cut.epoch,
        decreases frames.len() - i,
    ))]
    while i < frames.len() {
        let (at, epoch) = project(&frames[i].write);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(project, (&frames@[i as int].write,), (at, epoch)));
            assert(stamps[i as int] == (at, epoch));
        }
        if !admits_entry(first, i, at, cut.epoch, epoch) {
            return None;
        }
        i += 1;
    }
    Some(Acknowledged { cut, frames, tail })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cut.log_number == log_number && cut.epoch == epoch),
))]
pub(crate) fn belongs_to(cut: &Cut, log_number: u128, epoch: u64) -> bool {
    cut.log_number == log_number && cut.epoch == epoch
}

#[test]
fn acknowledgment_carries_the_exact_nonempty_frame_interval() {
    let cut = |through| Cut { log_number: 7, epoch: 5, through };
    let frame = |at, epoch| Frame::new((at, epoch), &[0, 1, 2], [81; 32], [71; 32]);
    let project = |write: &(u64, u64)| *write;
    let tail = [93; 32];
    assert!(bind(cut(11), 10, vec![frame(11, 5)], tail, project).is_none());
    assert!(bind(cut(11), 11, vec![], tail, project).is_none());
    assert!(bind(cut(1), 1, vec![frame(0, 5), frame(1, 5)], tail, project).is_none());
    assert!(bind(cut(11), 11, vec![frame(9, 5), frame(11, 5)], tail, project).is_none());
    assert!(bind(cut(11), 11, vec![frame(10, 4), frame(11, 5)], tail, project).is_none());
    assert!(!admits_entry(0, 0, 0, 5, 5));
    let end = u64::MAX;
    let frames = vec![frame(end - 1, 5), Frame::new((end, 5), &[], [82; 32], [72; 32])];
    let accepted = bind(cut(end), end, frames, tail, project).unwrap();
    assert_eq!(accepted.before(), end - 2);
    let settled = accepted.settled();
    assert_eq!((settled.before(), settled.through(), settled.epoch()), (end - 2, end, 5));
    assert!(accepted.confirms(5, end, 2));
    assert!(!accepted.confirms(5, end, 1));
    let (cut, frames, actual) = accepted.into_parts();
    assert!(belongs_to(&cut, 7, 5));
    assert!(!belongs_to(&cut, 8, 5));
    assert!(!belongs_to(&cut, 7, 6));
    assert_eq!(frames[0].write, (end - 1, 5));
    assert_eq!((frames[0].charge, frames[0].digest), (3, [81; 32]));
    assert_eq!((frames[1].charge, frames[1].digest), (1, [82; 32]));
    assert_eq!(actual, tail);
}

#[test]
fn an_acknowledgment_of_other_bytes_at_the_same_positions_is_not_this_groups() {
    let project = |write: &(u64, u64)| *write;
    let read = |record: &(u64, [u8; 32])| *record;
    let frames = [Frame::new((10, 5), &[1], [81; 32], [1; 32]), Frame::new((11, 5), &[2], [82; 32], [2; 32])];
    assert!(stored(&frames, &[(10, [1; 32]), (11, [2; 32])], project, read));
    assert!(!stored(&frames, &[(10, [9; 32]), (11, [2; 32])], project, read), "an interior entry was replaced");
    assert!(!stored(&frames, &[(10, [2; 32]), (11, [1; 32])], project, read), "two entries changed places");
    assert!(!stored(&frames, &[(11, [1; 32]), (12, [2; 32])], project, read), "the entries moved");
    assert!(!stored(&frames, &[(10, [1; 32])], project, read), "an entry is missing");
}
