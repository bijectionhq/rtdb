//! Acknowledgment binds a nonempty interval of sealed writes to its exact end.
//! The interior identity and stored-byte charge follow the write through Apply.
//! Only the last accepted record supplies the distinct read-back hash.
//! [`stored`] compares each frame with the record the log settled at its place, by position and plaintext commitment.
//! [`Settled`] is the permanent evidence of the group (`dev/architecture/evidence.md`).

#![allow(unexpected_cfgs)]

use rtdb_log::physical::Lsn;
use rtdb_log::segment_log::retained_charge;
use rtdb_storage_encoding::coord::{DatabaseId, WriterEpoch};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub struct Cut {
    pub database: DatabaseId,
    pub epoch: WriterEpoch,
    pub through: Lsn,
    /// What an entry's version is above its position, on the line this group was appended on.
    pub offset: i64,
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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub struct Acknowledged<W> {
    cut: Cut,
    frames: Vec<Frame<W>>,
    tail: [u8; 32],
}

/// A quorum acknowledged the group after `before` through `through` to the log of `database`, written at `epoch`. Only
/// [`Acknowledged::settled`] forms it. It stays true, also once a trim or a retirement took the group out of the log, so it may be copied, and it outlives the frames, which Apply consumes.
/// It carries the line the group was appended on, so a version of the group needs no other source to find its position.
/// It names no segment: the positions of a log go on over a roll, and one group can lie on both sides of it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Settled {
    database: DatabaseId,
    before: Lsn,
    through: Lsn,
    epoch: WriterEpoch,
    offset: i64,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Settled {
        pub(crate) closed spec fn owner(&self) -> DatabaseId { self.database }
        /// The position before the first entry.
        pub(crate) closed spec fn start(&self) -> Lsn { self.before }
        /// The last entry's position.
        pub(crate) closed spec fn end(&self) -> Lsn { self.through }
        pub(crate) closed spec fn tenure(&self) -> WriterEpoch { self.epoch }
        /// The entry at position `p` has version `p + line`.
        pub(crate) closed spec fn line(&self) -> i64 { self.offset }
    }

    /// The position a frame is appended at and the epoch its entry is written under.
    pub(crate) type Stamp = (Lsn, WriterEpoch);

    /// `read` returns the position and the plaintext commitment that `model` names for each record.
    pub(crate) open spec fn reads<R, Read: Fn(&R) -> (Lsn, [u8; 32])>(
        records: Seq<R>, read: Read, model: spec_fn(R) -> (Lsn, [u8; 32]),
    ) -> bool {
        &&& forall|i: int| 0 <= i < records.len() ==> #[trigger] call_requires(read, (&records[i],))
        &&& forall|i: int, reply: (Lsn, [u8; 32])| 0 <= i < records.len()
            && #[trigger] call_ensures(read, (&records[i],), reply) ==> reply == model(records[i])
    }

    /// Frame `i` is the record at place `i`: the same position and the same commitment.
    pub(crate) open spec fn same_records<W, R>(
        frames: Seq<Frame<W>>, stamps: Seq<Stamp>, records: Seq<R>, model: spec_fn(R) -> (Lsn, [u8; 32]),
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
            0 < self.frames@.len() <= self.cut.through.0
        }
    }

    pub(crate) open spec fn projects<W, Project: Fn(&W) -> (Lsn, WriterEpoch)>(
        frames: Seq<Frame<W>>, project: Project, stamps: Seq<Stamp>,
    ) -> bool {
        &&& frames.len() == stamps.len()
        &&& forall|i: int| 0 <= i < frames.len() ==> #[trigger] call_requires(project, (&frames[i].write,))
        &&& forall|i: int, reply: Stamp| 0 <= i < frames.len()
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

    pub(crate) open spec fn contiguous(cut: Cut, stamps: Seq<Stamp>) -> bool {
        &&& 0 < stamps.len() <= cut.through.0
        &&& forall|i: int| 0 <= i < stamps.len() ==> {
            &&& (#[trigger] stamps[i]).0.0 == cut.through.0 - stamps.len() + 1 + i
            &&& stamps[i].1 == cut.epoch
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<W> Acknowledged<W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.frame_values()))]
    pub(crate) fn frames(&self) -> &[Frame<W>] {
        &self.frames
    }

    /// A frame awaiting Apply still carries its receipt namespace and
    /// request. Pair every occurrence here, while both are available.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|i: int| 0 <= i < self.frame_values().len() && i < waiters@.len() ==>
                #[trigger] call_requires(test, (&self.frame_values()[i].write, &waiters@[i])),
        ensures
            forall|relation: Relation<W, A>| #[trigger] compares(self.frame_values(), waiters@, test, relation) ==>
                out == (self.frame_values().len() == waiters@.len() &&
                    forall|i: int| 0 <= i < waiters@.len() ==>
                        relation((#[trigger] self.frame_values()[i]).write, waiters@[i])),
    ))]
    pub(crate) fn for_waiters<A, F: Fn(&W, &A) -> bool>(
        &self, waiters: &[A], test: F,
    ) -> bool {
        let frames = self.frames();
        if frames.len() != waiters.len() { return false; }
        let mut i = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                frames@ == self.frame_values(),
                i <= frames@.len() == waiters@.len(),
                forall|j: int| 0 <= j < frames@.len() && j < waiters@.len() ==>
                    #[trigger] call_requires(test, (&frames@[j].write, &waiters@[j])),
                forall|relation: Relation<W, A>| #[trigger] compares(frames@, waiters@, test, relation) ==>
                    forall|j: int| 0 <= j < i ==> relation((#[trigger] frames@[j]).write, waiters@[j]),
            decreases frames@.len() - i,
        ))]
        while i < frames.len() {
            let frame = &frames[i].write;
            let waiter = &waiters[i];
            let paired = test(frame, waiter);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(call_ensures(test, (frame, waiter), paired));
                assert forall|relation: Relation<W, A>| #[trigger] compares(frames@, waiters@, test, relation) implies
                    relation(*frame, *waiter) == paired by {}
            }
            if !paired { return false; }
            i += 1;
        }
        true
    }

    /// The open lower endpoint exists even for a group ending at u64::MAX.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 + self.frame_values().len() == self.cut_value().through.0,
        out.0 < self.cut_value().through.0,
    ))]
    pub(crate) fn before(&self) -> Lsn {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(self); }
        Lsn(self.cut.through.0 - self.frames.len() as u64)
    }

    /// The group this value acknowledges.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.start().0 + self.frame_values().len() == self.cut_value().through.0,
        out.start().0 < out.end().0,
        out.end() == self.cut_value().through, out.tenure() == self.cut_value().epoch,
        out.owner() == self.cut_value().database, out.line() == self.cut_value().offset,
    ))]
    pub(crate) fn settled(&self) -> Settled {
        Settled {
            database: self.cut.database, before: self.before(), through: self.cut.through, epoch: self.cut.epoch,
            offset: self.cut.offset,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.cut_value().epoch == epoch && self.cut_value().through == through
            && self.frame_values().len() == count),
    ))]
    pub(crate) fn confirms(&self, epoch: WriterEpoch, through: Lsn, count: usize) -> bool {
        self.cut.epoch.0 == epoch.0 && self.cut.through.0 == through.0 && self.frames.len() == count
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
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.start()))]
    pub(crate) fn before(&self) -> Lsn { self.before }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.end()))]
    pub(crate) fn through(&self) -> Lsn { self.through }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.tenure()))]
    pub(crate) fn epoch(&self) -> WriterEpoch { self.epoch }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.owner()))]
    pub(crate) fn database(&self) -> DatabaseId { self.database }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.line()))]
    pub(crate) fn offset(&self) -> i64 { self.offset }

    /// Whether both name one group of one database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self == *other)))]
    pub(crate) fn same(&self, other: &Self) -> bool {
        self.database.same(other.database) && self.before.0 == other.before.0 && self.through.0 == other.through.0
            && self.epoch.0 == other.epoch.0 && self.offset == other.offset
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*left == *right)))]
fn same_commit(left: &[u8; 32], right: &[u8; 32]) -> bool {
    let same = *left == *right;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(*left =~= *right); } }
    same
}

#[cfg(verus_keep_ghost)]
verus! {
    pub type RecordReader<R> = spec_fn(R) -> (Lsn, [u8; 32]);
}

/// Whether the frames are exactly the records the log settled, in order. The position and the epoch of a frame say
/// which entry was judged; only the commitment says that this entry's bytes are the ones the keepers hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(stamps): Ghost<Seq<Stamp>>
    requires
        projects(frames@, project, stamps),
        forall|i: int| 0 <= i < records@.len() ==> #[trigger] call_requires(read, (&records@[i],)),
    ensures
        forall|model: RecordReader<R>| #[trigger] reads(records@, read, model) ==>
            out == same_records(frames@, stamps, records@, model),
))]
pub(crate) fn stored<W, R, Project: Fn(&W) -> (Lsn, WriterEpoch), Read: Fn(&R) -> (Lsn, [u8; 32])>(
    frames: &[Frame<W>], records: &[R], project: Project, read: Read,
) -> bool {
    if frames.len() != records.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= frames@.len() == records@.len(),
            projects(frames@, project, stamps),
            forall|j: int| 0 <= j < records@.len() ==> #[trigger] call_requires(read, (&records@[j],)),
            forall|model: RecordReader<R>| #[trigger] reads(records@, read, model) ==>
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
            assert forall|model: RecordReader<R>| #[trigger] reads(records@, read, model) implies
                model(records@[i as int]) == (stored_at, held) by {}
        }
        if at.0 != stored_at.0 || !same_commit(&frame.commit, &held) { return false; }
        i += 1;
    }
    true
}

/// Whether the entry at `at` is the one `offset` places after `next`, written under the writer's own epoch. The types keep
/// a position out of the place of an epoch. They do not order the two positions or the two epochs.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (next.0 > 0 && next.0 as int + offset as int == at.0 as int && writer == entry),
))]
pub(crate) fn admits_entry(next: Lsn, offset: usize, at: Lsn, writer: WriterEpoch, entry: WriterEpoch) -> bool {
    next.0 > 0 && next.0.checked_add(offset as u64) == Some(at.0) && writer.0 == entry.0
}

/// Whether the log acknowledged and the writer applied everything it decided, so that its next position directly follows
/// `head`. A record appended on its own, outside the group in flight, holds the position an append then admits
/// ([`admits_entry`]) only while this holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (in_flight == 0 && acknowledged.0 == head.0 && head.0 as int + 1 == next.0 as int),
))]
pub(crate) fn settled(head: Lsn, acknowledged: Lsn, next: Lsn, in_flight: usize) -> bool {
    in_flight == 0 && acknowledged.0 == head.0 && head.0.checked_add(1) == Some(next.0)
}

/// Whether the writer takes a new group. While a family erase waits for its resolution, only a settled writer does:
/// nothing then takes a position behind the writes in flight, so once they landed the resolution takes the next one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!resolution_owed || settled)))]
pub(crate) fn takes_group(resolution_owed: bool, settled: bool) -> bool {
    !resolution_owed || settled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(stamps): Ghost<Seq<Stamp>>
    requires projects(frames@, project, stamps),
    ensures
        out.is_some() == (observed == cut.through && contiguous(cut, stamps)),
        out matches Some(accepted) ==> accepted.cut_value() == cut
            && accepted.frame_values() == frames@ && accepted.tail_bytes() == tail@,
))]
pub(crate) fn bind<W, Project: Fn(&W) -> (Lsn, WriterEpoch)>(
    cut: Cut, observed: Lsn, frames: Vec<Frame<W>>, tail: [u8; 32], project: Project,
) -> Option<Acknowledged<W>> {
    if observed.0 != cut.through.0 || frames.is_empty() || frames.len() as u64 > cut.through.0 {
        return None;
    }
    let first = Lsn(cut.through.0 - frames.len() as u64 + 1);
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            projects(frames@, project, stamps),
            0 < frames@.len() <= cut.through.0,
            i <= frames@.len(),
            first.0 == cut.through.0 - frames@.len() + 1,
            observed == cut.through,
            forall|j: int| 0 <= j < i ==> (#[trigger] stamps[j]).0.0 == first.0 + j && stamps[j].1 == cut.epoch,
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
    ensures out == (cut.database == database && cut.epoch == epoch),
))]
pub(crate) fn belongs_to(cut: &Cut, database: DatabaseId, epoch: WriterEpoch) -> bool {
    cut.database.same(database) && cut.epoch.0 == epoch.0
}

#[test]
fn acknowledgment_carries_the_exact_nonempty_frame_interval() {
    let (own, other) = (DatabaseId([7; 16]), DatabaseId([8; 16]));
    let cut = |through| Cut { database: own, epoch: WriterEpoch(5), through: Lsn(through), offset: 3 };
    let frame = |at, epoch| Frame::new((Lsn(at), WriterEpoch(epoch)), &[0, 1, 2], [81; 32], [71; 32]);
    let project = |write: &(Lsn, WriterEpoch)| *write;
    let tail = [93; 32];
    assert!(bind(cut(11), Lsn(10), vec![frame(11, 5)], tail, project).is_none());
    assert!(bind(cut(11), Lsn(11), vec![], tail, project).is_none());
    assert!(bind(cut(1), Lsn(1), vec![frame(0, 5), frame(1, 5)], tail, project).is_none());
    assert!(bind(cut(11), Lsn(11), vec![frame(9, 5), frame(11, 5)], tail, project).is_none());
    assert!(bind(cut(11), Lsn(11), vec![frame(10, 4), frame(11, 5)], tail, project).is_none());
    assert!(!admits_entry(Lsn(0), 0, Lsn(0), WriterEpoch(5), WriterEpoch(5)));
    let end = u64::MAX;
    let frames = vec![frame(end - 1, 5), Frame::new((Lsn(end), WriterEpoch(5)), &[], [82; 32], [72; 32])];
    let accepted = bind(cut(end), Lsn(end), frames, tail, project).unwrap();
    assert_eq!(accepted.before(), Lsn(end - 2));
    let settled = accepted.settled();
    assert_eq!((settled.before(), settled.through(), settled.epoch()), (Lsn(end - 2), Lsn(end), WriterEpoch(5)));
    assert_eq!((settled.database(), settled.offset()), (own, 3));
    assert!(settled.same(&accepted.settled()));
    assert!(accepted.confirms(WriterEpoch(5), Lsn(end), 2));
    assert!(!accepted.confirms(WriterEpoch(5), Lsn(end), 1));
    let (cut, frames, actual) = accepted.into_parts();
    assert!(belongs_to(&cut, own, WriterEpoch(5)));
    assert!(!belongs_to(&cut, other, WriterEpoch(5)));
    assert!(!belongs_to(&cut, own, WriterEpoch(6)));
    assert_eq!(frames[0].write, (Lsn(end - 1), WriterEpoch(5)));
    assert_eq!((frames[0].charge, frames[0].digest), (3, [81; 32]));
    assert_eq!((frames[1].charge, frames[1].digest), (1, [82; 32]));
    assert_eq!(actual, tail);
    let moved = bind(Cut { database: own, epoch: cut.epoch, through: cut.through, offset: 4 }, Lsn(end), vec![frame(end, 5)], tail, project);
    assert!(!settled.same(&moved.unwrap().settled()), "the same positions on another line");
    let foreign = bind(Cut { database: other, ..cut }, Lsn(end), frames, tail, project).unwrap();
    assert!(!settled.same(&foreign.settled()), "another database's group at the same positions and epoch");
}

#[test]
fn an_acknowledgment_of_other_bytes_at_the_same_positions_is_not_this_groups() {
    let project = |write: &(Lsn, WriterEpoch)| *write;
    let read = |record: &(u64, [u8; 32])| (Lsn(record.0), record.1);
    let frame = |at, digest, commit| Frame::new((Lsn(at), WriterEpoch(5)), &[1], [digest; 32], [commit; 32]);
    let frames = [frame(10, 81, 1), frame(11, 82, 2)];
    assert!(stored(&frames, &[(10, [1; 32]), (11, [2; 32])], project, read));
    assert!(!stored(&frames, &[(10, [9; 32]), (11, [2; 32])], project, read), "an interior entry was replaced");
    assert!(!stored(&frames, &[(10, [2; 32]), (11, [1; 32])], project, read), "two entries changed places");
    assert!(!stored(&frames, &[(11, [1; 32]), (12, [2; 32])], project, read), "the entries moved");
    assert!(!stored(&frames, &[(10, [1; 32])], project, read), "an entry is missing");
}
