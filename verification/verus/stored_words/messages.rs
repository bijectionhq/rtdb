//! The declarations that `words.rs` reads: the things that a stored word names, and the messages that carry it.
//!
//! `words.rs` names every variant and every field of them, so it compiles against these declarations and the shipped ones
//! only while both have the same. prost makes the shipped messages from `outcome.proto`. The numbers of the words are those
//! of that file. No proof rests on which number a word has, only on that no two words of one kind have the same.

use vstd::prelude::*;

verus! {

/// The bytes of a key. The shipped type shares them between its readers.
pub struct Bytes(Vec<u8>);

impl View for Bytes {
    type V = Seq<u8>;

    closed spec fn view(&self) -> Seq<u8> { self.0@ }
}

impl Bytes {
    pub fn from(held: Vec<u8>) -> (out: Self) ensures out@ == held@ { Bytes(held) }

    pub fn to_vec(&self) -> (out: Vec<u8>)
        ensures out@ == self@,
    {
        let mut out: Vec<u8> = Vec::with_capacity(self.0.len());
        out.extend_from_slice(self.0.as_slice());
        assert(out@ =~= self@);
        out
    }
}

/// An id, which is its 16 bytes.
#[derive(Clone, Copy)]
pub struct Uuid(pub [u8; 16]);

impl Uuid {
    pub open spec fn text(self) -> Seq<u8> { self.0@ }

    pub fn as_bytes(&self) -> (out: &[u8; 16]) ensures out@ == self.text() { &self.0 }

    pub fn from_bytes(bytes: [u8; 16]) -> (out: Self) ensures out.text() == bytes@ { Uuid(bytes) }
}

}

pub mod row_deadline {
    use super::Uuid;

    #[derive(Clone, Copy)]
    pub struct Armed { pub at_micros: i64, pub event_id: Uuid }
    #[derive(Clone, Copy)]
    pub enum Edit<Offset> {
        Set { at_micros: i64 },
        Move { event_id: Uuid, at_micros: i64 },
        Cancel { event_id: Uuid },
        SetAtCommit { plus_micros: Offset },
        MoveAtCommit { event_id: Uuid, plus_micros: Offset },
        SetMinimum { at_micros: i64, plus_micros: Offset },
    }
}

pub mod filter {
    use super::model::ValidTime;

    pub enum Column { Id, Units, ValidFrom, ValidTo, Expires, Field(String) }
    #[derive(Clone, Copy)]
    pub enum Compare { Eq, Ne, Lt, Le, Gt, Ge }
    #[derive(Clone, Copy)]
    pub enum KeysetSide { After, Through }
    #[derive(Clone, Copy)]
    pub enum ValidSelect { All, At(i64), Overlaps(ValidTime), Present(i64) }
}

pub mod model {
    pub struct TableName { pub schema: String, pub name: String }
    #[derive(Clone, Copy)]
    pub struct ValidTime { pub from: i64, pub to: Option<i64> }
    #[derive(Clone, Copy)]
    pub enum OnExpire { Drop, Fold }
}

pub mod submit {
    use crate::timestamp::Timestamp;
    use super::{Bytes, id::TableRef, row_deadline::{Armed, Edit}};

    #[derive(Clone, Copy)]
    pub enum Instant { At(i64), CommitTime { plus_micros: i64 } }
    #[derive(Clone, Copy)]
    pub enum HistoryWindow { NotBefore(Timestamp), Before(Timestamp), Between { not_before: Timestamp, before: Timestamp } }
    #[derive(Clone, Copy)]
    pub enum DeadlineMinimumArm { Absolute, CommitRelative }
    #[derive(Clone, Copy)]
    pub struct VersionAt { pub system_from: Timestamp, pub version: u64, pub ordinal: u64 }
    pub struct Key { pub table: TableRef, pub bytes: Bytes }
    pub struct RowDeadlineAddress { pub key: Key, pub role: String }
    pub struct RowDeadlineEdit { pub address: RowDeadlineAddress, pub edit: Edit<i64> }
    pub struct RowDeadlineEdited {
        pub mutation_ordinal: u32,
        pub address: RowDeadlineAddress,
        pub armed: Option<Armed>,
        pub minimum_arm: Option<DeadlineMinimumArm>,
    }
    pub struct RowDeadlineCancelled { pub mutation_ordinal: u32, pub address: RowDeadlineAddress, pub armed: Armed }
    pub struct CancelledDeadline { pub address: RowDeadlineAddress, pub armed: Armed }
}

pub mod changes {
    #[derive(Clone, Copy)]
    pub enum LossReason { BelowFloor, Inherited, Unsigned, Erased }
}

pub mod total {
    #[derive(Clone, Copy)]
    pub enum Overflow { Refuse, Clamp }
}

pub mod id {
    pub struct TableRef { pub schema: String, pub table: String }
    pub enum PlacementClass { Home, PlaceBy { column: String }, Group { name: String, column: String } }
}

pub mod logical {
    #[derive(Clone, Copy)]
    pub enum TimeUnit { Second, Millisecond, Microsecond, Nanosecond }
}

/// `rtdb.tx`.
pub mod proto {
    #[derive(Clone, Copy)]
    pub struct Empty {}
    pub struct TypedTable { pub schema: Option<String>, pub name: Option<String> }
    pub struct TableRef { pub schema: Option<String>, pub table: Option<String> }
    pub struct VersionAt { pub system_from: Option<i64>, pub ordinal: Option<u64>, pub version: Option<u64> }
    pub struct TypedColumn { pub kind: Option<typed_column::Kind> }
    pub mod typed_column {
        use super::Empty;
        pub enum Kind { Id(Empty), Units(Empty), ValidFrom(Empty), ValidTo(Empty), Expires(Empty), Field(String) }
    }
    #[derive(Clone, Copy)]
    #[repr(i32)]
    pub enum CompareOp { Unspecified = 0, Eq = 1, Ne = 2, Lt = 3, Le = 4, Gt = 5, Ge = 6 }
    #[derive(Clone, Copy)]
    #[repr(i32)]
    pub enum KeysetSide { Unspecified = 0, After = 1, Through = 2 }
    #[derive(Clone, Copy)]
    #[repr(i32)]
    pub enum Overflow { Unspecified = 0, Refuse = 1, Clamp = 2 }
    #[derive(Clone, Copy)]
    #[repr(i32)]
    pub enum Branch { Unspecified = 0, Primary = 1, Alternative = 2 }
    #[derive(Clone, Copy)]
    #[repr(i32)]
    pub enum TimeUnit { Unspecified = 0, Second = 1, Millisecond = 2, Microsecond = 3, Nanosecond = 4 }
    pub mod typed_index_def {
        pub mod total {
            #[derive(Clone, Copy)]
            #[repr(i32)]
            pub enum OnExpire { Drop = 0, Fold = 1 }
        }
    }
    pub mod row_deadline_edited {
        #[derive(Clone, Copy)]
        #[repr(i32)]
        pub enum MinimumArm { Unspecified = 0, Absolute = 1, CommitRelative = 2 }
    }
    pub struct RowDeadlineAddress { pub table: Option<TableRef>, pub key: Option<Vec<u8>>, pub role: Option<String> }
    pub struct ArmedDeadline { pub at_micros: Option<i64>, pub event_id: Option<Vec<u8>> }
    pub struct RowDeadlineEdited {
        pub mutation_ordinal: Option<u32>,
        pub address: Option<RowDeadlineAddress>,
        pub armed: Option<ArmedDeadline>,
        pub minimum_arm: Option<i32>,
    }
    pub struct RowDeadlineCancelled {
        pub mutation_ordinal: Option<u32>,
        pub address: Option<RowDeadlineAddress>,
        pub armed: Option<ArmedDeadline>,
    }
    pub struct CancelledDeadline { pub address: Option<RowDeadlineAddress>, pub armed: Option<ArmedDeadline> }
    pub struct RowDeadlineEdit { pub address: Option<RowDeadlineAddress>, pub edit: Option<DeadlineEdit> }
    pub struct DeadlineEdit { pub kind: Option<deadline_edit::Kind> }
    pub mod deadline_edit {
        pub struct Move { pub event_id: Option<Vec<u8>>, pub at_micros: Option<i64> }
        pub struct MoveAtCommit { pub event_id: Option<Vec<u8>>, pub commit_time_plus_micros: Option<i64> }
        #[derive(Clone, Copy)]
        pub struct SetMinimum { pub at_micros: Option<i64>, pub commit_time_plus_micros: Option<i64> }
        pub enum Kind {
            SetAtMicros(i64),
            Move(Move),
            Cancel(Vec<u8>),
            SetAtCommitTimePlusMicros(i64),
            MoveAtCommit(MoveAtCommit),
            SetMinimum(SetMinimum),
        }
    }
    pub mod reaction_edit {
        pub mod lost_history {
            #[derive(Clone, Copy)]
            #[repr(i32)]
            pub enum Reason { Unspecified = 0, BelowFloor = 1, Inherited = 2, Unsigned = 3, Erased = 4 }
        }
    }
    pub struct Instant { pub kind: Option<instant::Kind> }
    pub mod instant {
        #[derive(Clone, Copy)]
        pub enum Kind { At(i64), CommitTimePlusMicros(i64) }
    }
    pub struct HistoryWindow { pub kind: Option<history_window::Kind> }
    pub mod history_window {
        #[derive(Clone, Copy)]
        pub struct Between { pub not_before: Option<i64>, pub before: Option<i64> }
        #[derive(Clone, Copy)]
        pub enum Kind { NotBefore(i64), Before(i64), Between(Between) }
    }
    /// Carried whole. `kept_fields.rs` takes it apart, in the area `told`.
    pub struct TypedValidTime { pub from: Option<i64> }
    pub struct ValidSelect { pub kind: Option<valid_select::Kind> }
    pub mod valid_select {
        use super::{Empty, TypedValidTime};
        pub enum Kind { All(Empty), At(i64), Overlaps(TypedValidTime), Present(i64) }
    }
    pub struct PlacementGroup { pub name: Option<String>, pub column: Option<String> }
    pub struct PlacementClass { pub kind: Option<placement_class::Kind> }
    pub mod placement_class {
        use super::{Empty, PlacementGroup};
        pub enum Kind { Home(Empty), PlaceBy(String), Group(PlacementGroup) }
    }
}
