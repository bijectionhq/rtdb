//! The permanent register of one physical name. The provider owns the
//! compare-and-swap. This module selects the state to install.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8::encode_utf8};
use rtdb_value::varint;

pub(super) enum RecoveryTarget {
    Local,
    Bucket(String),
}

pub(super) enum Admission {
    Open { revision: u64, sends: u64, target: RecoveryTarget },
    Closed { target: RecoveryTarget },
    Settled,
}

#[derive(Clone, Copy)]
pub(super) enum Change<'a> { Admit, Send, Answer, Ship(&'a str) }

pub(super) enum Request { Retire, Resume }

pub(super) enum Payment<T> {
    Missing,
    Held,
    Skip,
    Verify,
    Erase(RecoveryTarget, T),
}

/// What a send without an answer can still do once the name is closed. The provider may store its bytes at any later time.
#[derive(Clone, Copy)]
pub(super) enum LateSend {
    /// A reader would take the bytes, so only an answer to the send permits the close.
    Readable,
    /// No reader takes the bytes. Either the caller destroys every key that they are sealed under before it gives up the
    /// claims that name the sends, or each reader of the family asks for the name after it read the object.
    Unreadable,
}

pub(super) enum Closing<T> {
    AlreadyClosed,
    Pending,
    Compare(T, Vec<u8>),
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn fits_bucket(bytes: Seq<u8>) -> bool {
        bytes.len() <= u64::MAX &&
        bytes.len() + 20 + varint::bytes(bytes.len() as u64).len() <= isize::MAX
    }

    pub(super) open spec fn counter_budget(revision: u64, sends: u64, remote: bool) -> bool {
        sends <= revision && revision as int + sends <= u64::MAX &&
        (remote ==> sends < revision)
    }

    impl RecoveryTarget {
        pub(super) open spec fn installed(&self) -> bool {
            match *self {
                Self::Local => true,
                Self::Bucket(name) => name@.len() > 0 && fits_bucket(encode_utf8(name@)),
            }
        }
    }

    impl Admission {
        pub(super) open spec fn prior<T>(sample: Option<(Self, T)>) -> Self {
            match sample {
                None => Self::Open { revision: 0, sends: 0, target: RecoveryTarget::Local },
                Some((state, _)) => state,
            }
        }

        pub(super) open spec fn guard<T>(sample: Option<(Self, T)>) -> Option<T> {
            match sample { None => None, Some((_, tag)) => Some(tag) }
        }

        pub(super) open spec fn replacement(&self, change: Change<'_>, bytes: Seq<u8>) -> bool {
            exists|next: Self| next.valid() && self.applied(change, next) &&
                #[trigger] next.record().wire() == bytes
        }

        pub(super) open spec fn valid(&self) -> bool {
            match *self {
                Self::Open { revision, sends, target } =>
                    target.installed() && counter_budget(revision, sends, target is Bucket),
                Self::Closed { target } => target.installed(),
                Self::Settled => true,
            }
        }

        // Every definite answer has one reserved revision. A new send
        // needs a revision now and another for its possible answer.
        pub(super) open spec fn permits(&self, change: Change<'_>) -> bool {
            match *self {
                Self::Open { revision, sends, target } => {
                    let spent = revision as int + sends;
                    match change {
                        Change::Admit => spent < u64::MAX,
                        Change::Send => spent + 2 <= u64::MAX,
                        Change::Answer => sends > 0,
                        Change::Ship(bucket) => spent < u64::MAX && bucket@.len() > 0 && fits_bucket(encode_utf8(bucket@)) &&
                            match target {
                                RecoveryTarget::Local => true,
                                RecoveryTarget::Bucket(name) => name@ == bucket@,
                            },
                    }
                },
                _ => false,
            }
        }

        pub(super) open spec fn applied(&self, change: Change<'_>, out: Self) -> bool {
            match (*self, out) {
                (Self::Open { revision, sends, target },
                 Self::Open { revision: r, sends: n, target: t }) =>
                    r as int == revision as int + 1 &&
                    match change {
                        Change::Admit => n == sends && t == target,
                        Change::Send => n as int == sends as int + 1 && t == target,
                        Change::Answer => n as int + 1 == sends && t == target,
                        Change::Ship(bucket) => n == sends &&
                            (t matches RecoveryTarget::Bucket(name) && name@ == bucket@),
                    },
                _ => false,
            }
        }
    }
}

/// Reserve room for the tag, the bucket length and every future counter
/// pair, including a ten-byte revision and a nine-byte debt.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (name@.len() > 0 && fits_bucket(encode_utf8(name@))),
))]
pub(super) fn destination(name: &str) -> bool {
    let n = name.as_bytes().len();
    !name.is_empty() && n <= isize::MAX as usize - (20 + varint::encoded_len(n as u64))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Admission {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (Self::Open { revision: 0, sends: 0, target: RecoveryTarget::Local }), out.valid(),
    ))]
    pub(super) fn initial() -> Self {
        Self::Open { revision: 0, sends: 0, target: RecoveryTarget::Local }
    }

    /// Check the persisted counter budget and the target's provenance
    /// before the record can authorize any operation.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.valid(),))]
    pub(super) fn well_formed(&self) -> bool {
        match self {
            Self::Open { revision, sends, target } => {
                if sends > revision || *sends > u64::MAX - *revision { return false; }
                match target {
                    RecoveryTarget::Local => true,
                    RecoveryTarget::Bucket(name) => sends < revision && destination(name),
                }
            }
            Self::Closed { target: RecoveryTarget::Bucket(name) } => destination(name),
            Self::Closed { target: RecoveryTarget::Local } | Self::Settled => true,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (*self matches Self::Open { sends, .. } && sends > 0),
    ))]
    pub(super) fn pending(&self) -> bool {
        matches!(self, Self::Open { sends, .. } if *sends != 0)
    }

    /// A refusal permits choosing another name only for a terminal record.
    /// Missing records and exhausted open counters are distinct cases.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == !(Self::prior(*sample) is Open),
    ))]
    pub(super) fn retired<T>(sample: &Option<(Self, T)>) -> bool {
        matches!(sample, Some((Self::Closed { .. } | Self::Settled, _)))
    }

    /// A scan resumes only an unpaid close. An explicit retirement also
    /// owes a fresh absence check after a payment whose reply was lost.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Missing) == (request is Resume && sample.is_none()),
            (out is Held) == (request is Retire && Self::prior(sample) is Open),
            (out is Skip) == (request is Resume && sample.is_some() && !(Self::prior(sample) is Closed)),
            (out is Verify) == (request is Retire && Self::prior(sample) is Settled),
            (out is Erase) == (Self::prior(sample) is Closed),
            out matches Payment::Erase(target, token) ==>
                sample == Some((Self::Closed { target }, token)),
    ))]
    pub(super) fn payment<T>(sample: Option<(Self, T)>, request: Request) -> Payment<T> {
        match sample {
            Some((Self::Closed { target }, tag)) => Payment::Erase(target, tag),
            Some((Self::Open { .. }, _)) => match request {
                Request::Retire => Payment::Held,
                Request::Resume => Payment::Skip,
            },
            Some((Self::Settled, _)) => match request {
                Request::Retire => Payment::Verify,
                Request::Resume => Payment::Skip,
            },
            None => match request {
                Request::Retire => Payment::Held,
                Request::Resume => Payment::Missing,
            },
        }
    }

    /// Hand back exactly the comparison tag of the inspected record.
    /// No later read can refresh the tag after a reachability probe.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures
            out.is_some(),
            match self {
                Self::Open { sends, target, .. } =>
                    if sends == 0 || late is Unreadable {
                        out matches Some(Closing::Compare(t, raw)) &&
                            t == tag && raw@ == (Self::Closed { target }).record().wire()
                    } else { out == Some(Closing::Pending) },
                _ => out == Some(Closing::AlreadyClosed),
            },
    ))]
    pub(super) fn closing<T>(self, tag: T, late: LateSend) -> Option<Closing<T>> {
        Some(match self {
            Self::Closed { .. } | Self::Settled => Closing::AlreadyClosed,
            Self::Open { sends, target, .. } => {
                if sends == 0 || matches!(late, LateSend::Unreadable) {
                    Closing::Compare(tag, Self::Closed { target }.payload()?)
                } else {
                    Closing::Pending
                }
            }
        })
    }

    /// Missing records use create-only. Every other edit compares the
    /// exact tag returned together with the old bytes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires Self::prior(sample).valid(),
        ensures
            out.is_some() == Self::prior(sample).permits(change),
            out matches Some((guard, raw)) ==> guard == Self::guard(sample) &&
                Self::prior(sample).replacement(change, raw@),
    ))]
    pub(super) fn edit<T>(sample: Option<(Self, T)>, change: Change<'_>) -> Option<(Option<T>, Vec<u8>)> {
        let (current, tag) = match sample {
            None => (Self::initial(), None),
            Some((state, tag)) => (state, Some(tag)),
        };
        let next = current.changed(change)?;
        let bytes = next.payload()?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(next.valid() && current.applied(change, next) && next.record().wire() == bytes@); }
        Some((tag, bytes))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.valid(),
        ensures
            out.is_some() == self.permits(change),
            out matches Some(next) ==> next.valid() && self.applied(change, next),
    ))]
    pub(super) fn changed(self, change: Change<'_>) -> Option<Self> {
        let Self::Open { revision, sends, target } = self else { return None };
        let revision = revision.checked_add(1)?;
        let (sends, target) = match change {
            Change::Admit => (sends, target),
            Change::Send => (sends.checked_add(1)?, target),
            Change::Answer => (sends.checked_sub(1)?, target),
            Change::Ship(bucket) => {
                if !destination(bucket) { return None; }
                match target {
                    RecoveryTarget::Local => (sends, RecoveryTarget::Bucket(bucket.to_owned())),
                    RecoveryTarget::Bucket(name) if name.as_str() == bucket => (sends, RecoveryTarget::Bucket(name)),
                    RecoveryTarget::Bucket(_) => return None,
                }
            }
        };
        if sends > u64::MAX - revision { return None; }
        Some(Self::Open { revision, sends, target })
    }
}
