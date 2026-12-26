//! Canonical receipt answer writer. Applied and refused adapter bodies
//! and cancelled deadlines retain their own codecs. This owner writes
//! every surrounding field directly into the reserved receipt buffer.

#![allow(unexpected_cfgs)]

use super::answer::{Adapter, Decision};
use super::failed_guards::Packed;
use super::recorded;
use rtdb_value::{submessage, varint};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use {super::answer, vstd::prelude::*};

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
spec fn framed(n: int) -> int {
    1 + varint::bytes(n as u64).len() + n
}

impl<'a> Decision<Vec<u8>, Packed<'a>> {
    pub(super) open spec fn value(self) -> Decision<Seq<u8>, Seq<usize>> {
        match self {
            Decision::Then => Decision::Then,
            Decision::Otherwise { failed } => Decision::Otherwise { failed: failed.indices() },
            Decision::Refused { error: (code, details) } => Decision::Refused { error: (code, details@) },
        }
    }

    pub(super) open spec fn measured(self) -> bool {
        self matches Decision::Otherwise { failed: p } ==> p.admitted()
    }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.is_some() == (framed(len as int) <= usize::MAX),
    out matches Some(n) ==> n == framed(len as int),
))]
fn size(len: usize) -> Option<usize> {
    len.checked_add(1 + varint::encoded_len(len as u64))
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
    final(out)@ == old(out)@ + (seq![tag] + varint::bytes(len as u64)),
))]
fn header(out: &mut Vec<u8>, tag: u8, len: usize) {
    out.push(tag);
    varint::append(out, len as u64);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(out@ =~= old(out)@ + (seq![tag] + varint::bytes(len as u64))); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.is_some() == (recorded::number(8, code as u64).len() + framed(len as int) <= usize::MAX),
    out matches Some(n) ==> n == recorded::number(8, code as u64).len() + framed(len as int),
))]
fn refusal_size(code: i32, len: usize) -> Option<usize> {
    let code_size = 1 + varint::encoded_len(code as u64);
    code_size.checked_add(size(len)?)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ok =>
    requires answer::decision_bytes(Decision::Refused { error: (code, details@) }).len() <= usize::MAX,
    ensures
        ok.is_some(),
        final(out)@ == old(out)@ + answer::decision_bytes(Decision::Refused { error: (code, details@) }),
))]
fn append_refusal(out: &mut Vec<u8>, code: i32, details: &[u8]) -> Option<()> {
    header(out, 34, refusal_size(code, details.len())?);
    out.push(8);
    varint::append(out, code as u64);
    submessage::append(out, 18, details);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(out@ =~= old(out)@ + answer::decision_bytes(Decision::Refused { error: (code, details@) }));
    }
    Some(())
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<'a> Decision<Vec<u8>, Packed<'a>> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires self.measured(),
        ensures
            out.is_some() == (answer::declared(self.value()) &&
                answer::decision_bytes(self.value()).len() <= usize::MAX),
            out matches Some(n) ==> n == answer::decision_bytes(self.value()).len(),
    ))]
    fn decision_size(&self) -> Option<usize> {
        match self {
            Self::Then => Some(2),
            Self::Otherwise { failed } => size(size(failed.len())?),
            Self::Refused { error: (code, details) } => {
                if *code <= 0 { return None; }
                size(refusal_size(*code, details.len())?)
            }
        }
    }

    /// The outer field contains one branch. The packed guard ordinals
    /// and the refusal details then have their own length delimiters.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ok =>
        requires
            self.measured(), answer::declared(self.value()),
            answer::decision_bytes(self.value()).len() <= usize::MAX,
        ensures
            ok.is_some(),
            final(out)@ == old(out)@ + submessage::bytes(34, answer::decision_bytes(self.value())),
    ))]
    fn append_decision(&self, out: &mut Vec<u8>) -> Option<()> {
        header(out, 34, self.decision_size()?);
        match self {
            Self::Then => header(out, 10, 0),
            Self::Otherwise { failed } => {
                header(out, 18, size(failed.len())?);
                header(out, 10, failed.len());
                failed.append(out);
            }
            Self::Refused { error: (code, details) } => append_refusal(out, *code, details.as_slice())?,
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(out@ =~= old(out)@ + submessage::bytes(34, answer::decision_bytes(self.value()))); }
        Some(())
    }
}

// The native interpreter supplies generated message codecs for the three
// leaves. The proofs below quantify over their exact byte images.
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub(super) trait Image {}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl Image for Vec<u8> {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) trait Image {
    spec fn contents(&self) -> Seq<u8>;
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(super) trait Nested: Image {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.contents().len(),))]
    fn length(&self) -> usize;

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        requires old(out)@.len() + self.contents().len() <= isize::MAX,
        ensures final(out)@ == old(out)@ + self.contents(),
    ))]
    fn emit(&self, out: &mut Vec<u8>);
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
impl Image for Vec<u8> {
    open spec fn contents(&self) -> Seq<u8> { self@ }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Nested for Vec<u8> {
    fn length(&self) -> usize { self.len() }
    fn emit(&self, out: &mut Vec<u8>) { out.extend_from_slice(self.as_slice()); }
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) open spec fn attached<A: Nested, R: Nested>(a: Option<Adapter<A, R>>) -> Option<Adapter<Seq<u8>>> {
    match a {
        None => None,
        Some(Adapter::Applied(body)) => Some(Adapter::Applied(body.contents())),
        Some(Adapter::Refused(body)) => Some(Adapter::Refused(body.contents())),
    }
}

pub(super) open spec fn images<C: Nested>(rows: Seq<C>) -> Seq<Seq<u8>> {
    rows.map_values(|c: C| c.contents())
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.is_some() == (answer::carried(attached(*adapter)).len() <= usize::MAX),
    out matches Some(n) ==> n == answer::carried(attached(*adapter)).len(),
))]
fn adapter_size<A: Nested, R: Nested>(adapter: &Option<Adapter<A, R>>) -> Option<usize> {
    let n = match adapter {
        Some(Adapter::Applied(body)) => body.length(),
        Some(Adapter::Refused(body)) => body.length(),
        None => return Some(0),
    };
    size(size(n)?)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ok =>
    requires old(out)@.len() + submessage::bytes(66, submessage::bytes(tag, body.contents())).len() <= isize::MAX,
    ensures
        ok.is_some(),
        final(out)@ == old(out)@ + submessage::bytes(66, submessage::bytes(tag, body.contents())),
))]
fn evidence<P: Nested>(out: &mut Vec<u8>, tag: u8, body: &P) -> Option<()> {
    let n = body.length();
    header(out, 66, size(n)?);
    header(out, tag, n);
    body.emit(out);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(out@ =~= old(out)@ + submessage::bytes(66, submessage::bytes(tag, body.contents()))); }
    Some(())
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ok =>
    requires old(out)@.len() + answer::carried(attached(*adapter)).len() <= isize::MAX,
    ensures ok.is_some(), final(out)@ == old(out)@ + answer::carried(attached(*adapter)),
))]
fn append_adapter<A: Nested, R: Nested>(out: &mut Vec<u8>, adapter: &Option<Adapter<A, R>>) -> Option<()> {
    match adapter {
        Some(Adapter::Applied(body)) => evidence(out, 10, body),
        Some(Adapter::Refused(body)) => evidence(out, 18, body),
        None => {
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { assert(out@ =~= old(out)@ + answer::carried(attached(*adapter))); }
            Some(())
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.is_some() == (submessage::rows(74, images(rows@)).len() <= usize::MAX),
    out matches Some(n) ==> n == submessage::rows(74, images(rows@)).len(),
))]
fn deadlines_size<C: Nested>(rows: &[C]) -> Option<usize> {
    let mut total = 0usize;
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant i <= rows.len(), total == submessage::rows(74, images(rows@).take(i as int)).len(),
        decreases rows.len() - i,
    ))]
    while i < rows.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            submessage::next_row(74, images(rows@), i as int);
            submessage::prefix_bound(74, images(rows@), i + 1);
            assert(images(rows@)[i as int] == rows@[i as int].contents());
        }
        total = total.checked_add(size(rows[i].length())?)?;
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(images(rows@).take(i as int) =~= images(rows@)); }
    Some(total)
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
    requires old(out)@.len() + submessage::rows(74, images(rows@)).len() <= isize::MAX,
    ensures final(out)@ == old(out)@ + submessage::rows(74, images(rows@)),
))]
fn append_deadlines<C: Nested>(out: &mut Vec<u8>, rows: &[C]) {
    let mut i = 0;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(out@ =~= old(out)@ + submessage::rows(74, images(rows@).take(0))); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= rows.len(),
            out@ == old(out)@ + submessage::rows(74, images(rows@).take(i as int)),
            old(out)@.len() + submessage::rows(74, images(rows@)).len() <= isize::MAX,
        decreases rows.len() - i,
    ))]
    while i < rows.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            submessage::next_row(74, images(rows@), i as int);
            submessage::prefix_bound(74, images(rows@), i + 1);
            assert(images(rows@)[i as int] == rows@[i as int].contents());
        }
        let row = &rows[i];
        header(out, 74, row.length());
        row.emit(out);
        i += 1;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(out@ =~= old(out)@ + submessage::rows(74, images(rows@).take(i as int))); }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(images(rows@).take(i as int) =~= images(rows@)); }
}

/// An erasure time of zero still occupies its own field.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
    final(out)@ == old(out)@ + answer::erased(erasure),
))]
fn append_erasure(out: &mut Vec<u8>, erasure: Option<i64>) {
    if let Some(time) = erasure {
        out.push(48);
        varint::append(out, varint::zigzag(time));
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(out@ =~= old(out)@ + answer::erased(erasure)); }
}

/// The record omits adapter evidence. The retained row carries it.
/// Everything else, including the complete ordered cancellation list,
/// uses the same canonical writer for both owners.
pub(super) struct Writer<'a, A, R, C> {
    pub(super) outcome: Decision<Vec<u8>, Packed<'a>>,
    pub(super) erasure: Option<i64>,
    pub(super) adapter: Option<Adapter<A, R>>,
    pub(super) cancelled_deadlines: Vec<C>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
impl<'a, A: Nested, R: Nested, C: Nested> Writer<'a, A, R, C> {
    pub(super) open spec fn fields(self) -> answer::Fields {
        answer::Fields {
            outcome: self.outcome.value(), erasure: self.erasure,
            adapter: attached(self.adapter),
            cancelled_deadlines: images(self.cancelled_deadlines@),
        }
    }

    pub(super) open spec fn payload(self, origin: recorded::Stamp) -> Seq<u8> {
        recorded::prefix(origin) + answer::bytes(self.fields())
    }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl<'a, A: Nested, R: Nested, C: Nested> Writer<'a, A, R, C> {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires self.outcome.measured(),
        ensures
            out.is_some() == (answer::declared(self.fields().outcome) &&
                self.payload(origin.stamp()).len() <= usize::MAX),
            out matches Some(n) ==> n == self.payload(origin.stamp()).len(),
    ))]
    pub(super) fn receipt_len(&self, origin: recorded::Origin<'_>) -> Option<usize> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { answer::parts(self.fields()); }
        let mut len = size(self.outcome.decision_size()?)?;
        if let Some(time) = self.erasure {
            len = len.checked_add(1 + varint::encoded_len(varint::zigzag(time)))?;
        }
        len = len.checked_add(adapter_size(&self.adapter)?)?;
        len = len.checked_add(deadlines_size(self.cancelled_deadlines.as_slice())?)?;
        origin.len(len)
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires
            self.outcome.measured(), answer::declared(self.fields().outcome),
            bytes@.len() + answer::bytes(self.fields()).len() <= isize::MAX,
        ensures out matches Some(b) && b@ == bytes@ + answer::bytes(self.fields()),
    ))]
    fn append(&self, bytes: Vec<u8>) -> Option<Vec<u8>> {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { answer::parts(self.fields()); }
        let mut out = bytes;
        self.outcome.append_decision(&mut out)?;
        append_erasure(&mut out, self.erasure);
        append_adapter(&mut out, &self.adapter)?;
        append_deadlines(&mut out, self.cancelled_deadlines.as_slice());
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(out@ =~= bytes@ + answer::bytes(self.fields())); }
        Some(out)
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires
            self.outcome.measured(), answer::declared(self.fields().outcome),
            bytes@.len() + self.payload(origin.stamp()).len() <= isize::MAX,
        ensures out matches Some(b) && b@ == bytes@ + self.payload(origin.stamp()),
    ))]
    pub(super) fn write(&self, origin: recorded::Origin<'_>, bytes: Vec<u8>) -> Option<Vec<u8>> {
        let mut started = bytes;
        origin.append(&mut started);
        let complete = self.append(started)?;
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(complete@ =~= bytes@ + self.payload(origin.stamp())); }
        Some(complete)
    }
}
