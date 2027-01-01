//! Canonical receipt answer writer. Applied and refused adapter bodies
//! retain their own codecs. This owner writes
//! every surrounding field directly into the reserved receipt buffer.

#![allow(unexpected_cfgs)]

use super::answer::{Adapter, Decision};
use super::failed_guards::Packed;
use super::recorded;
use {rtdb_storage_encoding::submessage, rtdb_scalar::varint};

#[cfg(all(verus_keep_ghost, tx_area))]
use {super::answer, vstd::prelude::*};

#[cfg(all(verus_keep_ghost, tx_area))]
verus! {
// lean-link: batch_length = RTDB.Writer.BatchLength.refusal
pub(super) closed spec fn refusal_bytes(code_width: nat, length_width: nat, details: nat) -> int {
    (2 + code_width + length_width + details) as int
}

spec fn framed(n: int) -> int {
    1 + varint::bytes(n as u64).len() + n
}

pub(super) open spec fn decision_value(d: Decision<Vec<u8>, Packed<'_>>) -> Decision<Seq<u8>, Seq<usize>> {
    match d {
        Decision::Then => Decision::Then,
        Decision::Otherwise { failed } => Decision::Otherwise { failed: failed.indices() },
        Decision::Refused { error: (code, details) } => Decision::Refused { error: (code, details@) },
    }
}

pub(super) open spec fn decision_measured(d: Decision<Vec<u8>, Packed<'_>>) -> bool {
    d matches Decision::Otherwise { failed: p } ==> p.admitted()
}
}

#[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(out => ensures
    out.is_some() == (framed(len as int) <= usize::MAX),
    out matches Some(n) ==> n == framed(len as int),
))]
fn size(len: usize) -> Option<usize> {
    len.checked_add(1 + varint::encoded_len(len as u64))
}

#[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(ensures
    final(out)@ == old(out)@ + (seq![tag] + varint::bytes(len as u64)),
))]
fn header(out: &mut Vec<u8>, tag: u8, len: usize) {
    out.push(tag);
    varint::append(out, len as u64);
    #[cfg(all(verus_keep_ghost, tx_area))]
    proof! { assert(out@ =~= old(out)@ + (seq![tag] + varint::bytes(len as u64))); }
}

#[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(out => ensures
    out.is_some() == (recorded::number(8, code as u64).len() + framed(len as int) <= usize::MAX),
    out matches Some(n) ==> n == recorded::number(8, code as u64).len() + framed(len as int),
    out.is_some() == (refusal_bytes(varint::bytes(code as u64).len(), varint::bytes(len as u64).len(), len as nat) <= usize::MAX),
    out matches Some(n) ==> n == refusal_bytes(varint::bytes(code as u64).len(), varint::bytes(len as u64).len(), len as nat),
))]
fn refusal_size(code: i32, len: usize) -> Option<usize> {
    let code_size = 1 + varint::encoded_len(code as u64);
    code_size.checked_add(size(len)?)
}

#[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(ok =>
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
    #[cfg(all(verus_keep_ghost, tx_area))]
    proof! {
        assert(out@ =~= old(out)@ + answer::decision_bytes(Decision::Refused { error: (code, details@) }));
    }
    Some(())
}

#[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(out =>
    requires decision_measured(*decision),
    ensures
        out.is_some() == (answer::declared(decision_value(*decision)) &&
            answer::decision_bytes(decision_value(*decision)).len() <= usize::MAX),
        out matches Some(n) ==> n == answer::decision_bytes(decision_value(*decision)).len(),
))]
fn decision_size(decision: &Decision<Vec<u8>, Packed<'_>>) -> Option<usize> {
    match decision {
        Decision::Then => Some(2),
        Decision::Otherwise { failed } => size(size(failed.len())?),
        Decision::Refused { error: (code, details) } => {
            if *code <= 0 { return None; }
            size(refusal_size(*code, details.len())?)
        }
    }
}

/// The outer field contains one branch. The packed guard ordinals
/// and the refusal details then have their own length delimiters.
#[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(ok =>
    requires
        decision_measured(*decision), answer::declared(decision_value(*decision)),
        answer::decision_bytes(decision_value(*decision)).len() <= usize::MAX,
    ensures
        ok.is_some(),
        final(out)@ == old(out)@ + submessage::bytes(34, answer::decision_bytes(decision_value(*decision))),
))]
fn append_decision(decision: &Decision<Vec<u8>, Packed<'_>>, out: &mut Vec<u8>) -> Option<()> {
    header(out, 34, decision_size(decision)?);
    match decision {
        Decision::Then => header(out, 10, 0),
        Decision::Otherwise { failed } => {
            header(out, 18, size(failed.len())?);
            header(out, 10, failed.len());
            failed.append(out);
        }
        Decision::Refused { error: (code, details) } => append_refusal(out, *code, details.as_slice())?,
    }
    #[cfg(all(verus_keep_ghost, tx_area))]
    proof! { assert(out@ =~= old(out)@ + submessage::bytes(34, answer::decision_bytes(decision_value(*decision)))); }
    Some(())
}

// The native interpreter supplies generated message codecs for the three
// leaves. The proofs below quantify over their exact byte images.
#[cfg(not(all(verus_keep_ghost, tx_area)))]
pub(super) trait Image {}

#[cfg(not(all(verus_keep_ghost, tx_area)))]
impl Image for Vec<u8> {}

#[cfg(all(verus_keep_ghost, tx_area))]
verus! {
pub(super) trait Image {
    spec fn contents(&self) -> Seq<u8>;
}
}

#[cfg_attr(all(verus_keep_ghost, tx_area), verus_verify)]
pub(super) trait Nested: Image {
    #[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(out => ensures out == self.contents().len(),))]
    fn length(&self) -> usize;

    #[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(
        requires old(out)@.len() + self.contents().len() <= isize::MAX,
        ensures final(out)@ == old(out)@ + self.contents(),
    ))]
    fn emit(&self, out: &mut Vec<u8>);
}

#[cfg(all(verus_keep_ghost, tx_area))]
verus! {
impl Image for Vec<u8> {
    open spec fn contents(&self) -> Seq<u8> { self@ }
}
}

#[cfg_attr(all(verus_keep_ghost, tx_area), verus_verify)]
impl Nested for Vec<u8> {
    fn length(&self) -> usize { self.len() }
    fn emit(&self, out: &mut Vec<u8>) { out.extend_from_slice(self.as_slice()); }
}

#[cfg(all(verus_keep_ghost, tx_area))]
verus! {
pub(super) open spec fn attached<A: Nested, R: Nested>(a: Option<Adapter<A, R>>) -> Option<Adapter<Seq<u8>>> {
    match a {
        None => None,
        Some(Adapter::Applied(body)) => Some(Adapter::Applied(body.contents())),
        Some(Adapter::Refused(body)) => Some(Adapter::Refused(body.contents())),
    }
}

}

#[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(out => ensures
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

#[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(ok =>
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
    #[cfg(all(verus_keep_ghost, tx_area))]
    proof! { assert(out@ =~= old(out)@ + submessage::bytes(66, submessage::bytes(tag, body.contents()))); }
    Some(())
}

#[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(ok =>
    requires old(out)@.len() + answer::carried(attached(*adapter)).len() <= isize::MAX,
    ensures ok.is_some(), final(out)@ == old(out)@ + answer::carried(attached(*adapter)),
))]
fn append_adapter<A: Nested, R: Nested>(out: &mut Vec<u8>, adapter: &Option<Adapter<A, R>>) -> Option<()> {
    match adapter {
        Some(Adapter::Applied(body)) => evidence(out, 10, body),
        Some(Adapter::Refused(body)) => evidence(out, 18, body),
        None => {
            #[cfg(all(verus_keep_ghost, tx_area))]
            proof! { assert(out@ =~= old(out)@ + answer::carried(attached(*adapter))); }
            Some(())
        }
    }
}

/// An erasure time of zero still occupies its own field.
#[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(ensures
    final(out)@ == old(out)@ + answer::erased(erasure),
))]
fn append_erasure(out: &mut Vec<u8>, erasure: Option<i64>) {
    if let Some(time) = erasure {
        out.push(48);
        varint::append(out, varint::zigzag(time));
    }
    #[cfg(all(verus_keep_ghost, tx_area))]
    proof! { assert(out@ =~= old(out)@ + answer::erased(erasure)); }
}

/// The record omits adapter evidence. The retained row carries it.
/// Everything else, including the complete ordered cancellation list,
/// uses the same canonical writer for both owners.
pub(super) struct Writer<'a, A, R> {
    pub(super) outcome: Decision<Vec<u8>, Packed<'a>>,
    pub(super) erasure: Option<i64>,
    pub(super) adapter: Option<Adapter<A, R>>,
}

#[cfg(all(verus_keep_ghost, tx_area))]
verus! {
impl<'a, A: Nested, R: Nested> Writer<'a, A, R> {
    pub(super) open spec fn fields(self) -> answer::Fields {
        answer::Fields {
            outcome: decision_value(self.outcome), erasure: self.erasure,
            adapter: attached(self.adapter),
        }
    }

    pub(super) open spec fn payload(self, origin: recorded::Stamp) -> Seq<u8> {
        recorded::prefix(origin) + answer::bytes(self.fields())
    }
}
}

#[cfg_attr(all(verus_keep_ghost, tx_area), verus_verify)]
impl<'a, A: Nested, R: Nested> Writer<'a, A, R> {
    #[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(out =>
        requires decision_measured(self.outcome),
        ensures
            out.is_some() == (answer::declared(self.fields().outcome) &&
                self.payload(origin.stamp()).len() <= usize::MAX),
            out matches Some(n) ==> n == self.payload(origin.stamp()).len(),
    ))]
    pub(super) fn receipt_len(&self, origin: recorded::Origin<'_>) -> Option<usize> {
        #[cfg(all(verus_keep_ghost, tx_area))]
        proof! { answer::parts(self.fields()); }
        let mut len = size(decision_size(&self.outcome)?)?;
        if let Some(time) = self.erasure {
            len = len.checked_add(1 + varint::encoded_len(varint::zigzag(time)))?;
        }
        len = len.checked_add(adapter_size(&self.adapter)?)?;
        origin.len(len)
    }

    #[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(out =>
        requires
            decision_measured(self.outcome), answer::declared(self.fields().outcome),
            bytes@.len() + answer::bytes(self.fields()).len() <= isize::MAX,
        ensures out matches Some(b) && b@ == bytes@ + answer::bytes(self.fields()),
    ))]
    fn append(&self, bytes: Vec<u8>) -> Option<Vec<u8>> {
        #[cfg(all(verus_keep_ghost, tx_area))]
        proof! { answer::parts(self.fields()); }
        let mut out = bytes;
        append_decision(&self.outcome, &mut out)?;
        append_erasure(&mut out, self.erasure);
        append_adapter(&mut out, &self.adapter)?;
        #[cfg(all(verus_keep_ghost, tx_area))]
        proof! { assert(out@ =~= bytes@ + answer::bytes(self.fields())); }
        Some(out)
    }

    #[cfg_attr(all(verus_keep_ghost, tx_area), verus_spec(out =>
        requires
            decision_measured(self.outcome), answer::declared(self.fields().outcome),
            bytes@.len() + self.payload(origin.stamp()).len() <= isize::MAX,
        ensures out matches Some(b) && b@ == bytes@ + self.payload(origin.stamp()),
    ))]
    pub(super) fn write(&self, origin: recorded::Origin<'_>, bytes: Vec<u8>) -> Option<Vec<u8>> {
        let mut started = bytes;
        origin.append(&mut started);
        let complete = self.append(started)?;
        #[cfg(all(verus_keep_ghost, tx_area))]
        proof! { assert(complete@ =~= bytes@ + self.payload(origin.stamp())); }
        Some(complete)
    }
}
