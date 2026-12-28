use crate::codec::supported_codec;
use vstd::prelude::*;

verus! {

pub fn window_includes_current_and_previous(current: u64) {
    let current_supported = supported_codec(current, current);
    assert(current_supported);
    if current > 0 {
        let previous_supported = supported_codec(current, current - 1);
        assert(previous_supported);
    }
}

pub fn future_codec_refuses(current: u64, observed: u64)
    requires current < observed,
{
    let supported = supported_codec(current, observed);
    assert(!supported);
}

}

use crate::birth::{self, Image, Refusal};
use crate::imported::{self, Imported};

verus! {

/// Every admitted import is distinguished by presenting its own image.
/// A different cut, source or child cannot give the same acceptance result.
/// Identifiers and digests here are supplied byte strings.
fn imported_identity(
    origin: Option<&Imported>, digest: [u8; 32], child: [u8; 16], lost: [u8; 16],
    source: [u8; 16], version: u64, time: i64,
) {
    let checked = imported::checked(digest, child, lost, source, version, time);
    assert((checked is Ok) == (
        digest@ != [0u8; 32usize]@ &&
        source@ == lost@ && version > 0 && child@ != lost@
    ));
    let Ok(cut) = checked else { return };
    let (root, owner, previous, frontier, through) = cut.fields();
    assert(root@ == digest@ && owner@ == child@ && previous@ == lost@ && previous@ == source@);
    assert(frontier == version && through == time);

    let image = Image { at: 0, digest: Some(digest), child, lost: Some(lost), version, time };
    let read = || -> (v: Option<Image>) ensures v == Some(image) { Some(image) };
    let absent = || -> (v: Option<Image>) ensures v is None { None };
    let missing = birth::check(1, Some(&cut), absent);
    assert(missing == Err::<(),_>(Refusal::MissingImage));
    let ok = birth::check(1, Some(&cut), read);
    assert(ok is Ok);
    let tested = birth::check(1, origin, read);
    assert((tested is Ok) == (origin matches Some(other) &&
        other.identity() == (digest@, child@, lost@, version, time)));
    assert(tested is Err ==> tested == Err::<(),_>(Refusal::Mismatch));
}

/// A non-initial position can be checked even if the image is inaccessible.
fn no_import_read<F: Fn() -> Option<Image>>(position: u64, origin: Option<&Imported>, read: F)
    requires position != 1,
{
    let out = birth::check(position, origin, read);
    assert(out is Ok);
}

}

verus! {

/// Placement alone picks a single physical position, Home ordinal and offset.
/// On that frame the version line maps directly above the source, including
/// the largest representable offset. A larger origin has no placement.
fn imported_position(
    digest: [u8; 32], child: [u8; 16], lost: [u8; 16], version: u64, time: i64,
    position: u64, home: bool, offset: i64, ordinal: u32,
) {
    let candidate = imported::checked(digest, child, lost, lost, version, time);
    let Ok(cut) = candidate else { return };
    let placed = cut.placed(position, home, offset, ordinal);
    assert((placed is Some) == (position == 1 && home && ordinal == 0 && 0 < version <= i64::MAX
        && offset as int == version as int));
    if version <= i64::MAX as u64 {
        let own = cut.placed(1, true, version as i64, 0);
        assert(own == Some(cut));
    }
    let Some(opened) = placed else { return };
    let mapped = crate::version_line::version(position, offset);
    assert(mapped matches Some(v) && v as int == version + 1);
    let read = || -> (v: Option<Image>)
        ensures v == Some(Image { at: 0, digest: Some(digest), child, lost: Some(lost), version, time }) {
        Some(Image { at: 0, digest: Some(digest), child, lost: Some(lost), version, time })
    };
    let accepted = birth::check(position, Some(&opened), read);
    assert(accepted is Ok);
}

}

verus! {

/// No assumptions on the codec's canonical bytes or whether the supplied
/// inclusion check accepts. Requiring both callbacks to see the same inputs
/// detects a misplaced index or a substituted byte sequence in either call.
fn writer_receipt(
    segment: u128, batch: u128, header: &[u8], index: u64, siblings: &[[u8; 32]],
    base: u64, allowed: u64, previous: u64, last: u64, birth: bool,
    decodes: bool, canonical: Vec<u8>, identity: u128, included: bool, offset: i64, k: usize,
) {
    let member = crate::placement::position(base, allowed, previous, last, index, birth);
    let same = canonical.as_slice() == header;
    if same { assert(canonical@ =~= header@); }
    let decode = move |bytes: &[u8], i: u64| -> (d: Option<(u128, Vec<u8>, Option<u64>)>)
        ensures d == if bytes@ == header@ && i == index && decodes {
            Some((identity, canonical, member))
        } else { None },
    {
        if bytes != header || i != index || !decodes { return None; }
        assert(bytes@ =~= header@);
        Some((identity, canonical, member))
    };
    let verify = |opened: u128, at: u64, i: u64, path: &[[u8; 32]]| -> (v: Result<(u128, u64), u8>)
        ensures v == if i == index && path@.len() == siblings@.len() && included &&
                (k < path@.len() ==> path@[k as int]@ == siblings@[k as int]@) {
            Ok((opened, at))
        } else { Err(3u8) },
    {
        if i != index || path.len() != siblings.len() || !included { return Err(3u8); }
        if k < path.len() {
            if path[k] != siblings[k] { return Err(3u8); }
            assert(path@[k as int]@ =~= siblings@[k as int]@);
        }
        Ok((opened, at))
    };
    let answer = crate::placement::open_receipt(segment, batch, header, index, siblings, 1u8, 2u8, decode, verify);
    let span = 0 < base && base - 1 <= previous && previous < last && last <= allowed
        && index < last - previous && (!birth || last == base);
    if segment != batch || siblings.len() > 4096 {
        assert(answer == Err(1u8));
    } else if !decodes || !same {
        assert(answer == Err(2u8));
    } else if !span {
        assert(answer == Err(1u8));
    } else if !included {
        assert(answer == Err(3u8));
    } else {
        assert(canonical@ =~= header@);
        assert(answer is Ok);
        let (opened, at) = answer.unwrap();
        assert(opened == identity && previous + 1 + index == at as int && at <= last);
        let v = crate::version_line::version(at, offset);
        assert((v is Some) == (0 <= previous + 1 + index + offset <= u64::MAX));
        if let Some(version) = v {
            let selected = crate::version_line::position(version, offset);
            assert(selected == Some(at));
        }
    }
}

}

use crate::statement::{AdmittedDigest, AdmittedTerms, BirthStatement};

verus! {

/// Lean `RTDB.Cell.FixedAudience.{prepared_statement, step_sound}` over the two calls a fork meets: the preparation keeps
/// `child`, and Attach then judges the digest of the audience it is asked to bind. A published fork therefore admits the
/// audience it was prepared for, with its parent's statement for its parent's audience and a sent one for another.
pub fn fork_terms(
    parent: AdmittedTerms, sent: Option<BirthStatement>, stated: Option<AdmittedDigest>, bound: AdmittedDigest,
) {
    if let Some(child) = parent.fork(sent, stated) {
        if child.audience.admits(bound) {
            assert(bound.view() == child.audience.view());
            assert(bound.view() == parent.audience.view() ==> child.statement.view() == parent.statement.view());
            assert(bound.view() != parent.audience.view() ==> sent is Some && child.statement.view() == sent->0.view());
        }
    }
}

}
