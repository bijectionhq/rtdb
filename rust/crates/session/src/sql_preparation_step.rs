//! SQL preparation handoff preserves source text, search order (including duplicates) and timezone.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn same_names(a: Seq<String>, b: Seq<String>) -> bool {
    a.len() == b.len() && forall|i: int| 0 <= i < a.len() ==> (#[trigger] a[i])@ == b[i]@
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == text@))]
pub(super) fn copy_text(text: &str) -> String {
    text.to_string()
}

#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        final(path)@.len() == old(path)@.len() + 1,
        forall|i: int| 0 <= i < old(path)@.len() ==> #[trigger] final(path)@[i] == old(path)@[i],
        final(path)@[old(path)@.len() as int]@ == schema@,
))]
pub(super) fn append_schema(path: &mut Vec<String>, schema: &str) {
    path.push(copy_text(schema));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures same_names(path@, out@)))]
#[allow(clippy::indexing_slicing, reason = "The loop visits precisely the supplied schemas.")]
pub(super) fn copy_path(path: &[String]) -> Vec<String> {
    let mut copy: Vec<String> = Vec::with_capacity(path.len());
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= path@.len(), copy@.len() == i,
            forall|j: int| 0 <= j < i ==> (#[trigger] path@[j])@ == copy@[j]@,
        decreases path@.len() - i,
    ))]
    while i < path.len() {
        append_schema(&mut copy, path[i].as_str());
        i += 1;
    }
    copy
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0@ == source@, same_names(path@, out.1@), out.2@ == zone@,
))]
pub(super) fn copy_image(source: &str, path: &[String], zone: &str) -> (String, Vec<String>, String) {
    (copy_text(source), copy_path(path), copy_text(zone))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (a@ == b@)))]
pub(super) fn same_text(a: &str, b: &str) -> bool {
    a == b
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires i < a@.len(), i < b@.len(),
    ensures out <==> (a@[i as int]@ == b@[i as int]@),
))]
#[allow(clippy::indexing_slicing, reason = "Both paths hold the selected schema.")]
pub(super) fn same_schema(a: &[String], b: &[String], i: usize) -> bool {
    same_text(a[i].as_str(), b[i].as_str())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == same_names(a@, b@)))]
pub(super) fn same_path(a: &[String], b: &[String]) -> bool {
    if a.len() != b.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= a@.len(), a@.len() == b@.len(),
            forall|j: int| 0 <= j < i ==> (#[trigger] a@[j])@ == b@[j]@,
        decreases a@.len() - i,
    ))]
    while i < a.len() {
        if !same_schema(a, b, i) { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (a.0@ == b.0@ && same_names(a.1@, b.1@) && a.2@ == b.2@),
))]
pub(super) fn same_image(a: (&str, &[String], &str), b: (&str, &[String], &str)) -> bool {
    same_text(a.0, b.0) && same_path(a.1, b.1) && same_text(a.2, b.2)
}
