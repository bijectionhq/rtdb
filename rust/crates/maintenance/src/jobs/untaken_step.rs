//! A job's counter, its public label and the fixed reporting order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Bucket {
    Compaction,
    Artefact,
    Sections,
    ColdOffload,
    ColdSections,
    ColdErasure,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn label(kind: Bucket) -> Seq<char> {
    match kind {
        Bucket::Compaction => "compaction"@,
        Bucket::Artefact => "artefact"@,
        Bucket::Sections => "sections"@,
        Bucket::ColdOffload => "cold_offload"@,
        Bucket::ColdSections => "cold_sections"@,
        Bucket::ColdErasure => "cold_erasure"@,
    }
}

pub(super) open spec fn selected<T>(kind: Bucket, regular: (T, T, T), cold: (T, T, T)) -> T {
    match kind {
        Bucket::Compaction => regular.0,
        Bucket::Artefact => regular.1,
        Bucket::Sections => regular.2,
        Bucket::ColdOffload => cold.0,
        Bucket::ColdSections => cold.1,
        Bucket::ColdErasure => cold.2,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(kind, hot, cold),
))]
pub(super) fn counter<T>(kind: Bucket, hot: (T, T, T), cold: (T, T, T)) -> T {
    match kind {
        Bucket::Compaction => hot.0,
        Bucket::Artefact => hot.1,
        Bucket::Sections => hot.2,
        Bucket::ColdOffload => cold.0,
        Bucket::ColdSections => cold.1,
        Bucket::ColdErasure => cold.2,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out[0] == Bucket::Compaction,
        out[1] == Bucket::Artefact,
        out[2] == Bucket::Sections,
        out[3] == Bucket::ColdOffload,
        out[4] == Bucket::ColdSections,
        out[5] == Bucket::ColdErasure,
))]
pub(super) fn report_order() -> [Bucket; 6] {
    [
        Bucket::Compaction, Bucket::Artefact, Bucket::Sections,
        Bucket::ColdOffload, Bucket::ColdSections, Bucket::ColdErasure,
    ]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == label(Bucket::Compaction), out.1 == count,
))]
pub(super) fn compaction(count: u64) -> (&'static str, u64) {
    ("compaction", count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == label(Bucket::Artefact), out.1 == count,
))]
pub(super) fn artefact(count: u64) -> (&'static str, u64) {
    ("artefact", count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == label(Bucket::Sections), out.1 == count,
))]
pub(super) fn sections(count: u64) -> (&'static str, u64) {
    ("sections", count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == label(Bucket::ColdOffload), out.1 == count,
))]
pub(super) fn cold_offload(count: u64) -> (&'static str, u64) {
    ("cold_offload", count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == label(Bucket::ColdSections), out.1 == count,
))]
pub(super) fn cold_sections(count: u64) -> (&'static str, u64) {
    ("cold_sections", count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == label(Bucket::ColdErasure), out.1 == count,
))]
pub(super) fn cold_erasure(count: u64) -> (&'static str, u64) {
    ("cold_erasure", count)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0@ == label(kind), out.1 == count,
))]
pub(super) fn reading(kind: Bucket, count: u64) -> (&'static str, u64) {
    match kind {
        Bucket::Compaction => compaction(count),
        Bucket::Artefact => artefact(count),
        Bucket::Sections => sections(count),
        Bucket::ColdOffload => cold_offload(count),
        Bucket::ColdSections => cold_sections(count),
        Bucket::ColdErasure => cold_erasure(count),
    }
}
