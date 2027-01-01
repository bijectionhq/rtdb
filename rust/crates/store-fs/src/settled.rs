//! When what a directory shows may be told to a caller. Verus area `settled_names`.
//!
//! The file of the root's exclusive lock counts the changes to the names under the root. A handle raises the count, under the
//! lock, before it changes a name. So a handle that finds its own count again knows that nobody else changed a name since,
//! and that the directories it synced are still durable as it sees them.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// When a directory is synced for an answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum Step {
    /// The operation has changed nothing and stands for no change.
    Before,
    /// The operation made a change, or answers for an earlier attempt that may have made it.
    After,
}

/// What a directory showed, or a change to it, before the directory was synced. An earlier change may be visible only in the
/// cache of the machine, and a loss of power takes it back. So the value comes out only through [`Self::settled`].
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) struct Unsettled<T> {
    value: T,
    /// Something was there. Without it the value tells that something is absent.
    found: bool,
    step: Step,
}

/// The sync of the directory of an answer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum Flush<E> {
    /// This handle found the directory durable, and nobody changed a name since.
    Known,
    /// The objects of the caller are leases. A loss of power ends each process that could hold one, so nobody is promised that
    /// a lease outlasts it.
    Lease,
    /// The directory is not there, and its root is. No operation removes a directory, so this one never held an object.
    Nowhere(E),
    Ran(Result<(), E>),
}

/// An answer that cannot be given.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Refused<E> {
    pub(crate) error: E,
    /// A change may stand all the same.
    pub(crate) unknown: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const GENERATION_BYTES: usize = 16;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const DIGEST_BYTES: usize = 32;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const METADATA_BYTES: usize = 48;

/// Parsed Apple durability setting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum SyncChoice {
    Full,
    Fsync,
}

/// Decision for one segment while inspecting a read path on fallback platforms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum ReadPathStep {
    Reject,
    Descend,
    Found,
}

/// Decision for one segment while walking an inventory prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum InventoryPathStep {
    Found,
    Absent,
    Descend,
    Invalid,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T> Unsettled<T> {
    pub(crate) closed spec fn shown(self) -> T { self.value }
    pub(crate) closed spec fn is_found(self) -> bool { self.found }
    pub(crate) closed spec fn during(self) -> Step { self.step }
}

impl<E> Flush<E> {
    /// An answer that found something, or that found nothing, survives a loss of power as far as it is promised to.
    pub(crate) open spec fn vouches(self, found: bool) -> bool {
        match self {
            Flush::Known | Flush::Lease => true,
            Flush::Nowhere(_) => !found,
            Flush::Ran(ran) => ran is Ok,
        }
    }

    pub(crate) open spec fn error(self) -> E {
        match self {
            Flush::Nowhere(error) => error,
            Flush::Ran(ran) => ran->Err_0,
            _ => arbitrary(),
        }
    }
}

pub(crate) open spec fn ascii_lower_spec(b: u8) -> u8 {
    if 65 <= b <= 90 { (b + 32) as u8 } else { b }
}

pub(crate) open spec fn is_full_word(bytes: Seq<u8>) -> bool {
    &&& bytes.len() == 4
    &&& ascii_lower_spec(bytes[0]) == 102
    &&& ascii_lower_spec(bytes[1]) == 117
    &&& ascii_lower_spec(bytes[2]) == 108
    &&& ascii_lower_spec(bytes[3]) == 108
}

pub(crate) open spec fn is_fsync_word(bytes: Seq<u8>) -> bool {
    &&& bytes.len() == 5
    &&& ascii_lower_spec(bytes[0]) == 102
    &&& ascii_lower_spec(bytes[1]) == 115
    &&& ascii_lower_spec(bytes[2]) == 121
    &&& ascii_lower_spec(bytes[3]) == 110
    &&& ascii_lower_spec(bytes[4]) == 99
}

pub(crate) open spec fn be_u64_spec(b: Seq<u8>) -> int {
    (((((((b[0] as int * 256 + b[1] as int) * 256 + b[2] as int) * 256 + b[3] as int) * 256
        + b[4] as int) * 256 + b[5] as int) * 256 + b[6] as int) * 256 + b[7] as int)
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Unsettled<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.shown() == value, out.is_found() == found, out.during() == step,
    ))]
    pub(crate) fn new(value: T, found: bool, step: Step) -> Self {
        Self { value, found, step }
    }

    /// The value, and whether to remember that its directory is durable.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> flush.vouches(self.is_found()),
        out matches Ok(told) ==> told.0 == self.shown() && (told.1 <==> flush is Ran),
        out matches Err(refused) ==> refused.error == flush.error() && (refused.unknown <==> self.during() is After),
    ))]
    pub(crate) fn settled<E>(self, flush: Flush<E>) -> Result<(T, bool), Refused<E>> {
        let unknown = matches!(self.step, Step::After);
        match flush {
            Flush::Known | Flush::Lease => Ok((self.value, false)),
            Flush::Nowhere(error) => if self.found { Err(Refused { error, unknown }) } else { Ok((self.value, false)) },
            Flush::Ran(Ok(())) => Ok((self.value, true)),
            Flush::Ran(Err(error)) => Err(Refused { error, unknown }),
        }
    }
}

/// Whether another handle may have changed a name since this one held the lock last, when the count was `settled`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (settled != count)))]
pub(crate) fn is_changed(settled: u64, count: u64) -> bool {
    settled != count
}

/// The count to store before a name changes. `None`: there is none left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> count == u64::MAX,
    out matches Some(next) ==> next == count + 1,
))]
pub(crate) fn raised(count: u64) -> Option<u64> {
    if count < u64::MAX { Some(count + 1) } else { None }
}

/// A half-open range must be inside the object and its byte count must fit the buffer index type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (start <= end <= length && end - start <= usize::MAX as u64),
    out matches Some(count) ==> count as u64 == end - start,
))]
pub(crate) fn checked_range_len(start: u64, end: u64, length: u64) -> Option<usize> {
    if start > end || end > length {
        return None;
    }
    let count = end - start;
    if count <= usize::MAX as u64 { Some(count as usize) } else { None }
}

/// A requested split needs a nonempty prefix and a nonempty remainder.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (requested && length >= 2),
    out matches Some(mid) ==> 0 < mid < length && mid == length / 2,
))]
pub(crate) fn transfer_split(requested: bool, length: usize) -> Option<usize> {
    if requested && length > 1 { Some(length / 2) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum ReadStep<E> {
    End,
    Append(usize),
    Interrupted,
    Failed(E),
}

/// Only a zero-byte read ends the stream. An interrupted read leaves the accumulated bytes intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match read {
        Ok(n) => if n == 0 { out is End } else { out == ReadStep::Append(n) },
        Err((interrupted, error)) => if interrupted { out is Interrupted } else { out == ReadStep::Failed(error) },
    },
))]
pub(crate) fn read_step<E>(read: Result<usize, (bool, E)>) -> ReadStep<E> {
    match read {
        Ok(0) => ReadStep::End,
        Ok(n) => ReadStep::Append(n),
        Err((true, _)) => ReadStep::Interrupted,
        Err((false, error)) => ReadStep::Failed(error),
    }
}

/// Preallocation capacity for reading a whole file of `length` bytes without truncating or panicking.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    if length <= usize::MAX as u64 { out as u64 == length } else { out == 0 },
))]
pub(crate) fn read_capacity(length: u64) -> usize {
    if length <= usize::MAX as u64 { length as usize } else { 0 }
}

/// Lowercases an ASCII uppercase byte, leaving all other bytes unchanged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ascii_lower_spec(b)))]
pub(crate) fn ascii_lower(b: u8) -> u8 {
    if b >= b'A' && b <= b'Z' { b + 32 } else { b }
}

/// Parses an already-trimmed Apple durability setting: absent, empty, or `"full"` selects `Full`, `"fsync"` selects
/// `Fsync`, and any other value is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match trimmed {
    None => out == Some(SyncChoice::Full),
    Some(bytes) => if bytes@.len() == 0 || is_full_word(bytes@) {
        out == Some(SyncChoice::Full)
    } else if is_fsync_word(bytes@) {
        out == Some(SyncChoice::Fsync)
    } else {
        out is None
    },
}))]
#[allow(clippy::indexing_slicing, clippy::len_zero, reason = "Each branch checks exact slice length before indexing.")]
pub(crate) fn parse_sync_setting(trimmed: Option<&[u8]>) -> Option<SyncChoice> {
    let Some(bytes) = trimmed else {
        return Some(SyncChoice::Full);
    };
    if bytes.len() == 0 {
        return Some(SyncChoice::Full);
    }
    if bytes.len() == 4
        && ascii_lower(bytes[0]) == b'f'
        && ascii_lower(bytes[1]) == b'u'
        && ascii_lower(bytes[2]) == b'l'
        && ascii_lower(bytes[3]) == b'l'
    {
        return Some(SyncChoice::Full);
    }
    if bytes.len() == 5
        && ascii_lower(bytes[0]) == b'f'
        && ascii_lower(bytes[1]) == b's'
        && ascii_lower(bytes[2]) == b'y'
        && ascii_lower(bytes[3]) == b'n'
        && ascii_lower(bytes[4]) == b'c'
    {
        return Some(SyncChoice::Fsync);
    }
    None
}

/// Decodes the lock-file change counter: empty means zero, eight bytes hold a big-endian `u64`, anything else is torn.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    bytes@.len() == 0 ==> out == Some(0u64),
    bytes@.len() == 8 ==> (out matches Some(v) && v as int == be_u64_spec(bytes@)),
    bytes@.len() != 0 && bytes@.len() != 8 ==> out is None,
))]
#[allow(clippy::indexing_slicing, clippy::len_zero, reason = "Length is checked equal to 8 before indexing bytes 0..8.")]
pub(crate) fn decode_change_count(bytes: &[u8]) -> Option<u64> {
    if bytes.len() == 0 {
        return Some(0);
    }
    if bytes.len() != 8 {
        return None;
    }
    let b0 = bytes[0] as u64;
    let b1 = bytes[1] as u64;
    let b2 = bytes[2] as u64;
    let b3 = bytes[3] as u64;
    let b4 = bytes[4] as u64;
    let b5 = bytes[5] as u64;
    let b6 = bytes[6] as u64;
    let b7 = bytes[7] as u64;
    let v = ((((((b0 * 256 + b1) * 256 + b2) * 256 + b3) * 256 + b4) * 256 + b5) * 256 + b6) * 256 + b7;
    Some(v)
}

/// A read outside the root lock can reuse a sync only on positive evidence of an unchanged count.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match read {
        Err(_) => false,
        Ok(bytes) => (bytes@.len() == 0 && remembered == 0)
            || (bytes@.len() == 8 && remembered as int == be_u64_spec(bytes@)),
    },
))]
pub(crate) fn count_still_current<E>(remembered: u64, read: Result<&[u8], E>) -> bool {
    let Ok(bytes) = read else { return false };
    match decode_change_count(bytes) {
        Some(count) => !is_changed(remembered, count),
        None => false,
    }
}

/// Packs a 16-byte generation UUID and 32-byte SHA-256 digest into the 48-byte xattr/stream payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.subrange(0, 16) == generation@,
    out@.subrange(16, 48) == digest@,
))]
#[allow(clippy::indexing_slicing, reason = "Constant indices are statically within the fixed array length.")]
pub(crate) fn pack_object_metadata(generation: &[u8; 16], digest: &[u8; 32]) -> [u8; 48] {
    let raw = [
        generation[0], generation[1], generation[2], generation[3],
        generation[4], generation[5], generation[6], generation[7],
        generation[8], generation[9], generation[10], generation[11],
        generation[12], generation[13], generation[14], generation[15],
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
        digest[8], digest[9], digest[10], digest[11], digest[12], digest[13], digest[14], digest[15],
        digest[16], digest[17], digest[18], digest[19], digest[20], digest[21], digest[22], digest[23],
        digest[24], digest[25], digest[26], digest[27], digest[28], digest[29], digest[30], digest[31],
    ];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(raw@.subrange(0, 16) =~= generation@);
        assert(raw@.subrange(16, 48) =~= digest@);
    }
    raw
}

/// Unpacks the 48-byte xattr/stream payload into its 16-byte generation UUID and 32-byte SHA-256 digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0@ == raw@.subrange(0, 16),
    out.1@ == raw@.subrange(16, 48),
))]
#[allow(clippy::indexing_slicing, reason = "Constant indices are statically within the fixed array length.")]
pub(crate) fn unpack_object_metadata(raw: &[u8; 48]) -> ([u8; 16], [u8; 32]) {
    let generation = [
        raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
        raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
    ];
    let digest = [
        raw[16], raw[17], raw[18], raw[19], raw[20], raw[21], raw[22], raw[23],
        raw[24], raw[25], raw[26], raw[27], raw[28], raw[29], raw[30], raw[31],
        raw[32], raw[33], raw[34], raw[35], raw[36], raw[37], raw[38], raw[39],
        raw[40], raw[41], raw[42], raw[43], raw[44], raw[45], raw[46], raw[47],
    ];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(generation@ =~= raw@.subrange(0, 16));
        assert(digest@ =~= raw@.subrange(16, 48));
    }
    (generation, digest)
}

/// Whether a directory entry is excluded from object inventory (dotfiles everywhere, key-home at the root).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (starts_with_dot || (at_root && is_key_home))))]
pub(crate) fn is_hidden_inventory_name(starts_with_dot: bool, at_root: bool, is_key_home: bool) -> bool {
    starts_with_dot || (at_root && is_key_home)
}

/// Whether an ordered inventory entry lies strictly before the continuation boundary and can be skipped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (at_or_before_after && (!is_dir || !after_under_dir))))]
pub(crate) fn should_skip_inventory_entry(at_or_before_after: bool, is_dir: bool, after_under_dir: bool) -> bool {
    at_or_before_after && (!is_dir || !after_under_dir)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum InventoryVisit {
    Stop,
    Skip,
    Directory,
    Object,
    Invalid,
}

/// The bound includes the lookahead object.
/// Only an entry in the remaining window can trigger descent, a metadata read or a refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Stop <==> collected >= bound,
    out is Skip <==> (collected < bound && at_or_before && !(directory && contains_cursor)),
    out is Directory <==> (collected < bound && directory && (!at_or_before || contains_cursor)),
    out is Object <==> (collected < bound && !at_or_before && !directory && file),
    out is Invalid <==> (collected < bound && !at_or_before && !directory && !file),
))]
pub(crate) fn inventory_visit(
    collected: usize, bound: usize, at_or_before: bool, contains_cursor: bool, directory: bool, file: bool,
) -> InventoryVisit {
    if collected >= bound {
        InventoryVisit::Stop
    } else if should_skip_inventory_entry(at_or_before, directory, contains_cursor) {
        InventoryVisit::Skip
    } else if directory {
        InventoryVisit::Directory
    } else if file {
        InventoryVisit::Object
    } else {
        InventoryVisit::Invalid
    }
}

/// Caps a child-listing request limit to the provider's maximum page size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if requested < cap { requested } else { cap }))]
pub(crate) fn child_page_limit(requested: usize, cap: usize) -> usize {
    if requested < cap { requested } else { cap }
}

/// A read failure taints the rest of the traversal, even if a later page has no missing names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (!prior_interruption && !missing_names),
))]
pub(crate) fn child_interrupted(prior_interruption: bool, missing_names: bool) -> bool {
    prior_interruption || missing_names
}

/// Whether a child listing reached a certified complete end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!interrupted && certified)))]
pub(crate) fn child_listing_ended(interrupted: bool, certified: bool) -> bool {
    !interrupted && certified
}

/// Whether a resumed child-listing cursor belongs to the requested namespace and prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_namespace && same_prefix)))]
pub(crate) fn child_cursor_matches(same_namespace: bool, same_prefix: bool) -> bool {
    same_namespace && same_prefix
}

/// Classifies one segment while walking a read path on fallback platforms: symlinks and non-directory parents are
/// rejected; directory parents continue; the final non-symlink segment is returned.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Reject <==> is_symlink || (has_more && !is_dir),
    out is Descend <==> !is_symlink && has_more && is_dir,
    out is Found <==> !is_symlink && !has_more,
))]
pub(crate) fn inspect_path_step(is_symlink: bool, is_dir: bool, has_more: bool) -> ReadPathStep {
    if is_symlink || (has_more && !is_dir) {
        ReadPathStep::Reject
    } else if has_more {
        ReadPathStep::Descend
    } else {
        ReadPathStep::Found
    }
}

/// Classifies one segment while resolving an inventory prefix: the last segment is found; an intermediate regular file
/// means no descendant exists; an intermediate directory descends; anything else is invalid.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    is_last ==> out is Found,
    !is_last && is_file ==> out is Absent,
    !is_last && !is_file && is_dir ==> out is Descend,
    !is_last && !is_file && !is_dir ==> out is Invalid,
))]
pub(crate) fn inventory_path_step(is_last: bool, is_file: bool, is_dir: bool) -> InventoryPathStep {
    if is_last {
        InventoryPathStep::Found
    } else if is_file {
        InventoryPathStep::Absent
    } else if is_dir {
        InventoryPathStep::Descend
    } else {
        InventoryPathStep::Invalid
    }
}

/// Whether a Windows directory or file handle matches the expected kind and is not a reparse point.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_expected_kind && (attributes & reparse_flag == 0)))]
pub(crate) fn is_plain_windows_entry(is_expected_kind: bool, attributes: u32, reparse_flag: u32) -> bool {
    is_expected_kind && (attributes & reparse_flag == 0)
}

/// Whether two `(device, inode)` directory identities are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (expected.0 == observed.0 && expected.1 == observed.1)))]
pub(crate) fn is_same_identity(expected: (u64, u64), observed: (u64, u64)) -> bool {
    expected.0 == observed.0 && expected.1 == observed.1
}

/// Only an exhausted directory stream reports a clean end.
/// Preserve each read failure so the listing cannot certify a gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match read {
        Some(Ok(value)) => out == Ok::<Option<T>, E>(Some(value)),
        Some(Err(error)) => out == Err::<Option<T>, E>(error),
        None => out == Ok::<Option<T>, E>(None),
    },
))]
pub(crate) fn directory_read<T, E>(read: Option<Result<T, E>>) -> Result<Option<T>, E> {
    match read {
        Some(Ok(value)) => Ok(Some(value)),
        Some(Err(error)) => Err(error),
        None => Ok(None),
    }
}

/// An unknown directory entry type needs a metadata lookup without following symlinks.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> kind == unknown,
    out matches Some(file) ==> (file <==> kind == regular),
))]
pub(crate) fn regular_hint(kind: u32, unknown: u32, regular: u32) -> Option<bool> {
    if kind == unknown { None } else { Some(kind == regular) }
}

/// Whether a POSIX directory entry name is `.` or `..`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (
    (name@.len() == 1 && name@[0] == 46)
    || (name@.len() == 2 && name@[0] == 46 && name@[1] == 46)
)))]
#[allow(clippy::indexing_slicing, reason = "Exact slice lengths 1 and 2 are checked before indexing.")]
pub(crate) fn is_dot_entry(name: &[u8]) -> bool {
    (name.len() == 1 && name[0] == b'.')
        || (name.len() == 2 && name[0] == b'.' && name[1] == b'.')
}

/// Whether an opened directory handle for syncing is a real directory and not a symlink.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (is_dir && !is_symlink)))]
pub(crate) fn is_sync_dir_valid(is_dir: bool, is_symlink: bool) -> bool {
    is_dir && !is_symlink
}

/// A conditional deletion distinguishes a missing name from a newer generation.
/// Only the generation requested by the caller can supply completion metadata.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum TagState<T> {
    Missing,
    Conflict,
    Current(T),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (actual@ == expected@)))]
pub(crate) fn same_tag(actual: &str, expected: &str) -> bool {
    actual == expected
}

/// Only a different generation supplies its open file for a body read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same { None } else { Some(file) },
))]
pub(crate) fn changed_file<T>(same: bool, file: T) -> Option<T> {
    if same { None } else { Some(file) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Missing <==> observed is None,
    out is Conflict <==> (observed is Some && !observed->Some_0.0),
    out is Current <==> (observed is Some && observed->Some_0.0),
    out matches TagState::Current(meta) ==> observed == Some((true, meta)),
))]
pub(crate) fn tag_state<T>(observed: Option<(bool, T)>) -> TagState<T> {
    match observed {
        None => TagState::Missing,
        Some((false, _)) => TagState::Conflict,
        Some((true, meta)) => TagState::Current(meta),
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> TagState<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self is Current,
        out matches Some(meta) ==> self == TagState::Current(meta),
    ))]
    pub(crate) fn matching(self) -> Option<T> {
        match self {
            TagState::Current(meta) => Some(meta),
            TagState::Missing | TagState::Conflict => None,
        }
    }
}

/// A fork still needs its payload digest checked after the metadata check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (actual@ == expected@ && (length matches Some(n) ==> n == size)),
))]
pub(crate) fn fork_candidate(actual: &str, expected: &str, length: Option<u64>, size: u64) -> bool {
    same_tag(actual, expected) && matches_expected_length(length, size)
}

/// Whether an observed object size satisfies an optional expected length.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> match expected {
    Some(len) => len == actual,
    None => true,
}))]
pub(crate) fn matches_expected_length(expected: Option<u64>, actual: u64) -> bool {
    match expected {
        Some(len) => len == actual,
        None => true,
    }
}

/// Whether a raw xattr read length matches the fixed 48-byte object metadata size.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> length == METADATA_BYTES as isize))]
pub(crate) fn is_xattr_length_valid(length: isize) -> bool {
    length == METADATA_BYTES as isize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if same_parent { Some(value) } else { None },
))]
pub(crate) fn confirmed<T>(value: T, same_parent: bool) -> Option<T> {
    if same_parent { Some(value) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match ran {
        Ok(()) => out == Flush::Ran(Ok(())),
        Err(error) => out == if missing && root_present { Flush::Nowhere(error) } else { Flush::Ran(Err(error)) },
    },
))]
pub(crate) fn flush_result<E>(ran: Result<(), E>, missing: bool, root_present: bool) -> Flush<E> {
    match ran {
        Err(error) if missing && root_present => Flush::Nowhere(error),
        Ok(()) => Flush::Ran(Ok(())),
        Err(error) => Flush::Ran(Err(error)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> normal == Some(true),
))]
pub(crate) fn sync_scope(normal: Option<bool>) -> bool {
    matches!(normal, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match unsupported { Some(error) => out == Err(error), None => out == Ok(()) },
))]
pub(crate) fn probe_result<E>(unsupported: Option<E>) -> Result<(), E> {
    match unsupported { Some(error) => Err(error), None => Ok(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if exact { Some(raw) } else { None },
))]
pub(crate) fn metadata_extent<T>(raw: T, exact: bool) -> Option<T> {
    if exact { Some(raw) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures split == None ==> out == single,
        split matches Some(pair) ==> out == pair,
))]
pub(crate) fn path_pair<T>(split: Option<(T, T)>, single: (T, T)) -> (T, T) {
    match split { Some(pair) => pair, None => single }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !root && missing,
))]
pub(crate) fn optional_directory(root: bool, missing: bool) -> bool {
    missing && !root
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum Prefix<T> {
    Descend,
    Done(Option<T>),
    Reject,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    observed is None ==> out == Prefix::Done(None),
    observed matches Some((kind, file, directory)) ==> {
        &&& last ==> out == Prefix::Done(Some(kind))
        &&& !last && file ==> out == Prefix::Done(None)
        &&& !last && !file && directory ==> out is Descend
        &&& !last && !file && !directory ==> out is Reject
    },
))]
pub(crate) fn prefix_step<T>(observed: Option<(T, bool, bool)>, last: bool) -> Prefix<T> {
    let Some((kind, file, directory)) = observed else { return Prefix::Done(None) };
    match inventory_path_step(last, file, directory) {
        InventoryPathStep::Found => Prefix::Done(Some(kind)),
        InventoryPathStep::Absent => Prefix::Done(None),
        InventoryPathStep::Descend => Prefix::Descend,
        InventoryPathStep::Invalid => Prefix::Reject,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if matches_digest { Some(meta) } else { None },
))]
pub(crate) fn accepted_payload<T>(meta: T, matches_digest: bool) -> Option<T> {
    if matches_digest { Some(meta) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if created { Some(tag) } else { None },
))]
pub(crate) fn created_tag<T>(created: bool, tag: T) -> Option<T> {
    if created { Some(tag) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum PublicationStep<T> { Conflict, Durable(T), Ephemeral }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Conflict <==> !current,
    out is Ephemeral <==> current && staged is None,
    current ==> (staged matches Some(file) ==> out == PublicationStep::Durable(file)),
))]
pub(crate) fn publish_stage<T>(current: bool, staged: Option<T>) -> PublicationStep<T> {
    if !current { return PublicationStep::Conflict; }
    match staged {
        Some(file) => PublicationStep::Durable(file),
        None => PublicationStep::Ephemeral,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if regular && valid { Some(name) } else { None },
))]
pub(crate) fn child_name<T>(regular: bool, valid: bool, name: T) -> Option<T> {
    if regular && valid { Some(name) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !prior && !interrupted && certified,
))]
pub(crate) fn child_end(interrupted: bool, certified: bool, prior: bool) -> bool {
    child_listing_ended(child_interrupted(prior, interrupted), certified)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match step {
        ReadStep::End => out == Ok(None),
        ReadStep::Interrupted => out == Ok(Some(0usize)),
        ReadStep::Append(n) => out == Ok(Some(n)),
        ReadStep::Failed(error) => out == Err(error),
    },
))]
pub(crate) fn read_progress<E>(step: ReadStep<E>) -> Result<Option<usize>, E> {
    match step {
        ReadStep::End => Ok(None),
        ReadStep::Interrupted => Ok(Some(0)),
        ReadStep::Append(n) => Ok(Some(n)),
        ReadStep::Failed(error) => Err(error),
    }
}
