//! What the fields of a deployment document admit.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum BucketIssue<'a> {
    Empty(&'a str),
    Shared { first: &'a str, second: &'a str, bucket: &'a str },
}

/// The letters that a provider admits in a name of its own.
#[derive(Clone, Copy)]
pub(super) enum Alphabet {
    /// An Azure storage account: lowercase letters and digits.
    Account,
    /// A container of Azure or a bucket of GCS: those of an account, and `-`, `_` and `.`.
    Bucket,
    /// A DynamoDB table: letters, digits, `_`, `-` and `.`.
    Table,
    /// A CloudWatch namespace: letters, digits, `.`, `-`, `_`, `/`, `#`, `:` and a space.
    Namespace,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn plain(byte: u8) -> bool {
    (b'a' <= byte && byte <= b'z') || (b'0' <= byte && byte <= b'9')
}

pub(super) open spec fn joins(byte: u8) -> bool { byte == b'-' || byte == b'_' || byte == b'.' }

pub(super) open spec fn has(alphabet: Alphabet, byte: u8) -> bool {
    let upper = b'A' <= byte && byte <= b'Z';
    match alphabet {
        Alphabet::Account => plain(byte),
        Alphabet::Bucket => plain(byte) || joins(byte),
        Alphabet::Table => plain(byte) || upper || joins(byte),
        Alphabet::Namespace => plain(byte) || upper || joins(byte)
            || byte == b'/' || byte == b'#' || byte == b':' || byte == b' ',
    }
}

pub(super) open spec fn spelled(alphabet: Alphabet, name: Seq<u8>, least: usize, most: usize) -> bool {
    &&& least <= name.len() <= most
    &&& forall|i: int| 0 <= i < name.len() ==> has(alphabet, #[trigger] name[i])
}

pub(super) open spec fn buckets_owned(roles: Seq<(&str, &str)>, end: int) -> bool {
    &&& forall|i: int| 0 <= i < end ==> (#[trigger] roles[i]).1@.len() > 0
    &&& forall|i: int, j: int| 0 <= i < j < end ==> (#[trigger] roles[i]).1@ != (#[trigger] roles[j]).1@
}
}

/// Report the first role without a bucket of its own, in document order.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => buckets_owned(roles@, roles@.len() as int),
        Some(BucketIssue::Empty(role)) => exists|i: int| 0 <= i < roles@.len()
            && buckets_owned(roles@, i) && (#[trigger] roles@[i]).0 == role && roles@[i].1@.len() == 0,
        Some(BucketIssue::Shared { first, second, bucket }) => exists|i: int, j: int| 0 <= i < j < roles@.len()
            && buckets_owned(roles@, j) && (#[trigger] roles@[i]).0 == first && (#[trigger] roles@[j]).0 == second
            && roles@[i].1@ == bucket@ && roles@[j].1@ == bucket@,
    },
))]
pub(super) fn bucket_issue<'a>(roles: &[(&'a str, &'a str)]) -> Option<BucketIssue<'a>> {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= roles@.len(),
            buckets_owned(roles@, at as int),
        decreases roles@.len() - at,
    ))]
    while at < roles.len() {
        let (role, bucket) = roles[at];
        if bucket.is_empty() {
            return Some(BucketIssue::Empty(role));
        }
        let mut prior = 0usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                prior <= at < roles@.len(),
                buckets_owned(roles@, at as int),
                roles@[at as int] == (role, bucket),
                bucket@.len() > 0,
                forall|i: int| 0 <= i < prior ==> (#[trigger] roles@[i]).1@ != bucket@,
            decreases at - prior,
        ))]
        while prior < at {
            if roles[prior].1 == bucket {
                return Some(BucketIssue::Shared { first: roles[prior].0, second: role, bucket });
            }
            prior += 1;
        }
        at += 1;
    }
    None
}

/// Logkeeper needs its own key in both regions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(same_primary || same_replica)))]
pub(super) fn separate_keys(same_primary: bool, same_replica: bool) -> bool {
    !same_primary && !same_replica
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> has(alphabet, byte)))]
pub(super) fn has_letter(alphabet: Alphabet, byte: u8) -> bool {
    let plain = (b'a' <= byte && byte <= b'z') || (b'0' <= byte && byte <= b'9');
    let upper = b'A' <= byte && byte <= b'Z';
    let joins = byte == b'-' || byte == b'_' || byte == b'.';
    match alphabet {
        Alphabet::Account => plain,
        Alphabet::Bucket => plain || joins,
        Alphabet::Table => plain || upper || joins,
        Alphabet::Namespace => plain || upper || joins || byte == b'/' || byte == b'#' || byte == b':' || byte == b' ',
    }
}

/// Whether `name` has from `least` to `most` bytes, all of the alphabet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> spelled(alphabet, name@, least, most)))]
pub(super) fn spells(alphabet: Alphabet, name: &[u8], least: usize, most: usize) -> bool {
    if name.len() < least || name.len() > most {
        return false;
    }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= name@.len(),
            least <= name@.len() <= most,
            forall|i: int| 0 <= i < next ==> has(alphabet, #[trigger] name@[i]),
        decreases name@.len() - next,
    ))]
    while next < name.len() {
        if !has_letter(alphabet, name[next]) {
            return false;
        }
        next += 1;
    }
    true
}

/// Whether a CloudWatch namespace is one that a customer may name: it is not blank, and CloudWatch keeps neither a leading
/// `:` nor the namespaces under `AWS/` for its customers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(blank || colon || aws)))]
pub(super) fn custom_namespace(blank: bool, colon: bool, aws: bool) -> bool {
    !blank && !colon && !aws
}

/// Whether the parts of a KMS key ARN name one key: none is empty, and the resource is `key/` with an id after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (partition > 0 && region > 0 && account > 0 && keyed && resource > 4),
))]
pub(super) fn names_key(partition: usize, region: usize, account: usize, resource: usize, keyed: bool) -> bool {
    partition > 0 && region > 0 && account > 0 && keyed && resource > 4
}

/// The whole milliseconds since 1970 of a time in microseconds, or `None` for a time before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> micros < 0,
    out matches Some(millis) ==> millis * 1000 <= micros && micros < millis * 1000 + 1000,
))]
pub(super) fn epoch_millis(micros: i64) -> Option<u64> {
    if micros < 0 { None } else { Some(micros as u64 / 1000) }
}

/// Whether each period of a recovery shipping is positive and its window holds at least one width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (width > 0 && shipper > 0 && bucket > 0 && width <= window),
))]
pub(super) fn periods_hold(width: u64, window: u64, shipper: u64, bucket: u64) -> bool {
    width > 0 && shipper > 0 && bucket > 0 && window >= width
}

/// Whether a recovery shipping names its pool, its class and a history root that a barrier prefix can be put under.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (pool > 0 && class > 0 && root > 0 && !slash)))]
pub(super) fn shipping_named(pool: usize, class: usize, root: usize, slash: bool) -> bool {
    pool > 0 && class > 0 && root > 0 && !slash
}

/// Whether a partner names the source Cell, its domain and both its buckets.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (cell > 0 && domain > 0 && history > 0 && keys > 0)))]
pub(super) fn source_named(cell: usize, domain: usize, history: usize, keys: usize) -> bool {
    cell > 0 && domain > 0 && history > 0 && keys > 0
}

/// Whether the source of a partner is another Cell: neither its domain nor its witness is the partner's own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(same_domain || same_witness)))]
pub(super) fn another_cell(same_domain: bool, same_witness: bool) -> bool {
    !same_domain && !same_witness
}

/// Whether a provider outside AWS has all that a process needs to reach the objects.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (owner && place && absolute_token && !blank_ca)))]
pub(super) fn provider_reached(owner: bool, place: bool, absolute_token: bool, blank_ca: bool) -> bool {
    owner && place && absolute_token && !blank_ca
}

/// How many distinct zones the keepers of a deployment need. Only the log of a local cell that names one zone is held by one
/// keeper alone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if local && named == 1 { 1usize } else { 3usize })))]
pub(super) fn least_zones(local: bool, named: usize) -> usize {
    if local && named == 1 { 1 } else { 3 }
}

/// Whether the zones that are distinct hold every member of a segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (distinct >= members)))]
pub(super) fn zones_suffice(distinct: usize, members: usize) -> bool {
    distinct >= members
}

/// A key directory moves with the cell only when it lies under the cell directory.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match relative { Ok(path) => path, Err(_) => absolute },
))]
pub(super) fn key_path_step<T, E>(relative: Result<T, E>, absolute: T) -> T {
    match relative {
        Ok(path) => path,
        Err(_) => absolute,
    }
}

pub(super) enum SourceIssue { Unnamed, Foreign }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !named || !dedicated { Err(SourceIssue::Unnamed) }
        else if !regional { Err(SourceIssue::Foreign) } else { Ok(()) },
))]
pub(super) fn partner_source(named: bool, dedicated: bool, regional: bool) -> Result<(), SourceIssue> {
    if !named || !dedicated {
        Err(SourceIssue::Unnamed)
    } else if !regional {
        Err(SourceIssue::Foreign)
    } else {
        Ok(())
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match result {
        Ok(real) => Ok(Some(real)),
        Err((missing, error)) => if missing { Ok(None) } else { Err(error) },
    },
))]
pub(super) fn resolved_part<T, E>(result: Result<T, (bool, E)>) -> Result<Option<T>, E> {
    match result {
        Ok(real) => Ok(Some(real)),
        Err((true, _)) => Ok(None),
        Err((false, error)) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if ed25519 { Some(key) } else { None },
))]
pub(super) fn signer<T>(key: T, ed25519: bool) -> Option<T> {
    if ed25519 { Some(key) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> millis > 0,
))]
pub(super) fn quiet_window(millis: u64) -> bool {
    millis != 0
}
