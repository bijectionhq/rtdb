//! What a pass over the recovery images and buckets of a Cell decides, without its I/O: whether the image of a parked database
//! still serves, which database an operator is told of, in which order a bucket comes to be, and which periods keep the images
//! alive. `verification/verus/region_pass` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The image that the witness has for the exact checkpoint of a parked database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Held {
    /// There is none, or no import would accept it now.
    Nothing,
    /// An import accepts it now. `due`: a later bucket has begun, or an erase that kept imports from it has ended, so a
    /// newer image is wanted.
    Serves { due: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Park {
    /// Certify the image that is held.
    Keep,
    /// Seat the database once, so that its next park makes an image.
    Refresh,
    /// This pass certifies nothing for the database.
    Uncovered,
}

/// The first look at a parked database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> held == (Held::Serves { due: false }),
        !(out is Uncovered),
))]
pub fn park_first(held: Held) -> Park {
    match held {
        Held::Serves { due: false } => Park::Keep,
        Held::Serves { due: true } | Held::Nothing => Park::Refresh,
    }
}

/// The look after the refresh. What the refresh answered takes no part, because its answer can be lost and it can fail after
/// the park. Only an image that is there now counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> held is Serves,
        out is Uncovered <==> held is Nothing,
))]
pub fn park_refreshed(held: Held) -> Park {
    match held {
        Held::Serves { .. } => Park::Keep,
        Held::Nothing => Park::Uncovered,
    }
}

/// What the loss of the region would find of one database after a pass.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Image {
    /// This pass confirmed it in both regions. `open_erase`: an erase of whole rows is open in it, so no import accepts it yet.
    Certified { open_erase: bool },
    /// It is from an earlier pass. `accepted`: whether an import would accept it now, or `None` where that is not known.
    Kept { accepted: Option<bool> },
    /// There is none. `again`: there was none after the pass before either.
    Missing { again: bool },
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Tell {
    /// The database can be imported, up to the cut of this pass.
    Nothing,
    /// It can be imported from an older cut only, or a later pass has to say.
    Late,
    /// A loss of the region would bring nothing of it back.
    Incident,
}

/// `accepted` is the check that an import makes, asked now. An answer that is not known never counts as an accepted image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nothing <==> image == (Image::Certified { open_erase: false }),
        out is Incident <==> image == (Image::Kept { accepted: Some(false) }) || image == (Image::Missing { again: true }),
))]
pub fn tell(image: Image) -> Tell {
    match image {
        Image::Certified { open_erase: false } => Tell::Nothing,
        Image::Kept { accepted: Some(false) } | Image::Missing { again: true } => Tell::Incident,
        Image::Certified { open_erase: true } | Image::Kept { accepted: Some(true) | None } | Image::Missing { again: false } =>
            Tell::Late,
    }
}

/// What a bucket still needs before an image can be sealed in it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Needs {
    /// Its keys, in the key homes of both regions.
    Keys,
    /// Its registration in the witness.
    Registration,
    Nothing,
}

/// `keys`: both regions answered in this pass that they hold every key of the bucket.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Registration <==> !registered && keys,
        out is Nothing <==> registered,
))]
pub fn bucket_needs(registered: bool, keys: bool) -> Needs {
    if registered {
        Needs::Nothing
    } else if keys {
        Needs::Registration
    } else {
        Needs::Keys
    }
}

/// How long the keys of a bucket may outlive its expiry before an operator is told, in microseconds.
pub const OVERDUE_AFTER: u64 = 24 * 60 * 60 * 1_000_000;

/// Whether an operator is told that the keys of a bucket are still there. `earliest` is the earliest time that it can be now, so
/// a clock that can't tell gives no alarm.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (earliest - expires_at >= limit),
))]
pub fn overdue(expires_at: i64, earliest: i64, limit: u64) -> bool {
    earliest as i128 - expires_at as i128 >= limit as i128
}

/// Whether two passes fit into the time that a bucket lives after its width has ended. An image is never older than two
/// passes, so it is then replaced before its keys end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (2 * pass < window - width),
))]
pub fn image_outlives(pass: u64, width: u64, window: u64) -> bool {
    if window <= width {
        return false;
    }
    let lives = window - width;
    pass < lives / 2 + lives % 2
}

/// Whether a pass over the buckets comes at least once in each width, so that the next bucket exists before it begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < pass < width),
))]
pub fn successor_in_time(pass: u64, width: u64) -> bool {
    0 < pass && pass < width
}

/// A period beyond the microsecond counter cannot fit into any bucket.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        nanos / 1_000 <= u64::MAX ==> out == nanos / 1_000,
        nanos / 1_000 > u64::MAX ==> out == u64::MAX,
))]
pub fn period_micros(nanos: u128) -> u64 {
    let whole = nanos / 1_000;
    if whole <= u64::MAX as u128 { whole as u64 } else { u64::MAX }
}

/// A lifecycle period shorter than one microsecond still consumes one microsecond of the successor's width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= 1, out >= period, out == 1 || out == period,
))]
fn lifecycle_tick(period: u64) -> u64 {
    if period == 0 { 1 } else { period }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (lifecycle_ns > 0 && shipper_ns > 0),
))]
fn periods_set(lifecycle_ns: u128, shipper_ns: u128) -> bool {
    lifecycle_ns != 0 && shipper_ns != 0
}

/// Both jobs must tick and the successor must be ready before the next width begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        lifecycle_ns > 0 && shipper_ns > 0 && width > 1
        && lifecycle_ns / 1_000 < width && width + 2 * (shipper_ns / 1_000) < window
    ),
))]
pub fn cadence_covers(lifecycle_ns: u128, shipper_ns: u128, width: u64, window: u64) -> bool {
    if !periods_set(lifecycle_ns, shipper_ns) {
        return false;
    }
    let period = period_micros(lifecycle_ns);
    successor_in_time(lifecycle_tick(period), width)
        && image_outlives(period_micros(shipper_ns), width, window)
}

/// A pass can advance only the floor of its own database and only strictly.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owner == database && retained > registered),
))]
pub fn raise_floor(owner: u128, database: u128, registered: u64, retained: u64) -> bool {
    owner == database && registered < retained
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_database_that_a_loss_would_not_bring_back_is_an_incident() {
        assert_eq!(tell(Image::Certified { open_erase: false }), Tell::Nothing);
        for late in [
            Image::Certified { open_erase: true }, Image::Kept { accepted: Some(true) }, Image::Kept { accepted: None },
            Image::Missing { again: false },
        ] {
            assert_eq!(tell(late), Tell::Late, "{late:?}");
        }
        for lost in [Image::Kept { accepted: Some(false) }, Image::Missing { again: true }] {
            assert_eq!(tell(lost), Tell::Incident, "{lost:?}");
        }
    }

    #[test]
    fn an_operator_hears_of_keys_that_outlived_their_expiry_by_a_day() {
        let day = i64::try_from(OVERDUE_AFTER).unwrap();
        assert!(!overdue(10, 10 + day - 1, OVERDUE_AFTER) && overdue(10, 10 + day, OVERDUE_AFTER));
        assert!(!overdue(i64::MAX, i64::MIN, OVERDUE_AFTER) && overdue(i64::MIN, i64::MAX, OVERDUE_AFTER));
    }

    #[test]
    fn an_old_park_image_is_kept_only_when_the_refresh_brought_no_newer_one() {
        assert_eq!(park_first(Held::Serves { due: false }), Park::Keep);
        assert_eq!(park_first(Held::Serves { due: true }), Park::Refresh);
        assert_eq!(park_first(Held::Nothing), Park::Refresh);
        assert_eq!(park_refreshed(Held::Serves { due: true }), Park::Keep);
        assert_eq!(park_refreshed(Held::Nothing), Park::Uncovered);
    }
}
