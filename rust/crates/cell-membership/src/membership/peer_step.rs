//! Which certified peer the member records admit, and as what. Verus area `peer_admission`.
//!
//! The certificate is judged before a record is read, and the record after the read settles.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a peer asks to be admitted as.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmitAs {
    /// A process that may write databases of its pool.
    Writer,
    /// A read follower or an analytical reader of its pool.
    Reader,
    /// A process that builds for its pool and writes no database.
    Worker,
    Control,
}

/// What a certificate says that its process is.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Certificate {
    Member,
    Follower,
    AnalyticalReader,
    Control,
    Other,
}

/// Where a certificate places its process, against where it asks.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Place {
    AnotherCell,
    /// Another pool of this cell, or one that holds no databases.
    AnotherPool,
    ThisPool,
    ControlPool,
}

/// What the peer's own record says that it is.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Recorded {
    /// The one record that names a key.
    Writer { same_key: bool },
    Worker,
    Follower,
    AnalyticalReader,
    Control,
}

/// Whether the certificate alone lets the peer's record be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match admit {
        AdmitAs::Writer | AdmitAs::Worker => place is ThisPool && certificate is Member,
        AdmitAs::Reader => place is ThisPool && (certificate is Follower || certificate is AnalyticalReader),
        AdmitAs::Control => place is ControlPool && certificate is Control,
    },
))]
pub fn may_look_up(admit: AdmitAs, place: Place, certificate: Certificate) -> bool {
    match (admit, place, certificate) {
        (AdmitAs::Writer | AdmitAs::Worker, Place::ThisPool, Certificate::Member) => true,
        (AdmitAs::Reader, Place::ThisPool, Certificate::Follower | Certificate::AnalyticalReader) => true,
        (AdmitAs::Control, Place::ControlPool, Certificate::Control) => true,
        _ => false,
    }
}

/// Whether the record of the peer, live or not when its read settled, admits it. The record of a writer names the key that
/// the certificate must prove; the other records name none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (live && match admit {
        AdmitAs::Writer => certificate is Member && (recorded matches Recorded::Writer { same_key } && same_key),
        AdmitAs::Reader => (certificate is Follower && recorded is Follower)
            || (certificate is AnalyticalReader && recorded is AnalyticalReader),
        AdmitAs::Worker => certificate is Member && recorded is Worker,
        AdmitAs::Control => certificate is Control && recorded is Control,
    }),
))]
pub fn admits(admit: AdmitAs, certificate: Certificate, recorded: Recorded, live: bool) -> bool {
    match (admit, certificate, recorded) {
        (AdmitAs::Writer, Certificate::Member, Recorded::Writer { same_key }) => live && same_key,
        (AdmitAs::Reader, Certificate::Follower, Recorded::Follower) => live,
        (AdmitAs::Reader, Certificate::AnalyticalReader, Recorded::AnalyticalReader) => live,
        (AdmitAs::Worker, Certificate::Member, Recorded::Worker) => live,
        (AdmitAs::Control, Certificate::Control, Recorded::Control) => live,
        _ => false,
    }
}

/// Whether the lease that an entry states still runs: before its end by the wall clock, and before the time that the lease
/// had left when it was read has passed. So a clock that is set back lengthens no lease.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now < expires_at && within_read)))]
pub fn lease_runs(expires_at: i64, now: i64, within_read: bool) -> bool {
    now < expires_at && within_read
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (now < valid_before && cell && pool && data && member && node && key),
))]
pub(crate) fn writer_identity(now: i64, valid_before: i64, cell: bool, pool: bool, data: bool,
    member: bool, node: bool, key: bool,) -> bool {
    now < valid_before && cell && pool && data && member && node && key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (live && place is ThisPool && cert is Member
        && (record is Worker || (record matches Recorded::Writer { same_key } && same_key))),
))]
pub(crate) fn admits_data(place: Place, cert: Certificate, record: Recorded, live: bool) -> bool {
    may_look_up(AdmitAs::Writer, place, cert)
        && (admits(AdmitAs::Writer, cert, record, live) || admits(AdmitAs::Worker, cert, record, live))
}
