//! Which change of a recovery witness record moves it forward.
//!
//! The witness admits one loss of a serving writer generation, and only one that names the newest certified cut of the Cell. It
//! lets that loss renew its reader grant, always to a later expiry that has not passed (`grant_step`). A database's newest
//! certificate publication gives way only to one of the same bucket class that covers no less and expires no earlier
//! (`publication_advances`), so an expired newest publication rules out every older one. A put whose reply was lost counts as applied only when the item reads back at the version that
//! put would have given it, holding its exact bytes (`next_version`, `put_landed`).
//!
//! The admitted loss retires the writer generation that it expected, while its reader grant runs (`retires`). A family revision
//! is written only after its committed predecessor (`revision_follows`), a Cell publication only over an older barrier and never
//! once a loss is admitted (`publication_step`), so the newest cut stays the one that the loss names. A restore exposure moves only
//! to a later family revision (`exposure_step`).
//!
//! A page of recovery buckets takes a bucket once, only while its epoch is free and nothing that expires by its expiry was
//! destroyed there (`bucket_registration`). A bucket leaves the page once (`bucket_closure`), and its floor only rises
//! (`bucket_floor`).
//!
//! `verification/verus/witness_record` mounts this file. The link area of the same name binds the family journal and the
//! exposure to Lean `RTDB.Erase.FamilyHead`, and publication, loss admission and tenure coverage to `RTDB.System.RegionReturn`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the witness does with a loss decision against a serving writer generation.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum GrantStep {
    /// The first loss of this generation is recorded with its reader grant.
    Admit,
    /// The recorded loss extends its grant.
    Renew,
    /// The loss names a cut that is not the newest one.
    Outdated,
    Refuse,
}

/// What the witness does with a certified cut of a whole Cell.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: witness_record
pub enum PublicationStep {
    Publish,
    /// The Cell has a cut of this barrier or of a later one.
    Stale,
    /// A loss of the Cell is admitted or settled.
    Lost,
}

/// What the witness does with a restore exposure when one is registered for the same loss, source, cut and replacement.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: witness_record
pub enum ExposureStep {
    /// The registered one is this one.
    Keep,
    /// The exposure moves to a later family revision.
    Move,
    Refuse,
}

/// What the witness does with a request on a page of recovery buckets.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PageStep {
    /// The page already says what the request asks for.
    Keep,
    Write,
    Refuse,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeaderRevision {
    ZeroPredecessor,
    Exhausted,
    Next(u64),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeaderLayout {
    Invalid,
    First,
    Later(u64),
}

/// A later tip proves the revision closed but cannot say which preparation won it.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JournalRead<T> {
    Pending,
    Missing,
    Current(T),
    Earlier(u64),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Resolution {
    WrongRevision,
    Committed,
    Superseded,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TenureCheck {
    Foreign,
    Outside,
    Covered,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: witness_record = RTDB.System.RegionReturn.certifiesCut
pub open spec fn certifies_cut(same_domain: bool, proven: u128, requested: u128, holds: bool) -> bool {
    same_domain && proven == requested && holds
}

pub open spec fn natural(at: Option<u64>) -> Option<nat> {
    match at { Some(at) => Some(at as nat), None => None }
}

/// `revision` is the one that a journal takes after `last`, and one is the first.
// lean-link: witness_record = RTDB.Erase.FamilyHead.advance
pub open spec fn follows(last: Option<nat>, revision: nat) -> bool {
    match last { Some(last) => revision == last + 1, None => revision == 1 }
}

// lean-link: witness_record = RTDB.Erase.FamilyHead.Decided
pub open spec fn decided_spec(last: Option<nat>, revision: nat) -> bool {
    match last { Some(tip) => 0 < revision && revision <= tip, None => false }
}

// lean-link: witness_record = RTDB.Erase.FamilyHead.Won
pub open spec fn winner_matches(observed: nat, revision: nat, same: bool) -> bool {
    observed == revision && same
}

/// `unheld` says that the record holds no loss yet, `newest` that the loss names the newest certified cut of the Cell.
// lean-link: witness_record = RTDB.System.RegionReturn.declares
pub open spec fn declares(unheld: bool, newest: bool) -> bool {
    unheld && newest
}

/// `lost` says that a loss is admitted or settled, `latest` and `next` are barriers.
// lean-link: witness_record = RTDB.System.RegionReturn.published
pub open spec fn published(lost: bool, latest: Option<nat>, next: nat) -> PublicationStep {
    if lost {
        PublicationStep::Lost
    } else {
        match latest {
            Some(latest) => if latest < next { PublicationStep::Publish } else { PublicationStep::Stale },
            None => PublicationStep::Publish,
        }
    }
}

/// `same` says that both exposures observed one family identity, `held` and `observed` are the revisions that they observed.
// lean-link: witness_record = RTDB.Erase.FamilyHead.registerExposure
pub open spec fn exposed(same: bool, held: nat, observed: nat) -> ExposureStep {
    if same { ExposureStep::Keep } else if held < observed { ExposureStep::Move } else { ExposureStep::Refuse }
}

} // verus!

/// The step for a loss that expects the writer generation `expected` and asks for a grant until `until`, at the witness
/// time `now`. `held` is the loss the record already holds: whether it is this one, and until when its grant runs. `newest` says that
/// the loss names the newest certified cut of the Cell. A fence over another cut would bring back no database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Admit <==> serving == expected && now < until && declares(held is None, newest),
        out is Outdated <==> serving == expected && now < until && held is None && !newest,
        out is Renew <==> serving == expected && now < until && (held matches Some(held) && held.0 && held.1 < until),
))]
pub fn grant_step(
    serving: u64, expected: u64, held: Option<(bool, i64)>, newest: bool, until: i64, now: i64,
) -> GrantStep {
    if serving != expected || now >= until {
        return GrantStep::Refuse;
    }
    match held {
        None => if newest { GrantStep::Admit } else { GrantStep::Outdated },
        Some((same_loss, held_until)) => {
            if same_loss && held_until < until { GrantStep::Renew } else { GrantStep::Refuse }
        }
    }
}

/// Whether a publication that expires at `next.0` and covers the position `next.1` may replace the newest one, `held`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_class && held.0 <= next.0 && held.1 <= next.1),
))]
pub fn publication_advances(same_class: bool, held: (i64, u64), next: (i64, u64)) -> bool {
    same_class && next.0 >= held.0 && next.1 >= held.1
}

/// The version a put gives an item it observed at `observed`: one for an absent item, else the next. `None` at the last.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> observed == Some(u64::MAX),
        out matches Some(next) ==> next == (match observed { None => 0, Some(version) => version as int }) + 1,
))]
pub fn next_version(observed: Option<u64>) -> Option<u64> {
    match observed {
        None => Some(1),
        Some(version) => if version == u64::MAX { None } else { Some(version + 1) },
    }
}

/// Only an absent predecessor can start a family at revision one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ZeroPredecessor <==> previous == Some(0u64),
        out is Exhausted <==> previous == Some(u64::MAX),
        out matches HeaderRevision::Next(next) ==> follows(natural(previous), next as nat),
))]
pub fn header_revision(previous: Option<u64>) -> HeaderRevision {
    if let Some(0) = previous {
        return HeaderRevision::ZeroPredecessor;
    }
    match next_version(previous) {
        Some(next) => HeaderRevision::Next(next),
        None => HeaderRevision::Exhausted,
    }
}

/// Only a later header carries a predecessor digest. Its revision follows from the witnessed number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Invalid <==> revision == 0 || revision != expected,
        out is First <==> revision == 1 && expected == 1,
        out matches HeaderLayout::Later(last) ==> 0 < last && follows(Some(last as nat), revision as nat),
))]
pub fn header_layout(revision: u64, expected: u64) -> HeaderLayout {
    if revision != expected || revision == 0 { HeaderLayout::Invalid }
    else if revision == 1 { HeaderLayout::First }
    else { HeaderLayout::Later(revision - 1) }
}

/// Whether a put that would have written the version `next` landed, though its reply was lost. `read` is the item as a
/// later strongly consistent read found it: its version, and whether it holds the bytes of the put. `None` stands for an
/// absent item and for a read that failed too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (read == Some((next, true)))))]
// lean-link: witness_record = RTDB.Erase.FamilyHead.confirmsPut
pub fn put_landed(next: u64, read: Option<(u64, bool)>) -> bool {
    match read {
        Some((version, same_bytes)) => version == next && same_bytes,
        None => false,
    }
}

/// Whether `revision` is the one that a journal takes after `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == follows(natural(last), revision as nat)))]
pub fn revision_follows(last: Option<u64>, revision: u64) -> bool {
    match next_version(last) {
        Some(next) => next == revision,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decided_spec(natural(last), revision as nat),
))]
pub fn decided(last: Option<u64>, revision: u64) -> bool {
    match last {
        Some(tip) => revision != 0 && tip >= revision,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Pending) == predecessor,
    (out is Missing) == (!predecessor && !(live matches Some((_, tip)) && 0 < revision && revision <= tip)),
    out matches JournalRead::Current(head) ==> live == Some((head, revision)) && revision > 0,
    out matches JournalRead::Earlier(at) ==> at == revision && (live matches Some((_, tip)) && 0 < at < tip),
))]
pub fn journal_read<T>(live: Option<(T, u64)>, revision: u64, predecessor: bool) -> JournalRead<T> {
    if predecessor { return JournalRead::Pending; }
    match live {
        None => JournalRead::Missing,
        Some((head, tip)) => {
            if !decided(Some(tip), revision) { JournalRead::Missing }
            else if tip == revision { JournalRead::Current(head) }
            else { JournalRead::Earlier(revision) }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is WrongRevision) == (at != revision),
    (out is Committed) == winner_matches(at as nat, revision as nat, same),
    (out is Superseded) == (at == revision && !same),
))]
pub fn resolution(at: u64, revision: u64, same: bool) -> Resolution {
    if at != revision { Resolution::WrongRevision }
    else if same { Resolution::Committed }
    else { Resolution::Superseded }
}

/// Only the journal can settle an advance. An acknowledgement with no entry is a protocol fault.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    read matches Some(winner) ==> out == Ok(winner),
    read is None ==> (reply matches Err(error) ==> out == Err(Some(error))),
    (out == Err(None)) == (read is None && reply is Ok),
))]
pub fn after_advance<T, E>(reply: Result<(), E>, read: Option<T>) -> Result<T, Option<E>> {
    match read {
        Some(winner) => Ok(winner),
        None => match reply {
            Err(error) => Err(Some(error)),
            Ok(()) => Err(None),
        },
    }
}

/// Whether a loss that expects the writer generation `expected` retires the generation `serving` at the witness time `now`.
/// `same_grant` says that the record holds this loss with this grant, which runs until `until`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (serving == expected && same_grant && now < until)))]
pub fn retires(serving: u64, expected: u64, same_grant: bool, until: i64, now: i64) -> bool {
    serving == expected && same_grant && now < until
}

/// The step for a Cell publication at the barrier `next` over the latest one, at the barrier `latest`, as `published` says.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == published(lost, natural(latest), next as nat)))]
pub fn publication_step(lost: bool, latest: Option<u64>, next: u64) -> PublicationStep {
    if lost {
        return PublicationStep::Lost;
    }
    match latest {
        Some(latest) => if latest < next { PublicationStep::Publish } else { PublicationStep::Stale },
        None => PublicationStep::Publish,
    }
}

/// Only a retry for the already named replacement can reach this comparison.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (cut && region && fence)))]
// lean-link: witness_record = RTDB.Erase.FamilyHead.sameExposure
pub fn same_exposure(cut: bool, region: bool, fence: bool) -> bool {
    fence && cut && region
}

/// The step for a restore exposure over the registered one, as `exposed` says.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == exposed(same, held as nat, observed as nat)))]
pub fn exposure_step(same: bool, held: u64, observed: u64) -> ExposureStep {
    if same {
        ExposureStep::Keep
    } else if held < observed {
        ExposureStep::Move
    } else {
        ExposureStep::Refuse
    }
}

/// The step for the registration of a bucket. `registered` is the live record of exactly this bucket: whether it has the
/// policy window that the request names. `epoch_held` says that a live bucket of the database has the same epoch, and
/// `closed` that a bucket which expired no earlier was destroyed on the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> registered == Some(true),
        out is Write <==> registered is None && !epoch_held && !closed,
))]
pub fn bucket_registration(registered: Option<bool>, epoch_held: bool, closed: bool) -> PageStep {
    match registered {
        Some(true) => PageStep::Keep,
        Some(false) => PageStep::Refuse,
        None => if epoch_held || closed { PageStep::Refuse } else { PageStep::Write },
    }
}

/// The step for the closure of a destroyed bucket. `registered` says that exactly this bucket is live on the page, and the
/// other two are those of `bucket_registration`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> !epoch_held && closed,
        out is Write <==> registered && (epoch_held || !closed),
))]
pub fn bucket_closure(registered: bool, epoch_held: bool, closed: bool) -> PageStep {
    if !epoch_held && closed {
        PageStep::Keep
    } else if registered {
        PageStep::Write
    } else {
        PageStep::Refuse
    }
}

/// The step for the restorable floor `floor` over `held`, the floor of the live bucket, `None` when it is not live.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Refuse <==> held is None,
        out is Write <==> (held matches Some(held) && held < floor),
))]
pub fn bucket_floor(held: Option<u64>, floor: u64) -> PageStep {
    match held {
        None => PageStep::Refuse,
        Some(held) => if held < floor { PageStep::Write } else { PageStep::Keep },
    }
}

/// A statement covers both endpoints, but only for the writer epoch it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (stated == requested && first <= cut && cut <= through),
))]
pub(super) fn tenure_holds(stated: u64, requested: u64, first: u64, through: u64, cut: u64) -> bool {
    stated == requested && first <= cut && cut <= through
}

/// Keep exactly the half-open span shared by the accepted signers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == (if held.0 >= next.0 { held.0 } else { next.0 }),
    out.1 == (if held.1 <= next.1 { held.1 } else { next.1 }),
))]
pub(super) fn tenure_intersection(held: (u64, u64), next: (u64, u64)) -> (u64, u64) {
    let start = if held.0 < next.0 { next.0 } else { held.0 };
    let end = if held.1 > next.1 { next.1 } else { held.1 };
    (start, end)
}

/// Admit exactly one complete statement with an ordered tenure interval.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if finished && base <= through { Some(statement) } else { None }),
))]
pub(super) fn statement_step<T>(finished: bool, base: u64, through: u64, statement: T) -> Option<T> {
    if finished && base <= through { Some(statement) } else { None }
}

/// An authenticated tenure may cover cuts only in the database and storage domain it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_domain && proven == requested),
))]
pub(super) fn tenure_named(same_domain: bool, proven: u128, requested: u128) -> bool {
    proven == requested && same_domain
}

/// Check the identity first so that a foreign interval cannot describe this database's cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Foreign <==> (!same_domain || proven != requested),
    out is Outside <==> (same_domain && proven == requested && !holds),
    out is Covered <==> certifies_cut(same_domain, proven, requested, holds),
))]
pub(super) fn check_tenure(same_domain: bool, proven: u128, requested: u128, holds: bool) -> TenureCheck {
    if !tenure_named(same_domain, proven, requested) {
        TenureCheck::Foreign
    } else if holds {
        TenureCheck::Covered
    } else {
        TenureCheck::Outside
    }
}

/// An accepted span stands despite other refusals.
/// Without one, return the last refusal, or no error detail for an empty witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    proven matches Some(span) ==> out == Ok(span),
    proven is None ==> out == Err(refused),
))]
pub(super) fn tenure_result_step<T, E>(proven: Option<T>, refused: Option<E>) -> Result<T, Option<E>> {
    match proven {
        Some(span) => Ok(span),
        None => Err(refused),
    }
}
