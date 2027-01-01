//! Through which erase the ledger of a database is settled, as one marker for each settled entry, and which roots of the family
//! hold nothing of those erases.
//!
//! The marker adds something and takes nothing away: every entry of the ledger stays, and so does every closed unit. No marker
//! says that nothing is settled. Ordered retirement ([`crate::retirement`]) forgets, and this does not.
//!
//! The newest marker that opens counts. One whose writer stopped before it published its key opens for nobody. It does not
//! count, and the review of its erase is made again under another name. A marker that opens and has no body, belongs to another
//! family or does not follow the one before it is refused. Nobody takes it for "nothing is kept".
//!
//! It lies in the erase ledger, so its admission announces it, the mark that ends the erases of a database refuses it, and the
//! disposal lists it ([`rtdb_unit_contract::writer_kind::WriterKind::EraseLedger`]). A review that slept past the disposal
//! stores nothing.
//!
//! Nothing ships a marker to the recovery region. So a database that is opened from a recovery point finds none, and takes
//! nothing for settled that its older roots may still hold.

use bytes::Bytes;
use rtdb_unit_contract::{error::Error as BlobError, key::ObjectKey};
use rtdb_lineage::{Inherits, NamedRoot};
use rtdb_unit_store::lineage;
use rtdb_store::ObjectRead;
use rtdb_unit_contract::scoped_path::ScopedObjectPath;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::format_tag;
use {rtdb_value::error::Result, rtdb_storage_encoding::ordered_hex::{parse_simple_uuid, parse_u64_hex16}};
use serde::{Deserialize, Serialize};
use std::{collections::{BTreeMap, BTreeSet}, ops::ControlFlow};
use uuid::Uuid;

use crate::{ledger_storage::{corrupt, fresh, put_unit}, retirement::window::following};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod family;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod opening;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod page;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod roots;

pub use family::{Joined, all_answered, second_reading};
pub use order::{Review, Settled, Step};
pub use roots::{Kept, NoOlderUploads, Root, RootPastErases};

const MARKER: &[u8] = format_tag::named(b"rtdb/settled-erase/v1\0");

/// The body of a marker.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    /// The database whose ledger holds the erase.
    issuer: [u8; 16],
    /// The position and the number of the settled entry, as in the name.
    entry: (u64, u64),
    /// The same of the marker that this review went on from.
    before: Option<(u64, u64)>,
    /// What is known of the roots of each database that the review knew and that had not ended.
    kept: BTreeMap<[u8; 16], Kept>,
}

/// The newest marker of a ledger.
pub(crate) struct Marked {
    pub(crate) settled: Settled,
    kept: BTreeMap<[u8; 16], Kept>,
}

/// The roots of one database that the review of an erase read and found clean of it.
pub struct ReadRoots {
    database: Uuid,
    read: Option<(Vec<Root>, NoOlderUploads)>,
}

impl ReadRoots {
    pub fn of(database: Uuid, roots: Vec<Root>, uploads: NoOlderUploads) -> Self { Self { database, read: Some((roots, uploads)) } }

    /// A database whose images the review did not read. The marker names it all the same, so that nobody judges it by its birth.
    pub fn unread(database: Uuid) -> Self { Self { database, read: None } }

    pub fn database(&self) -> Uuid { self.database }
}

/// The directory of `issuer`'s markers in `domain`.
pub(crate) fn directory(domain: &str, issuer: Uuid) -> Result<ScopedObjectPath> {
    Ok(ScopedObjectPath::new(format!("data/{domain}/erase-ledger/settled"), issuer)?)
}

/// The inverted position, the number, and what tells two markers of one entry apart.
fn name(settled: Settled, marker: Uuid) -> String { format!("{:016x}.{:016x}.{}", !settled.through, settled.entries, marker.simple()) }

fn parse(directory: &ScopedObjectPath, key: &ObjectKey) -> Result<Settled> {
    let read = |name: &str| {
        let mut parts = name.split('.');
        let settled = Settled { through: !parse_u64_hex16(parts.next()?)?, entries: parse_u64_hex16(parts.next()?)? };
        parse_simple_uuid(parts.next()?)?;
        parts.next().is_none().then_some(settled)
    };
    directory.name(key.as_str()).and_then(read)
        .ok_or_else(|| corrupt(format!("Unexpected name of a settled erase {}", key.as_str())))
}

/// The body of the marker `key` of `issuer`, whose name says `settled`.
fn opened(key: &ObjectKey, issuer: Uuid, settled: Settled, bytes: &[u8]) -> Result<Marked> {
    let body = format_tag::body(MARKER, bytes).ok_or_else(|| corrupt(format!("{key} is no marker of a settled erase")))?;
    let marker: Marker = rtdb_storage_encoding::cbor_record::decode(body).map_err(corrupt)?;
    if marker.issuer != *issuer.as_bytes() || marker.entry != (settled.through, settled.entries) {
        return Err(corrupt(format!("{key} is the marker of another settled erase")));
    }
    if following(marker.before, settled.through, settled.entries).is_none() {
        return Err(corrupt(format!("{key} does not follow the marker before it")));
    }
    Ok(Marked { settled, kept: marker.kept })
}

/// Every marker under `directory` with what its name says, the newest entry first.
async fn named_markers(store: &UnitStore, directory: &ScopedObjectPath) -> Result<Vec<(Settled, ObjectKey)>> {
    let mut named = Vec::new();
    for object in store.list(Some(directory.key())).await? { named.push((parse(directory, &object.key)?, object.key)); }
    named.sort_by_key(|(settled, _)| std::cmp::Reverse(settled.through));
    Ok(named)
}

/// The newest marker of `issuer` that opens, or `None` where no erase of it is known to be settled.
pub(crate) async fn newest(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<Option<Marked>> {
    for (settled, key) in named_markers(store, &directory(domain, issuer)?).await? {
        match store.read_object(&key, ObjectRead::Fresh).await {
            Ok(bytes) => return opened(&key, issuer, settled, &bytes).map(Some),
            Err(BlobError::UnitKeyMissing { .. } | BlobError::KeyPunctured { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(None)
}

/// How far the ledger of `issuer` is settled. `None` says that no erase of it is known to be.
pub async fn frontier(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<Option<Settled>> {
    Ok(newest(store, domain, issuer).await?.map(|marked| marked.settled))
}

impl Marked {
    /// What is known of the roots of `database`. The marker names each database of the family that its review knew. So one that
    /// it does not name was born since, and it is judged by the root that its birth names, which another database published.
    ///
    /// It does not name one that had ended either, and such a one can own a birth root on the way: a fork of a fork borrows the
    /// catalog of its parent, which can end first. The birth of the ended one then answers. The answer stays right, since each
    /// review judges every root that a living database reads, a borrowed one among them. A fork that was born after the review
    /// has its root from a database that the review judged.
    pub(crate) async fn kept_of(&self, store: &UnitStore, database: Uuid) -> Result<Kept> {
        match self.kept.get(database.as_bytes()) {
            Some(kept) => Ok(kept.clone()),
            None => self.kept_from_birth(store, database).await,
        }
    }

    /// [`Self::kept_of`] for a database that the marker does not name.
    async fn kept_from_birth(&self, store: &UnitStore, database: Uuid) -> Result<Kept> {
        let mut born = database;
        let mut seen = BTreeSet::new();
        while seen.insert(born) {
            let root = match birth_root(lineage::lineage(store, born).await?.born_of.map(|parent| parent.born_on.source)) {
                ControlFlow::Continue(root) => root,
                ControlFlow::Break(kept) => return Ok(kept),
            };
            if let Some(kept) = self.kept.get(root.owner.as_bytes()) {
                return Ok(Kept::born(kept.admits(&Root { at: root.at, digest: root.digest })));
            }
            born = root.owner;
        }
        Err(corrupt(format!("The births of {database} lead back to {born}")))
    }
}

/// The root that a birth names, or what is known of a database whose birth names none.
fn birth_root(source: Option<Inherits>) -> ControlFlow<Kept, NamedRoot> {
    match source {
        Some(Inherits::Root(root)) => ControlFlow::Continue(root),
        Some(Inherits::Nothing) => ControlFlow::Break(Kept::born(true)),
        Some(Inherits::Unstated) | None => ControlFlow::Break(Kept::born(false)),
    }
}

/// What the next marker says of the roots of `database`, from what stands `before` it and what its review `read`.
async fn kept_after(
    store: &UnitStore, before: Option<&Marked>, database: Uuid, read: Option<(Vec<Root>, NoOlderUploads)>,
) -> Result<Kept> {
    Ok(match (before, read) {
        (_, None) => Kept::born(false),
        // No erase came before the first one.
        (None, Some((roots, uploads))) => roots::carried(&Kept::born(true), &roots, uploads),
        (Some(before), Some((roots, uploads))) => roots::carried(&before.kept_of(store, database).await?, &roots, uploads),
    })
}

/// Raises what stands by the entry that `review` finished, with a marker through `marking`, a writer under the issuer's
/// publication keyring that the caller publishes afterwards. `family` tells of each database of the family that has not ended.
/// Answers what stands then. A review that lacks a reading, or whose entry is not the next one, raises nothing.
///
/// The review looked at its own erase only. So a root counts for the marker if the marker before it admits the root too.
pub async fn raise(
    store: &UnitStore, marking: &UnitStore, domain: &str, issuer: Uuid, review: Review, family: Vec<ReadRoots>,
) -> Result<Option<Settled>> {
    let before = newest(store, domain, issuer).await?;
    let standing = before.as_ref().map(|marked| marked.settled);
    let Some(next) = order::raised(standing, review) else { return Ok(standing) };
    let mut kept = BTreeMap::new();
    for ReadRoots { database, read } in family {
        kept.insert(*database.as_bytes(), kept_after(store, before.as_ref(), database, read).await?);
    }
    let marker = Marker {
        issuer: *issuer.as_bytes(), entry: (next.through, next.entries),
        before: standing.map(|before| (before.through, before.entries)), kept,
    };
    let mut bytes = MARKER.to_vec();
    ciborium::into_writer(&marker, &mut bytes).map_err(corrupt)?;
    let marker = fresh(marking.keys().entropy().as_ref())?;
    put_unit(marking, directory(domain, issuer)?.object(name(next, marker))?, Bytes::from(bytes)).await?;
    Ok(Some(next))
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOMAIN: &str = "test";
    const ISSUER: Uuid = Uuid::from_u128(1);

    fn finished(position: u64, number: u64) -> Review {
        [Step::Receipt, Step::Sources, Step::Images, Step::Family].into_iter()
            .fold(Review::of(position, number), |review, step| review.passed(step, true).unwrap())
    }

    fn root(at: u64) -> Root { Root { at, digest: [at as u8; 32] } }

    fn read(database: Uuid, roots: &[u64]) -> ReadRoots {
        ReadRoots::of(database, roots.iter().copied().map(root).collect(), NoOlderUploads::of(false, &[true], false).unwrap())
    }

    /// Unrun.
    #[test]
    fn the_record_rises_by_one_finished_review_at_a_time_and_never_past_an_entry() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let raise = async |review| raise(store.as_ref(), store.as_ref(), DOMAIN, ISSUER, review, Vec::new()).await.unwrap();
            assert_eq!(frontier(store.as_ref(), DOMAIN, ISSUER).await.unwrap(), None);
            assert_eq!(raise(finished(9, 2)).await, None, "the first entry is not reviewed");
            let first = Some(Settled { through: 4, entries: 1 });
            assert_eq!(raise(finished(4, 1)).await, first);
            assert_eq!(raise(finished(4, 1)).await, first, "a repeat changes nothing");
            assert_eq!(raise(finished(12, 3)).await, first, "entry 2 waits");
            let unread = Review::of(9, 2).passed(Step::Receipt, true).unwrap();
            assert_eq!(raise(unread).await, first, "four readings are missing");
            assert!(Review::of(9, 2).passed(Step::Images, true).is_none(), "the images are not read first");
            let second = Some(Settled { through: 9, entries: 2 });
            assert_eq!(raise(finished(9, 2)).await, second);
            assert_eq!(frontier(store.as_ref(), DOMAIN, ISSUER).await.unwrap(), second);
            assert_eq!(frontier(store.as_ref(), DOMAIN, Uuid::from_u128(2)).await.unwrap(), None);
        })
    }

    /// Unrun. Root 20 is kept at the second review and was not at the first, and it is older than the newest root of that one.
    #[test]
    fn a_marker_admits_a_root_only_if_the_marker_before_it_did() {
        crate::run(async {
            let store = rtdb_unit_store::memory::writer();
            let store = store.as_ref();
            let (fork, unread, stranger) = (Uuid::from_u128(2), Uuid::from_u128(3), Uuid::from_u128(4));
            raise(store, store, DOMAIN, ISSUER, finished(4, 1), vec![read(ISSUER, &[10, 30]), read(fork, &[]), ReadRoots::unread(unread)]).await.unwrap();
            let first = newest(store, DOMAIN, ISSUER).await.unwrap().unwrap();
            let kept = first.kept_of(store, ISSUER).await.unwrap();
            for (at, admitted) in [(10, true), (20, false), (30, true), (31, true)] { assert_eq!(kept.admits(&root(at)), admitted, "{at}"); }
            assert!(!kept.admits(&Root { at: 30, ..root(10) }), "another root at the position of a kept one");
            assert!(first.kept_of(store, fork).await.unwrap().admits(&root(1)), "it published none yet");
            for database in [unread, stranger] { assert!(!first.kept_of(store, database).await.unwrap().admits(&root(99))); }

            raise(store, store, DOMAIN, ISSUER, finished(9, 2), vec![read(ISSUER, &[20, 30, 40]), read(fork, &[50])]).await.unwrap();
            let second = newest(store, DOMAIN, ISSUER).await.unwrap().unwrap();
            let kept = second.kept_of(store, ISSUER).await.unwrap();
            for (at, admitted) in [(10, false), (20, false), (30, true), (40, true), (41, false)] {
                assert_eq!(kept.admits(&root(at)), admitted, "{at}: root 20 may hold the first erase, and a later root its files");
            }
            assert!(second.kept_of(store, fork).await.unwrap().admits(&root(51)));
        })
    }

    /// Unrun.
    #[test]
    fn a_word_about_one_root_does_not_fit_another() {
        let (own, kept) = (*ISSUER.as_bytes(), Kept::born(true));
        assert!(RootPastErases::of(own, root(7), 4, &kept, false).is_none(), "nobody said that it is published");
        let past = RootPastErases::of(own, root(7), 4, &kept, true).unwrap();
        assert_eq!(opening::left_through(Some(&past), &own, Some(root(7))), Some(4));
        for (database, opened) in [(own, Some(root(8))), (own, None), ([9; 16], Some(root(7)))] {
            assert_eq!(opening::left_through(Some(&past), &database, opened), None);
        }
        assert!(opening::still_serves(None, None) && opening::still_serves(Some(4), Some(4)) && !opening::still_serves(Some(4), None));
    }

    #[test]
    fn extending_masks_keeps_both_openings_restrictions() {
        let bounds = [None, Some(0), Some(1), Some(u64::MAX)];
        for prior in bounds {
            for suffix in bounds {
                let held = opening::combined_bound(prior, suffix);
                assert_eq!(held, prior.max(suffix));
                for now in bounds {
                    assert_eq!(opening::still_serves(held, now),
                        opening::still_serves(prior, now) && opening::still_serves(suffix, now));
                }
                for position in [0, 1, 2, u64::MAX] {
                    assert_eq!(opening::leaves_rows(held, position),
                        opening::leaves_rows(prior, position) || opening::leaves_rows(suffix, position));
                }
            }
        }
    }

    /// Unrun.
    #[test]
    fn an_open_upload_or_an_unread_root_says_nothing_of_later_roots() {
        assert!(NoOlderUploads::of(false, &[], false).is_some());
        for (writing, judged, open) in [(true, [true, true], false), (false, [true, false], false), (false, [true, true], true)] {
            assert!(NoOlderUploads::of(writing, &judged, open).is_none());
        }
    }

    /// Unrun.
    #[test]
    fn a_marker_that_says_nothing_or_does_not_follow_is_refused() {
        crate::run(async {
            let body = |issuer: Uuid, entry, before| {
                let mut bytes = MARKER.to_vec();
                ciborium::into_writer(&Marker { issuer: *issuer.as_bytes(), entry, before, kept: BTreeMap::new() }, &mut bytes).unwrap();
                bytes
            };
            for (bytes, refused) in [
                (body(ISSUER, (9, 2), Some((4, 1))), false),
                (Vec::new(), true),
                (MARKER.to_vec(), true),
                (body(Uuid::from_u128(2), (9, 2), Some((4, 1))), true),
                (body(ISSUER, (8, 2), Some((4, 1))), true),
                (body(ISSUER, (9, 2), Some((9, 1))), true),
                (body(ISSUER, (9, 2), Some((4, 2))), true),
                (body(ISSUER, (9, 2), None), true),
            ] {
                let store = rtdb_unit_store::memory::writer();
                let key = directory(DOMAIN, ISSUER).unwrap().object(name(Settled { through: 9, entries: 2 }, Uuid::from_u128(5))).unwrap();
                put_unit(store.as_ref(), key, Bytes::from(bytes)).await.unwrap();
                let read = frontier(store.as_ref(), DOMAIN, ISSUER).await;
                assert_eq!(read.as_ref().err().map(|error| error.code.clone()), refused.then_some(crate::errors::ERASE_LEDGER));
                assert_eq!(raise(store.as_ref(), store.as_ref(), DOMAIN, ISSUER, finished(12, 3), Vec::new()).await.is_err(), refused);
            }
        })
    }

    /// Unrun.
    #[test]
    fn a_newer_marker_has_the_smaller_name_and_says_the_same_again() {
        let directory = directory(DOMAIN, ISSUER).unwrap();
        let (old, new) = (Settled { through: 4, entries: 1 }, Settled { through: 9, entries: 2 });
        assert!(name(new, Uuid::max()) < name(old, Uuid::nil()));
        for settled in [old, new] { assert_eq!(parse(&directory, &directory.object(name(settled, ISSUER)).unwrap()).unwrap(), settled); }
    }

    /// Unrun. The review sleeps until the disposal of the database has swept its names.
    #[test]
    fn a_review_that_sleeps_past_the_disposal_stores_no_marker() {
        crate::run(async {
            use rtdb_unit_contract::writer_kind::EndMark;
            use rtdb_unit_store::ending::close;

            let store = rtdb_unit_store::memory::writer();
            let (ended, other) = (ISSUER, Uuid::from_u128(2));
            close(store.as_ref(), ended, EndMark::Erases).await.unwrap();
            let refused = raise(store.as_ref(), store.as_ref(), DOMAIN, ended, finished(4, 1), Vec::new()).await.unwrap_err();
            assert_eq!(refused.code, rtdb_unit_contract::errors::CLAIMS_CLOSED);
            assert_eq!(frontier(store.as_ref(), DOMAIN, ended).await.unwrap(), None);
            assert!(raise(store.as_ref(), store.as_ref(), DOMAIN, other, finished(4, 1), Vec::new()).await.unwrap().is_some());
        })
    }
}
