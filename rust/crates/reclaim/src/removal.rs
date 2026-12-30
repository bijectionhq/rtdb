//! Pure removal decisions and root-object ranking (Pass D §2, §3.3, §3.5, N8, N16).

#[path = "removal_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod removal_w50_step;

#[path = "removal_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod removal_step;

use std::collections::{BTreeMap, BTreeSet};

use rtdb_blob::{Dated, Listing, ReadSince};
use rtdb_unit_contract::key::ObjectKey;
use rtdb_storage_encoding::coord::{Lsn, Version};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

use crate::{
    Abandoned, Unneeded,
    evidence::{ClaimEvidence, ClaimantKind, Claims, Coverage, RootObjectInfo, RootSet},
    kernel_step::{self, RootDecision},
    reach::{MissingEvidence, ReachEvidence, ReachReaders, reach},
};

/// Reasons a retired or orphaned object must be kept.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeepReason {
    UnknownCoverage,
    LiveClaim,
    ReachableBy(Uuid),
    UnsettledRetirement,
}

/// Per-candidate removal verdict (Pass D N8: no `Unknown`; missing evidence aborts before calling the kernel).
#[derive(Debug, Eq, PartialEq)]
pub enum RemovalDecision {
    Keep(KeepReason),
    /// Nothing holds the object. The place of the evidence is the earliest of every root, birth and claim that the
    /// decision used, and the deletion closes the object's name only where it follows the probe
    /// (`rtdb_unit_store::retirement::RetirementProbe::close_after`).
    Delete(Unneeded),
}

/// Why the kernel's step keeps an object. [`Unneeded::decide`] answers no `Delete` here.
fn keep_reason(step: kernel_step::Removal<Uuid>) -> KeepReason {
    match step {
        kernel_step::Removal::KeepUnknownCoverage | kernel_step::Removal::Delete => KeepReason::UnknownCoverage,
        kernel_step::Removal::KeepUnsettledRetirement => KeepReason::UnsettledRetirement,
        kernel_step::Removal::KeepReached(reader) => KeepReason::ReachableBy(reader),
        kernel_step::Removal::KeepLiveClaim => KeepReason::LiveClaim,
    }
}

/// Decides whether one retired or orphaned candidate object of `database` may be deleted.
///
/// Only [`Coverage::Known`]-unreachable objects may be deleted: any uncertified generation range
/// projecting to [`Coverage::Unknown`] is kept (`Keep(KeepReason::UnknownCoverage)`), and missing or
/// unreadable reachability evidence aborts with [`Err(MissingEvidence)`] (Pass D N8, law 5).
pub fn decide_object_removal(
    database: Uuid,
    key: &ObjectKey,
    coverage: Coverage,
    retirement_at: Option<u64>,
    roots: &Dated<RootSet>,
    reach_evidence: &ReachEvidence,
    claims: &Listing<Claims>,
    ended: bool,
    readers: ReachReaders,
) -> Result<RemovalDecision, MissingEvidence> {
    let coverage_known = coverage == Coverage::Known;
    let unsettled = removal_step::retirement_pending(retirement_at.map(|at| roots.holds_before(database, at)));
    let walk = removal_w50_step::needs_reach(coverage_known, unsettled);
    // Reach is asked only once coverage is known and the retirement settled, so a kept object needs no evidence.
    let reached = if walk { reach(reach_evidence, database, key, readers)? } else { None };
    let unrooted_tail = claims.unrooted_tail.contains(key);
    // A claim is released only once a root holds its object. Roots read first could miss both.
    let live_claim = !roots.since().follows(claims.answered()) || claims.by_object.get(key)
        .is_some_and(|object_claims| object_claims.iter().any(|claim| !claim_collectable(claim, roots, claims, ended)));
    let since = roots.since().earliest(claims.since());
    // Where reach was not asked, the object is kept and no place is needed.
    let since = if walk {
        since.earliest(reach_evidence.since().ok_or(MissingEvidence::MemberRoots(database))?)
    } else {
        since
    };
    Ok(match Unneeded::decide(
        database.into(), key.clone(), coverage_known, unsettled, reached, unrooted_tail, live_claim, since,
    ) {
        Ok(unneeded) => RemovalDecision::Delete(unneeded),
        Err(step) => RemovalDecision::Keep(keep_reason(step)),
    })
}

/// Decides whether one candidate object may be deleted given an already-verified reachability result `reached`
/// from a complete streaming closure over a large sharing lineage (Pass D law 1, law 5).
/// `reached` is `None` where the walk was not asked, and nothing is deleted then. A walk that finds no reader dates its
/// answer, and it ends only once every listing of births it took is whole.
pub fn decide_object_removal_from_reach(
    database: Uuid,
    key: &ObjectKey,
    coverage: Coverage,
    retirement_at: Option<u64>,
    roots: &Dated<RootSet>,
    reached: Option<&Dated<Option<Uuid>>>,
    claims: &Listing<Claims>,
    ended: bool,
) -> RemovalDecision {
    let unsettled = removal_step::retirement_pending(retirement_at.map(|at| roots.holds_before(database, at)));
    let coverage_known = removal_step::walk_coverage(coverage == Coverage::Known, unsettled, reached.is_some());
    let unrooted_tail = claims.unrooted_tail.contains(key);
    // Only roots read after the listing can witness the transfer of a claim to a root.
    let ordered_release = roots.since().follows(claims.answered()).then(|| {
        removal_step::claims_released(claims.by_object.get(key).map(|object_claims| {
            object_claims.iter().all(|claim| claim_collectable(claim, roots, claims, ended))
        }))
    });
    let live_claim = removal_step::live_claim(ordered_release);
    let since = roots.since().earliest(claims.since());
    match Unneeded::decide(
        database.into(), key.clone(), coverage_known, unsettled, removal_step::walk_reader(reached.map(|walk| **walk)), unrooted_tail, live_claim,
        reached.map_or(since, |walk| since.earliest(walk.since())),
    ) {
        Ok(unneeded) => RemovalDecision::Delete(unneeded),
        Err(step) => RemovalDecision::Keep(keep_reason(step)),
    }
}

/// Decides whether an upload of a failed swap can go. `alone` says that the attempt's own claim is the only one on the
/// object, and `absent` is the place of a walk that found no reader in the erase's scope.
pub fn decide_swap_discard(
    issuer: Uuid, key: &ObjectKey, alone: &Listing<bool>, absent: ReadSince,
) -> Option<Unneeded> {
    let claimed = removal_step::swap_claimed(***alone);
    Unneeded::decide(
        issuer.into(), key.clone(), true, false, None::<Uuid>, false, claimed, alone.since().earliest(absent),
    ).ok()
}

/// Decides whether a stored unit of an erase that `issuer` retired can go. `retired` says that the stored record of that
/// retirement was found. The record never goes, and every reader refuses the erase once it is there, so it is the whole
/// evidence. That `object` is a unit of that erase is for the caller, which derives the name from the erase's position.
pub fn decide_retired_erase(issuer: Uuid, object: &ObjectKey, retired: &Dated<bool>) -> Option<Unneeded> {
    Unneeded::decide(
        issuer.into(), object.clone(), true, removal_step::erase_unsettled(**retired), None::<Uuid>, false, false, retired.since(),
    ).ok()
}

/// Decides whether a root object of `database` that was stored after its disposal can go. `completed` says
/// that completion was prepared and that no tombstone was left. Neither is ever undone, and the sweep before them found no
/// reader of the database, so it is the whole evidence. That `object` is such a name is for the caller.
pub fn decide_late_birth(database: Uuid, object: &ObjectKey, completed: &Dated<bool>) -> Option<Unneeded> {
    Unneeded::decide(
        database.into(), object.clone(), true, removal_step::birth_unsettled(**completed), None::<Uuid>, false, false, completed.since(),
    ).ok()
}

/// The evidence for an object whose family closes no name. `ended` says that the tombstone of its database was found.
/// `None` keeps the object: while its database lives, a writer can write the name again after the readings.
pub fn decide_abandoned(unneeded: Unneeded, ended: &Dated<bool>) -> Option<Abandoned> {
    unneeded.abandoned(**ended, ended.since())
}

/// Whether one projected upload claim has ended and no longer protects its object.
pub fn claim_collectable(
    claim: &ClaimEvidence,
    roots: &RootSet,
    claims: &Claims,
    ended: bool,
) -> bool {
    // Only a writer that was seated on the log registers its epoch, so a registered epoch fences every earlier one.
    let mut fenced_below = roots.registered_epoch;
    let claimant = match claim.claimant {
        // It can be the only copy of commits that the log lost, and nobody has declared the loss yet.
        ClaimantKind::WriterEpoch { epoch, rooted: false, .. } if epoch != 0 => kernel_step::ClaimStep::Held,
        ClaimantKind::WriterEpoch { epoch, fence, .. } => {
            // The birth of a fork, epoch zero, waits for a root of the child itself.
            if let Some(fence) = fence && epoch != 0 { fenced_below = fenced_below.max(fence.below()); }
            kernel_step::ClaimStep::WriterEpoch(epoch)
        }
        ClaimantKind::EraseJob { issuer, position, lapsed } => {
            kernel_step::ClaimStep::EraseJob { active: !lapsed && claims.active_erases.contains(&(issuer, position)) }
        }
        ClaimantKind::LogTail(_) | ClaimantKind::Rewrite(_) => kernel_step::ClaimStep::Held,
    };
    kernel_step::claim_collectable_step(ended, claimant, fenced_below, !roots.published.is_empty())
}

/// Evidence for ranking a database's listed root objects under `db/<db>/roots/`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RootRankingInput {
    pub database: Uuid,
    pub listed: Vec<RootObjectInfo>,
    pub roots: RootSet,
    pub claimed_keys: BTreeSet<ObjectKey>,
    pub scoped_hold_floor: Option<Timestamp>,
    pub pin_floor: Option<Timestamp>,
    pub restorable_version: Version,
    pub restorable_time: Option<Timestamp>,
    pub replacement: Option<RetainedRootReplacement>,
    pub fork_edge_roots: BTreeSet<(u64, [u8; 32])>,
    pub birth_roots: BTreeSet<(u64, [u8; 32])>,
}

/// A checked recovery basis with a complete pruned image and the original seal at the floor.
///
/// `basis` is the published `(through, digest)` coordinate the caller checked.
/// The ranking honours it only when `basis` is the newest publication its own scan selects, and then supersedes
/// below that root's physical position; against any other newest it supersedes nothing.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetainedRootReplacement {
    pub basis: (u64, [u8; 32]),
    pub materialized_birth: Option<ObjectKey>,
}

/// Rank listed objects by physical position, epoch and key, keeping independent holds even on superseded roots.
///
/// Own-root keep reasons (`NewestRoot`, `PreviousRoot`, `AboveNewestRoot`) are computed over the listed root
/// objects against the register's publications alone, and are never withheld here: a database's end releases its own
/// roots only through disposal, after its terminal retention hold (Pass D §3.5, N16).
#[allow(clippy::indexing_slicing, reason = "`rank_roots` asks its projections only below `ordered.len()`.")]
pub fn rank_root_objects(input: &RootRankingInput) -> Vec<(ObjectKey, RootDecision)> {
    let mut ordered = input.listed.clone();
    ordered.sort_by(|a, b| (a.through, a.epoch, a.key.as_str()).cmp(&(b.through, b.epoch, b.key.as_str())));

    let is_published = |i: usize| {
        removal_w50_step::published(ordered[i].coord().map(|coord| input.roots.published.contains(&coord)))
    };

    let floor = kernel_step::RestoreFloor {
        version: input.restorable_version.0,
        time: input.restorable_time.map(|t| t.0),
        pin: input.pin_floor.map(|t| t.0),
        hold: input.scoped_hold_floor.map(|t| t.0),
    };
    let point_at = |i: usize| {
        let info = &ordered[i];
        kernel_step::RootPoint {
            birth_or_empty: info.is_birth_or_empty,
            version: info.version_frontier.map(|version| version.0),
            time: info.system_time_through.map(|t| t.0),
        }
    };
    let inspect = |i: usize| {
        let info = &ordered[i];
        let coord = info.coord();
        kernel_step::RootHolds {
            registered: coord.is_some_and(|(at, digest)| input.roots.live.contains(&(input.database, at, digest))),
            fork: coord.is_some_and(|c| input.fork_edge_roots.contains(&c)),
            birth: coord.is_some_and(|c| input.birth_roots.contains(&c)),
            claimed: input.claimed_keys.contains(&info.key),
        }
    };
    let object_at = |i: usize| {
        let info = &ordered[i];
        let mark = input.replacement.as_ref().map_or(
            kernel_step::Replacement { basis: false, materialized_birth: false },
            |replacement| kernel_step::Replacement {
                basis: info.coord() == Some(replacement.basis),
                materialized_birth: replacement.materialized_birth.as_ref() == Some(&info.key),
            },
        );
        (info.key.clone(), info.through.0, mark)
    };
    kernel_step::rank_roots(
        ordered.len(), floor,
        is_published, point_at, inspect, object_at,
    )
}

/// A root object that the ranking gives up. It permits nothing yet: the ranking read its protections before the
/// object's name was probed, so [`Self::unneeded`] asks again for each of them that can have changed since.
#[derive(Debug, Eq, PartialEq)]
pub struct Superseded { database: Uuid, object: ObjectKey, coordinate: Option<(u64, [u8; 32])> }

/// The root objects that [`rank_root_objects`] deletes, the lowest first. The caller ranks only a database whose stored
/// generations are all certified.
pub fn superseded_roots(input: &RootRankingInput) -> Vec<Superseded> {
    let coordinates: BTreeMap<&ObjectKey, _> = input.listed.iter().map(|info| (&info.key, info.coord())).collect();
    rank_root_objects(input)
        .into_iter()
        .filter_map(kernel_step::root_deletion_key)
        .map(|object| {
            let coordinate = coordinates.get(&object).copied().flatten();
            Superseded { database: input.database, object, coordinate }
        })
        .collect()
}

/// Whether the root object at `key`, which does not open, is given up. `named` is the root its name records, `None` for a
/// birth root. The object says nothing of itself. A later root holds everything an earlier one did, so the version and time
/// of the first published root at or past it that opens bound its own. It is ranked at that bound, under every
/// protection of the others: it goes only where that later root is at or below the restore floor. It is kept while no later
/// root opens. `input` lists the objects that open, and their ranking never sees this one, so it takes no place of a root
/// that can be read.
pub fn superseded_damaged(input: &RootRankingInput, key: ObjectKey, named: Option<(u64, [u8; 32])>) -> Option<Superseded> {
    let (through, later) = match named {
        None => (0, None),
        Some((through, _)) => (through, Some(input.listed.iter()
            .filter(|info| info.through.0 >= through && info.coord().is_some_and(|root| input.roots.published.contains(&root)))
            .min_by_key(|info| info.through)?)),
    };
    let info = RootObjectInfo {
        key: key.clone(),
        through: Lsn(through),
        published_through: None,
        version_frontier: later.and_then(|later| later.version_frontier),
        epoch: 0,
        digest: named.map(|(_, digest)| digest),
        system_time_through: later.and_then(|later| later.system_time_through),
        is_birth_or_empty: named.is_none(),
    };
    let mut ranked = input.clone();
    ranked.listed.push(info);
    superseded_roots(&ranked).into_iter().find(|superseded| superseded.object() == &key)
}

impl Superseded {
    pub fn object(&self) -> &ObjectKey { &self.object }

    /// The evidence of the deletion, from readings after the probe: no claim is on the object, the register is the one
    /// that was ranked, and no fork edge or birth names the root.
    pub fn unneeded(
        self, claimed: &Listing<bool>, register_kept: &Dated<bool>,
        lineage: &Listing<(BTreeSet<(u64, [u8; 32])>, BTreeSet<(u64, [u8; 32])>)>,
    ) -> Option<Unneeded> {
        let (edges, births) = &***lineage;
        let pinned = self.coordinate.filter(|root| edges.contains(root) || births.contains(root));
        // A claim is released only once the register holds its root. A register read first could miss both.
        let live_claim = ***claimed || !register_kept.since().follows(claimed.answered());
        let since = register_kept.since().earliest(claimed.since()).earliest(lineage.since());
        Unneeded::decide(self.database.into(), self.object, true, !**register_kept, pinned, false, live_claim, since).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::evidence::WriterFence;
    use crate::fixtures::{dated, listed, member};

    const DB: Uuid = Uuid::from_u128(7);

    fn root(through: u64, epoch: u64, digest_byte: u8, time: i64) -> RootObjectInfo {
        RootObjectInfo {
            key: ObjectKey::new(format!("db/{DB}/roots/{through:016x}.{epoch}")).unwrap(),
            through: Lsn(through),
            published_through: None,
            version_frontier: Some(Version(through)),
            epoch,
            digest: Some([digest_byte; 32]),
            system_time_through: Some(Timestamp(time)),
            is_birth_or_empty: false,
        }
    }

    fn birth_root() -> RootObjectInfo {
        RootObjectInfo {
            key: ObjectKey::new(format!("db/{DB}/roots/{:020}", 0)).unwrap(),
            through: Lsn(0),
            published_through: None,
            version_frontier: None,
            epoch: 0,
            digest: None,
            system_time_through: None,
            is_birth_or_empty: true,
        }
    }

    fn retired_keys(input: &RootRankingInput) -> Vec<ObjectKey> {
        rank_root_objects(input)
            .into_iter()
            .filter_map(kernel_step::root_deletion_key)
            .collect()
    }

    /// A damaged object at 8 goes once a readable published root past it is under the floor, and takes no place of the others.
    #[test]
    fn an_absent_walk_and_an_unordered_claim_listing_cannot_release_an_object() {
        assert!(!removal_step::walk_coverage(true, false, false));
        assert!(removal_step::walk_coverage(true, true, false));
        assert!(removal_step::live_claim(None));
        assert!(!removal_step::live_claim(Some(removal_step::claims_released(None))));
        assert!(removal_step::live_claim(Some(removal_step::claims_released(Some(false)))));
    }

    #[test]
    fn a_damaged_root_object_goes_only_under_a_later_root_that_opens() {
        let input = |floor| RootRankingInput {
            database: DB,
            listed: vec![root(7, 0, 7, 70), root(9, 0, 2, 90), root(10, 0, 3, 100), root(11, 0, 4, 110)],
            roots: RootSet { published: BTreeSet::from([(8, [1; 32]), (9, [2; 32]), (10, [3; 32]), (11, [4; 32])]), ..RootSet::default() },
            restorable_version: Version(floor),
            ..RootRankingInput::default()
        };
        let key = root(8, 0, 1, 80).key;
        let named = Some((8, [1; 32]));
        let given_up = |input: &RootRankingInput| superseded_damaged(input, key.clone(), named).is_some();
        assert!(given_up(&input(9)));
        assert!(!given_up(&input(8)), "the root past it is above the floor, so nothing says that this one is not the base");
        assert!(!retired_keys(&input(8)).contains(&root(7, 0, 7, 70).key), "the base that opens stays");

        let mut held = input(9);
        held.roots.live.insert((DB, 8, [1; 32]));
        assert!(!given_up(&held));
        let pin = BTreeSet::from([(8, [1; 32])]);
        assert!(!given_up(&RootRankingInput { fork_edge_roots: pin.clone(), ..input(9) }));
        assert!(!given_up(&RootRankingInput { birth_roots: pin, ..input(9) }));
        let mut claimed = input(9);
        claimed.claimed_keys.insert(key.clone());
        assert!(!given_up(&claimed));

        let mut newest = input(11);
        newest.listed.retain(|info| info.through.0 < 8);
        assert!(!given_up(&newest), "no later root opens");
        assert!(superseded_damaged(&input(9), birth_root().key, None).is_some());
        let mut only = input(0);
        only.listed.retain(|info| info.through.0 > 8);
        assert!(superseded_damaged(&only, birth_root().key, None).is_none(), "nothing else serves the floor");
    }

    #[test]
    fn a_name_that_is_never_closed_goes_only_once_its_database_ended() {
        let object = root(8, 0, 1, 80).key;
        let evidence = || decide_retired_erase(DB, &object, &dated(true)).unwrap();
        assert!(decide_abandoned(evidence(), &dated(false)).is_none());
        assert_eq!(decide_abandoned(evidence(), &dated(true)).unwrap().object(), &object);
    }

    #[test]
    fn a_late_birth_root_goes_only_once_the_disposal_was_completed() {
        let object = root(8, 0, 1, 80).key;
        assert!(decide_late_birth(DB, &object, &dated(false)).is_none());
        let old = dated(true);
        let probe = rtdb_blob::Observed::now();
        assert!(!decide_late_birth(DB, &object, &old).unwrap().follows(probe));
        let evidence = decide_late_birth(DB, &object, &dated(true)).unwrap();
        assert!(evidence.follows(probe) && evidence.names(&object));
    }

    #[test]
    fn a_superseded_root_goes_only_by_readings_after_its_probe_that_name_nothing() {
        let input = || RootRankingInput {
            database: DB,
            listed: vec![root(8, 1, 1, 80), root(9, 1, 2, 90), root(10, 1, 3, 100)],
            roots: RootSet { published: BTreeSet::from([(9, [2; 32]), (10, [3; 32])]), ..RootSet::default() },
            restorable_version: Version(9),
            ..RootRankingInput::default()
        };
        let given_up = || {
            let mut roots = superseded_roots(&input());
            assert_eq!(roots.len(), 1);
            roots.pop().unwrap()
        };
        let object = root(8, 1, 1, 80).key;
        assert_eq!(given_up().object(), &object);
        let none = || listed((BTreeSet::new(), BTreeSet::new()));
        let old_register = dated(true);
        let probe = rtdb_blob::Observed::now();
        let free = listed(false);
        let evidence = given_up().unneeded(&free, &dated(true), &none()).unwrap();
        assert!(evidence.names(&object) && !evidence.names(&root(9, 1, 2, 90).key));
        assert_eq!(evidence.database(), DB.into());
        assert!(evidence.follows(probe));
        assert!(!evidence.earliest(old_register.since()).follows(probe));
        assert_eq!(given_up().unneeded(&listed(true), &dated(true), &none()), None);
        assert_eq!(given_up().unneeded(&free, &dated(false), &none()), None);
        assert_eq!(given_up().unneeded(&free, &old_register, &none()), None, "the register was read before the claims");
        let pin = BTreeSet::from([(8, [1; 32])]);
        assert_eq!(given_up().unneeded(&free, &dated(true), &listed((pin.clone(), BTreeSet::new()))), None);
        assert_eq!(given_up().unneeded(&free, &dated(true), &listed((BTreeSet::new(), pin))), None);
    }

    #[test]
    fn an_upload_of_a_failed_swap_goes_only_while_its_own_claim_is_alone() {
        let object = root(8, 1, 1, 80).key;
        let old = dated(());
        let probe = rtdb_blob::Observed::now();
        let alone = listed(true);
        assert!(decide_swap_discard(DB, &object, &alone, dated(()).since()).unwrap().follows(probe));
        assert!(!decide_swap_discard(DB, &object, &alone, old.since()).unwrap().follows(probe));
        assert_eq!(decide_swap_discard(DB, &object, &listed(false), dated(()).since()), None);
    }

    #[test]
    fn retirement_filter_returns_only_the_key_of_each_delete_verdict() {
        let released = root(8, 2, 1, 80).key;
        let entries = [
            (root(8, 1, 1, 80).key, RootDecision::RestorableFloor),
            (released.clone(), RootDecision::Delete),
            (root(8, 3, 1, 80).key, RootDecision::LiveClaim),
        ];
        assert_eq!(entries.into_iter().filter_map(kernel_step::root_deletion_key).collect::<Vec<_>>(), vec![released]);
    }

    #[test]
    fn root_ranking_keeps_every_root_while_the_register_records_no_publication() {
        let first = root(8, 1, 1, 80);
        let mut second = root(8, 1, 2, 80);
        second.key = ObjectKey::new("other-root-at-eight").unwrap();
        let rank = rank_root_objects(&RootRankingInput {
            database: DB,
            listed: vec![second.clone(), first.clone()],
            ..RootRankingInput::default()
        });
        assert_eq!(rank, vec![
            (first.key, RootDecision::AboveNewestRoot),
            (second.key, RootDecision::AboveNewestRoot),
        ]);
        assert!(rank_root_objects(&RootRankingInput::default()).is_empty());
    }

    #[test]
    fn sole_registered_publication_retains_the_adjacent_object_at_the_same_position() {
        let older = root(10, 0, 1, 100);
        let adjacent = root(20, 1, 2, 200);
        let head = RootObjectInfo { published_through: Some(Lsn(19)), ..root(20, 2, 3, 200) };
        let later = root(21, 0, 4, 210);
        let ranked = rank_root_objects(&RootRankingInput {
            database: DB,
            listed: vec![head.clone(), older.clone(), later.clone(), adjacent.clone()],
            roots: RootSet { published: BTreeSet::from([(19, [3; 32])]), ..RootSet::default() },
            restorable_version: Version(21),
            ..RootRankingInput::default()
        });
        assert_eq!(ranked, vec![
            (older.key, RootDecision::Delete),
            (adjacent.key, RootDecision::PreviousRoot),
            (head.key, RootDecision::NewestRoot),
            (later.key, RootDecision::AboveNewestRoot),
        ]);
    }

    #[test]
    fn ranking_preserves_keys_across_equal_positions_and_a_claimed_upload() {
        let retired = root(8, 1, 1, 80);
        let anchor = root(8, 2, 1, 80);
        let claimed = root(8, 3, 1, 80);
        let previous = root(9, 0, 2, 90);
        let newest = root(10, 0, 3, 100);
        let input = RootRankingInput {
            database: DB,
            listed: vec![claimed.clone(), newest.clone(), retired.clone(), previous.clone(), anchor.clone()],
            roots: RootSet {
                published: BTreeSet::from([previous.coord().unwrap(), newest.coord().unwrap()]),
                ..RootSet::default()
            },
            restorable_version: Version(8),
            claimed_keys: BTreeSet::from([claimed.key.clone()]),
            ..RootRankingInput::default()
        };
        assert_eq!(retired_keys(&input), vec![retired.key.clone()]);
        assert_eq!(rank_root_objects(&input), vec![
            (retired.key, RootDecision::Delete),
            (anchor.key, RootDecision::RestorableFloor),
            (claimed.key, RootDecision::LiveClaim),
            (previous.key, RootDecision::PreviousRoot),
            (newest.key, RootDecision::NewestRoot),
        ]);
    }

    #[test]
    fn root_ranking_keeps_the_restore_anchor_on_an_offset_version_line() {
        let older = RootObjectInfo { version_frontier: Some(Version(49)), ..root(4, 1, 4, 100) };
        let anchor = RootObjectInfo { version_frontier: Some(Version(50)), ..root(5, 1, 5, 100) };
        let previous = RootObjectInfo { version_frontier: Some(Version(51)), ..root(6, 1, 6, 100) };
        let newest = RootObjectInfo { version_frontier: Some(Version(52)), ..root(7, 1, 7, 100) };
        let listed = vec![older.clone(), anchor.clone(), previous.clone(), newest.clone()];
        let published = listed.iter().filter_map(RootObjectInfo::coord).collect();
        let ranked = rank_root_objects(&RootRankingInput {
            database: DB,
            listed,
            roots: RootSet { published, ..RootSet::default() },
            restorable_version: Version(50),
            restorable_time: Some(Timestamp(100)),
            ..RootRankingInput::default()
        });
        assert_eq!(ranked, vec![
            (older.key, RootDecision::Delete),
            (anchor.key, RootDecision::RestorableFloor),
            (previous.key, RootDecision::PreviousRoot),
            (newest.key, RootDecision::NewestRoot),
        ]);
    }

    #[test]
    fn restore_anchor_skips_claims_and_unpublished_objects_in_the_published_window() {
        let anchor = root(10, 0, 1, 100);
        let upload = root(20, 0, 2, 200);
        let oldest = root(30, 0, 3, 300);
        let middle = root(40, 0, 4, 240);
        let newest = root(50, 0, 5, 500);
        let input = RootRankingInput {
            database: DB,
            listed: vec![anchor.clone(), upload.clone(), oldest.clone(), middle.clone(), newest.clone()],
            roots: RootSet {
                published: BTreeSet::from([oldest.coord().unwrap(), newest.coord().unwrap()]),
                ..RootSet::default()
            },
            claimed_keys: BTreeSet::from([upload.key.clone()]),
            restorable_version: Version(50),
            restorable_time: Some(Timestamp(500)),
            pin_floor: Some(Timestamp(300)),
            scoped_hold_floor: Some(Timestamp(250)),
            ..RootRankingInput::default()
        };
        assert_eq!(rank_root_objects(&input), vec![
            (anchor.key, RootDecision::RestorableFloor),
            (upload.key, RootDecision::LiveClaim),
            (oldest.key, RootDecision::PreviousRoot),
            (middle.key, RootDecision::PreviousRoot),
            (newest.key, RootDecision::NewestRoot),
        ]);
    }

    #[test]
    fn root_ranking_keeps_newest_previous_and_restorable_floor_and_retires_older() {
        let r1 = root(1, 1, 1, 10);
        let r2 = root(2, 1, 2, 20);
        let r3 = root(3, 1, 3, 30);
        let r4 = root(4, 1, 4, 40);
        let input = RootRankingInput {
            database: DB,
            listed: vec![r4.clone(), r1.clone(), r3.clone(), r2.clone()],
            roots: RootSet {
                published: BTreeSet::from([(1, [1; 32]), (2, [2; 32]), (3, [3; 32]), (4, [4; 32])]),
                ..RootSet::default()
            },
            restorable_version: Version(2),
            restorable_time: Some(Timestamp(25)),
            ..RootRankingInput::default()
        };
        let ranked = rank_root_objects(&input);
        assert_eq!(ranked[0], (r1.key, RootDecision::Delete));
        assert_eq!(ranked[1], (r2.key, RootDecision::RestorableFloor));
        assert_eq!(ranked[2], (r3.key, RootDecision::PreviousRoot));
        assert_eq!(ranked[3], (r4.key, RootDecision::NewestRoot));
    }

    #[test]
    fn own_root_keep_reasons_hold_for_every_ranked_database() {
        // The ranking takes no end-of-life evidence. A final retirement or a checked ending leaves a database's own
        // roots to disposal, which deregisters them only after the terminal retention hold releases
        // (`Collector::dispose`), so a held drop keeps its newest root and its failover window, and only a root below
        // both and covered by the restore floor retires.
        let r1 = root(1, 1, 1, 10);
        let r2 = root(2, 1, 2, 20);
        let r3 = root(3, 1, 3, 30);
        let input = RootRankingInput {
            database: DB,
            listed: vec![r1.clone(), r2.clone(), r3.clone()],
            roots: RootSet { published: BTreeSet::from([(2, [2; 32]), (3, [3; 32])]), ..RootSet::default() },
            restorable_version: Version(10),
            ..RootRankingInput::default()
        };
        assert_eq!(rank_root_objects(&input), vec![
            (r1.key, RootDecision::Delete),
            (r2.key, RootDecision::PreviousRoot),
            (r3.key, RootDecision::NewestRoot),
        ]);
    }

    #[test]
    fn decide_object_removal_keeps_reached_deletes_unreached_and_aborts_on_missing_evidence() {
        let kept_key = ObjectKey::new("obj/kept").unwrap();
        let dead_key = ObjectKey::new("obj/dead").unwrap();
        let root_ref = (DB, 3, [9; 32]);
        let claims = listed(Claims::default());
        let roots = dated(RootSet::default());

        // Missing member roots aborts with Err rather than yielding Delete.
        let empty_reach = ReachEvidence::default();
        assert_eq!(
            decide_object_removal(DB, &dead_key, Coverage::Known, None, &roots, &empty_reach, &claims, false, ReachReaders::Any),
            Err(MissingEvidence::MemberRoots(DB)),
        );

        // Missing root objects aborts with Err rather than yielding Delete.
        let mut missing_objects = ReachEvidence::default();
        member(&mut missing_objects, DB, BTreeSet::from([root_ref]));
        assert_eq!(
            decide_object_removal(DB, &dead_key, Coverage::Known, None, &roots, &missing_objects, &claims, false, ReachReaders::Any),
            Err(MissingEvidence::RootObjects(root_ref)),
        );

        // Complete evidence keeps reached objects and deletes unreached ones.
        let mut complete = missing_objects;
        complete.root_objects.insert(root_ref, BTreeSet::from([kept_key.clone()]));
        assert_eq!(
            decide_object_removal(DB, &kept_key, Coverage::Known, None, &roots, &complete, &claims, false, ReachReaders::Any),
            Ok(RemovalDecision::Keep(KeepReason::ReachableBy(DB))),
        );
        assert!(matches!(
            decide_object_removal(DB, &dead_key, Coverage::Known, None, &roots, &complete, &claims, false, ReachReaders::Any),
            Ok(RemovalDecision::Delete(_)),
        ));
    }

    #[test]
    fn an_uncertified_range_keeps_an_unreached_object_and_a_certified_one_lets_it_go() {
        let dead_key = ObjectKey::new("obj/dead").unwrap();
        let root_ref = (DB, 3, [9; 32]);
        let claims = listed(Claims::default());
        let roots = dated(RootSet::default());
        let mut reach_evidence = ReachEvidence::default();
        member(&mut reach_evidence, DB, BTreeSet::from([root_ref]));
        reach_evidence.root_objects.insert(root_ref, BTreeSet::new());

        // `StoredGenerations` in rtdb-erasure judges the ranges themselves, over the cases that stood here.
        assert_eq!(
            decide_object_removal(DB, &dead_key, Coverage::certified(false), None, &roots, &reach_evidence, &claims, false, ReachReaders::Any),
            Ok(RemovalDecision::Keep(KeepReason::UnknownCoverage)),
        );
        assert!(matches!(
            decide_object_removal(DB, &dead_key, Coverage::certified(true), None, &roots, &reach_evidence, &claims, false, ReachReaders::Any),
            Ok(RemovalDecision::Delete(_)),
        ));
    }

    #[test]
    fn forks_protect_only_by_reachability() {
        use crate::evidence::BirthReference;

        let child = Uuid::from_u128(8);
        let birth_root = (DB, 2, [2; 32]);
        let child_root = (child, 4, [4; 32]);
        let shared_key = ObjectKey::new("obj/shared-with-fork").unwrap();
        let unreached_key = ObjectKey::new("obj/not-reached-by-fork").unwrap();

        let mut reach_evidence = ReachEvidence::default();
        member(&mut reach_evidence, DB, BTreeSet::new());
        member(&mut reach_evidence, child, BTreeSet::from([child_root]));
        reach_evidence.root_objects.insert(child_root, BTreeSet::from([shared_key.clone()]));
        reach_evidence.birth_historical_objects.insert(birth_root, rtdb_blob::Walked::Whole(BTreeSet::from([shared_key.clone()])));
        reach_evidence.outgoing_births.insert(DB, listed(vec![BirthReference { database: child, root: birth_root }]));
        reach_evidence.incoming_birth.insert(child, BirthReference { database: DB, root: birth_root });

        let claims = listed(Claims::default());
        let roots = dated(RootSet::default());

        // The live fork child protects the object its root reaches through the birth catalog.
        assert_eq!(
            decide_object_removal(DB, &shared_key, Coverage::Known, None, &roots, &reach_evidence, &claims, false, ReachReaders::OtherThan(DB)),
            Ok(RemovalDecision::Keep(KeepReason::ReachableBy(child))),
        );
        // The mere existence of a live fork child does NOT protect an unreached object.
        assert!(matches!(
            decide_object_removal(DB, &unreached_key, Coverage::Known, None, &roots, &reach_evidence, &claims, false, ReachReaders::OtherThan(DB)),
            Ok(RemovalDecision::Delete(_)),
        ));
    }

    #[test]
    fn superseded_roots_are_retired_while_protected_floor_and_newest_roots_survive() {
        let objects: Vec<_> = (1..=8)
            .map(|n| RootObjectInfo {
                published_through: Some(Lsn(n * 10 - 1)),
                ..root(n * 10, 0, n as u8, n as i64 * 100)
            })
            .collect();
        let published: BTreeSet<_> = objects.iter().filter_map(RootObjectInfo::coord).collect();
        let forked = objects[1].coord().unwrap();
        let input = RootRankingInput {
            database: DB,
            listed: objects.clone(),
            roots: RootSet { published, ..RootSet::default() },
            fork_edge_roots: BTreeSet::from([forked]),
            restorable_version: Version(u64::MAX),
            restorable_time: Some(Timestamp(450)),
            ..RootRankingInput::default()
        };
        assert_eq!(retired_keys(&input), vec![objects[0].key.clone(), objects[2].key.clone()]);
    }

    fn replacing(basis: &RootObjectInfo) -> Option<RetainedRootReplacement> {
        Some(RetainedRootReplacement { basis: basis.coord().unwrap(), materialized_birth: None })
    }

    fn replacement_listing(listed: Vec<RootObjectInfo>) -> RootRankingInput {
        RootRankingInput {
            database: DB,
            roots: RootSet { published: listed.iter().filter_map(RootObjectInfo::coord).collect(), ..RootSet::default() },
            listed,
            restorable_version: Version(20),
            restorable_time: Some(Timestamp(200)),
            ..RootRankingInput::default()
        }
    }

    #[test]
    fn a_replacement_checked_against_a_superseded_publication_supersedes_nothing() {
        let listed = vec![root(10, 0, 1, 100), root(20, 0, 2, 200), root(30, 0, 3, 300)];
        let input = replacement_listing(listed.clone());
        let admitted = RootRankingInput { replacement: replacing(&listed[2]), ..input.clone() };
        assert_eq!(retired_keys(&admitted), vec![listed[0].key.clone(), listed[1].key.clone()]);
        let stale = RootRankingInput { replacement: replacing(&listed[1]), ..input.clone() };
        assert_eq!(rank_root_objects(&stale), rank_root_objects(&input));
        assert_eq!(rank_root_objects(&stale), vec![
            (listed[0].key.clone(), RootDecision::Delete),
            (listed[1].key.clone(), RootDecision::PreviousRoot),
            (listed[2].key.clone(), RootDecision::NewestRoot),
        ]);
    }

    #[test]
    fn a_tie_the_scan_resolves_to_another_root_refuses_the_replacement() {
        let older = root(10, 0, 1, 100);
        let floor = root(20, 0, 2, 200);
        let first = root(30, 0, 3, 300);
        let second = root(30, 1, 4, 300);
        let input = replacement_listing(vec![second.clone(), older.clone(), first.clone(), floor.clone()]);
        assert_eq!(rank_root_objects(&RootRankingInput { replacement: replacing(&second), ..input.clone() }), vec![
            (older.key.clone(), RootDecision::Delete),
            (floor.key.clone(), RootDecision::Delete),
            (first.key.clone(), RootDecision::PreviousRoot),
            (second.key.clone(), RootDecision::NewestRoot),
        ]);
        assert_eq!(rank_root_objects(&RootRankingInput { replacement: replacing(&first), ..input }), vec![
            (older.key, RootDecision::Delete),
            (floor.key, RootDecision::RestorableFloor),
            (first.key, RootDecision::PreviousRoot),
            (second.key, RootDecision::NewestRoot),
        ]);
    }

    #[test]
    fn an_admitted_replacement_supersedes_below_the_selected_roots_physical_position() {
        let older = root(10, 0, 1, 100);
        let between = root(20, 0, 2, 200);
        let newest = RootObjectInfo { published_through: Some(Lsn(15)), ..root(30, 0, 3, 300) };
        let input = replacement_listing(vec![older.clone(), between.clone(), newest.clone()]);
        assert_eq!(rank_root_objects(&RootRankingInput { replacement: replacing(&newest), ..input }), vec![
            (older.key, RootDecision::Delete),
            (between.key, RootDecision::Delete),
            (newest.key, RootDecision::NewestRoot),
        ]);
    }

    #[test]
    fn a_materialized_birth_is_released_only_by_an_admitted_replacement() {
        let birth = birth_root();
        let floor = root(20, 0, 2, 200);
        let newest = root(30, 0, 3, 300);
        let input = RootRankingInput {
            restorable_version: Version(5),
            ..replacement_listing(vec![birth.clone(), floor.clone(), newest.clone()])
        };
        assert_eq!(rank_root_objects(&input)[0], (birth.key.clone(), RootDecision::RestorableFloor));
        let marked = |basis: &RootObjectInfo| Some(RetainedRootReplacement {
            basis: basis.coord().unwrap(), materialized_birth: Some(birth.key.clone()),
        });
        let admitted = RootRankingInput { replacement: marked(&newest), ..input.clone() };
        assert_eq!(rank_root_objects(&admitted)[0], (birth.key.clone(), RootDecision::Delete));
        let refused = RootRankingInput { replacement: marked(&floor), ..input.clone() };
        assert_eq!(rank_root_objects(&refused), rank_root_objects(&input));
    }

    #[test]
    fn a_pruned_recovery_basis_replaces_only_unheld_prior_roots() {
        let held = root(10, 0, 1, 100);
        let superseded = root(20, 0, 2, 200);
        let newest = root(30, 0, 3, 300);
        let input = RootRankingInput {
            database: DB,
            listed: vec![held.clone(), superseded.clone(), newest.clone()],
            roots: RootSet {
                published: BTreeSet::from([held.coord().unwrap(), superseded.coord().unwrap(), newest.coord().unwrap()]),
                ..RootSet::default()
            },
            birth_roots: BTreeSet::from([held.coord().unwrap()]),
            restorable_version: Version(20),
            restorable_time: Some(Timestamp(200)),
            replacement: replacing(&newest),
            ..RootRankingInput::default()
        };
        assert_eq!(retired_keys(&input), vec![superseded.key]);
    }

    #[test]
    fn replacement_keeps_equal_position_predecessor_and_independent_holds() {
        let claimed = root(8, 0, 1, 80);
        let shared = root(9, 0, 2, 90);
        let prior = root(10, 1, 3, 100);
        let head = root(10, 2, 4, 100);
        let listed = vec![claimed.clone(), shared.clone(), prior.clone(), head.clone()];
        let published = listed.iter().filter_map(RootObjectInfo::coord).collect();
        let held = shared.coord().unwrap();
        let input = RootRankingInput {
            database: DB,
            listed,
            roots: RootSet { published, ..RootSet::default() },
            claimed_keys: BTreeSet::from([claimed.key.clone()]),
            fork_edge_roots: BTreeSet::from([held]),
            birth_roots: BTreeSet::from([held]),
            replacement: replacing(&head),
            ..RootRankingInput::default()
        };
        assert_eq!(rank_root_objects(&input), vec![
            (claimed.key, RootDecision::LiveClaim),
            (shared.key, RootDecision::ForkEdge),
            (prior.key, RootDecision::PreviousRoot),
            (head.key, RootDecision::NewestRoot),
        ]);
    }

    #[test]
    fn every_root_object_from_the_previous_published_root_up_to_the_newest_is_kept() {
        let previous = root(10, 0, 1, 100);
        let tagged = root(20, 0, 2, 200);
        let untagged = root(30, 0, 3, 300);
        let newest = root(40, 0, 4, 400);
        let input = RootRankingInput {
            database: DB,
            listed: vec![previous.clone(), tagged.clone(), untagged.clone(), newest.clone()],
            roots: RootSet {
                published: BTreeSet::from([previous.coord().unwrap(), newest.coord().unwrap()]),
                ..RootSet::default()
            },
            claimed_keys: BTreeSet::from([tagged.key.clone()]),
            restorable_version: Version(u64::MAX),
            restorable_time: Some(Timestamp(1_000)),
            ..RootRankingInput::default()
        };
        assert_eq!(
            rank_root_objects(&input),
            vec![
                (previous.key, RootDecision::PreviousRoot),
                (tagged.key, RootDecision::PreviousRoot),
                (untagged.key, RootDecision::PreviousRoot),
                (newest.key, RootDecision::NewestRoot),
            ],
        );
    }

    #[test]
    fn a_restore_to_the_floor_still_finds_its_root() {
        let objects: Vec<_> = (1..=6)
            .map(|n| root(n * 10, 0, n as u8, if n == 4 { 300 } else { n as i64 * 100 }))
            .collect();
        let published: BTreeSet<_> = objects.iter().filter_map(RootObjectInfo::coord).collect();
        let input = RootRankingInput {
            database: DB,
            listed: objects.clone(),
            roots: RootSet { published, ..RootSet::default() },
            restorable_version: Version(30),
            restorable_time: Some(Timestamp(300)),
            ..RootRankingInput::default()
        };
        let retired = retired_keys(&input);
        assert!(!retired.contains(&objects[2].key));
        assert_eq!(retired, vec![objects[0].key.clone(), objects[1].key.clone()]);
    }

    #[test]
    fn a_birth_root_stays_until_a_root_of_the_childs_own_is_at_or_below_its_floor() {
        let mut objects = vec![birth_root()];
        objects.extend((1..=3).map(|n| root(n * 10, 0, n as u8, n as i64 * 100)));
        let published: BTreeSet<_> = objects.iter().filter_map(RootObjectInfo::coord).collect();
        let base = RootRankingInput {
            database: DB,
            listed: objects.clone(),
            roots: RootSet { published, ..RootSet::default() },
            restorable_version: Version(u64::MAX),
            ..RootRankingInput::default()
        };
        assert!(retired_keys(&RootRankingInput { restorable_time: Some(Timestamp(50)), ..base.clone() }).is_empty());
        assert_eq!(
            retired_keys(&RootRankingInput { restorable_time: Some(Timestamp(100)), ..base }),
            vec![objects[0].key.clone()],
        );
    }

    #[test]
    fn two_unpublished_root_objects_above_the_newest_published_root_do_not_retire_it() {
        let objects: Vec<_> = (1..=6).map(|n| root(n * 10, 0, n as u8, n as i64 * 100)).collect();
        let published: BTreeSet<_> = objects[..4].iter().filter_map(RootObjectInfo::coord).collect();
        let input = RootRankingInput {
            database: DB,
            listed: objects.clone(),
            roots: RootSet { published, ..RootSet::default() },
            restorable_version: Version(u64::MAX),
            restorable_time: Some(Timestamp(1_000)),
            ..RootRankingInput::default()
        };
        assert_eq!(retired_keys(&input), vec![objects[0].key.clone(), objects[1].key.clone()]);
    }

    #[test]
    fn no_root_object_is_retired_while_the_registry_records_none_as_published() {
        let objects: Vec<_> = (1..=4).map(|n| root(n * 10, 0, n as u8, n as i64 * 100)).collect();
        let input = RootRankingInput {
            database: DB,
            listed: objects,
            restorable_version: Version(u64::MAX),
            restorable_time: Some(Timestamp(1_000)),
            ..RootRankingInput::default()
        };
        assert!(retired_keys(&input).is_empty());
    }

    #[test]
    fn a_tagged_root_object_below_the_registrys_oldest_root_is_never_the_floor_root() {
        let objects: Vec<_> = (1..=6).map(|n| root(n * 10, 0, n as u8, n as i64 * 100)).collect();
        let published: BTreeSet<_> = objects[3..].iter().filter_map(RootObjectInfo::coord).collect();
        let base = RootRankingInput {
            database: DB,
            listed: objects.clone(),
            roots: RootSet { published, ..RootSet::default() },
            restorable_version: Version(u64::MAX),
            restorable_time: Some(Timestamp(250)),
            ..RootRankingInput::default()
        };
        assert!(
            retired_keys(&RootRankingInput {
                claimed_keys: BTreeSet::from([objects[1].key.clone()]),
                ..base.clone()
            })
            .is_empty()
        );
        assert_eq!(retired_keys(&base), vec![objects[0].key.clone()]);
    }

    /// F13-6: an active erase-job claim protects its upload until its keeper-witnessed attempt lease lapses
    /// or its erase leaves the ledger.
    #[test]
    fn erase_job_claim_becomes_collectable_once_attempt_lease_lapses() {
        let object = ObjectKey::new("~objects/ab/0000000000000001").unwrap();
        let roots = RootSet::default();
        let active = Claims {
            active_erases: BTreeSet::from([(DB, 7)]),
            ..Claims::default()
        };
        let claim = |lapsed| ClaimEvidence {
            database: DB,
            claimant: ClaimantKind::EraseJob { issuer: DB, position: 7, lapsed },
            object: object.clone(),
        };
        assert!(!claim_collectable(&claim(false), &roots, &active, false), "live unlapsed attempt keeps its claim");
        assert!(claim_collectable(&claim(true), &roots, &active, false), "lapsed attempt reconciles against reachability");
        assert!(claim_collectable(&claim(false), &roots, &Claims::default(), false), "finished erase leaves claim collectable");
    }

    #[test]
    fn an_upload_stays_until_its_writer_epoch_is_fenced() {
        let object = ObjectKey::new("~objects/ab/0000000000000002").unwrap();
        let roots = RootSet { registered_epoch: 5, published: BTreeSet::from([(7, [1; 32])]), ..RootSet::default() };
        let claims = Claims::default();
        let claim_of = |epoch, fence, rooted| ClaimEvidence {
            database: DB,
            claimant: ClaimantKind::WriterEpoch { epoch, fence, rooted },
            object: object.clone(),
        };
        let claim = |epoch, fence| claim_of(epoch, fence, true);
        let parked = Some(WriterFence::parked(5));
        assert!(!claim_collectable(&claim_of(5, parked, false), &roots, &claims, false), "a fenced upload that no root covers holds");
        assert!(!claim_collectable(&claim_of(4, None, false), &roots, &claims, false), "so does one of a superseded epoch");
        assert!(claim_collectable(&claim_of(5, None, false), &roots, &claims, true), "the end of the database releases it");
        assert!(!claim_collectable(&claim(5, None), &roots, &claims, false), "nothing says that the registered writer is fenced");
        assert!(!claim_collectable(&claim(5, Some(WriterFence::installed(5))), &roots, &claims, false), "it is the installed one");
        assert!(claim_collectable(&claim(5, Some(WriterFence::installed(6))), &roots, &claims, false), "a successor is installed");
        assert!(claim_collectable(&claim(5, parked), &roots, &claims, false), "its log is sealed");
        let last = Some(WriterFence::parked(u64::MAX));
        assert!(claim_collectable(&claim(u64::MAX - 1, last), &roots, &claims, false));
        assert!(!claim_collectable(&claim(u64::MAX, last), &roots, &claims, false));
        assert!(claim_collectable(&claim(4, None), &roots, &claims, false), "a later writer registered its roots");
        assert!(claim_collectable(&claim(0, None), &roots, &claims, false));
        let unrooted_fork = RootSet { registered_epoch: 1, live: BTreeSet::from([(DB, 7, [1; 32])]), ..RootSet::default() };
        assert!(!claim_collectable(&claim(0, parked), &unrooted_fork, &claims, false), "no fence frees the genesis of an unrooted fork");
    }

    /// The installed first image through 3, the third writer's boundary root through 5, the second image through D
    /// (Own, through 13) and the fourth writer's boundary root through 18, ranked as
    /// `RTDB.Reclaim.RootRetention.Campaign` ranks them.
    fn campaign_roots() -> [RootObjectInfo; 4] {
        [root(3, 1, 1, 30), root(5, 3, 2, 50), root(13, 3, 3, 130), root(18, 4, 4, 180)]
    }

    fn campaign_input(listed: &[&RootObjectInfo], lease: i64) -> RootRankingInput {
        RootRankingInput {
            database: DB,
            listed: listed.iter().map(|root| (*root).clone()).collect(),
            roots: RootSet {
                published: listed.iter().filter_map(|root| root.coord()).collect(),
                ..RootSet::default()
            },
            restorable_version: Version(13),
            restorable_time: Some(Timestamp(kernel_step::root_restore_time(Some(200), 130, 170, None, lease))),
            ..RootRankingInput::default()
        }
    }

    fn verdicts(input: &RootRankingInput) -> Vec<RootDecision> {
        rank_root_objects(input).into_iter().map(|(_, decision)| decision).collect()
    }

    #[test]
    fn the_first_image_waits_for_the_reader_release_and_the_boundary_root_for_the_next_rotation() {
        let [image1, boundary, image2, fourth] = campaign_roots();

        let held = campaign_input(&[&image1, &boundary, &image2], 30);
        assert_eq!(verdicts(&held), vec![RootDecision::RestorableFloor, RootDecision::PreviousRoot, RootDecision::NewestRoot]);

        let delayed = campaign_input(&[&image1, &boundary, &image2], 70);
        assert_eq!(verdicts(&delayed), vec![RootDecision::Delete, RootDecision::PreviousRoot, RootDecision::NewestRoot]);

        let released = campaign_input(&[&image1, &boundary, &image2], 130);
        assert_eq!(retired_keys(&released), vec![image1.key.clone()]);
        assert_eq!(verdicts(&released), vec![RootDecision::Delete, RootDecision::PreviousRoot, RootDecision::NewestRoot]);

        let rotated = campaign_input(&[&image1, &boundary, &image2, &fourth], 130);
        assert_eq!(retired_keys(&rotated), vec![image1.key, boundary.key]);
        assert_eq!(verdicts(&rotated), vec![
            RootDecision::Delete,
            RootDecision::Delete,
            RootDecision::PreviousRoot,
            RootDecision::NewestRoot,
        ]);
    }

    #[test]
    fn a_pin_fork_edge_or_missing_boundary_keeps_the_first_image_and_only_the_selected_basis_releases_the_window() {
        let [image1, boundary, image2, _] = campaign_roots();
        let released = campaign_input(&[&image1, &boundary, &image2], 130);

        let pinned = RootRankingInput { pin_floor: Some(Timestamp(30)), ..released.clone() };
        assert_eq!(rank_root_objects(&pinned)[0], (image1.key.clone(), RootDecision::RestorableFloor));

        let forked = RootRankingInput { fork_edge_roots: BTreeSet::from([image1.coord().unwrap()]), ..released.clone() };
        assert_eq!(rank_root_objects(&forked)[0], (image1.key.clone(), RootDecision::ForkEdge));

        let unbounded = campaign_input(&[&image1, &image2], 130);
        assert_eq!(verdicts(&unbounded), vec![RootDecision::PreviousRoot, RootDecision::NewestRoot]);

        let replaced = RootRankingInput {
            replacement: Some(RetainedRootReplacement { basis: image2.coord().unwrap(), materialized_birth: None }),
            ..released.clone()
        };
        assert_eq!(verdicts(&replaced), vec![RootDecision::Delete, RootDecision::Delete, RootDecision::NewestRoot]);

        let stale = RootRankingInput {
            replacement: Some(RetainedRootReplacement { basis: boundary.coord().unwrap(), materialized_birth: None }),
            ..released.clone()
        };
        assert_eq!(verdicts(&stale), verdicts(&released));
    }
}
