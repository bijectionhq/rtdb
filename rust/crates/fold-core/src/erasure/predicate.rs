//! Erase predicates (typed entity-id ranges) and predicate resolution rules (rtdb
//! `PredicateEraseReachesDescendants`). Nothing here reads storage.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_value::{
    error::{Anomaly, Result},
    id::{EntityId, Iid, TypedRange},
    timestamp::Timestamp,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

/// Which entities an erase by predicate names: those whose id lies in one of its typed ranges.
/// A predicate names ids, never iids, so it is evaluated where the id is read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErasePredicate {
    ranges: Vec<TypedRange>,
}

impl ErasePredicate {
    /// Refuses [`rtdb_value::id::INVALID_TYPED_RANGE`] for no ranges, which name no entity.
    pub fn new(ranges: Vec<TypedRange>) -> Result<Self> {
        if ranges.is_empty() {
            return Err(Anomaly::from_code(crate::errors::INVALID_TYPED_RANGE, "An erase predicate holds at least one range"));
        }
        Ok(Self { ranges })
    }

    /// The predicate over adapter keys: each byte range `[start, end)` names the string ids and the binary ids whose
    /// bytes lie in it, and the range with an empty start and no end names every id.
    pub fn over_keys(ranges: impl IntoIterator<Item = (Vec<u8>, Option<Vec<u8>>)>) -> Result<Self> {
        const STRING: u8 = 0;
        const BINARY: u8 = 4;
        let mut typed = Vec::new();
        for (start, end) in ranges {
            if start.is_empty() && end.is_none() {
                typed.push(TypedRange::new(Vec::new(), None)?);
                continue;
            }
            for tag in [STRING, BINARY] {
                let bound = |bytes: &[u8]| [&[tag][..], bytes].concat();
                typed.push(TypedRange::new(bound(&start), Some(end.as_deref().map_or_else(|| vec![tag + 1], bound)))?);
            }
        }
        Self::new(typed)
    }

    pub fn ranges(&self) -> &[TypedRange] { &self.ranges }

    pub fn matches(&self, id: &EntityId) -> bool {
        self.ranges.iter().any(|range| range.contains(id))
    }

    /// [`Self::matches`] over the id whose [`EntityId::handle_bytes`] are `handle`, for a reader that holds the
    /// encoding rather than the id.
    pub fn matches_handle(&self, handle: &[u8]) -> bool {
        self.ranges.iter().any(|range| range.contains_handle(handle))
    }
}

/// The digest an erase request's key is recorded under, so that no record name holds the key.
pub fn request_digest(key: &[u8]) -> [u8; 32] {
    Sha256::digest(key).into()
}

/// The key-home id of the predicate key of `issuer`'s erase under the request whose key digests to `request`: a retry
/// of the request names the same key.
pub fn key_id(issuer: Uuid, request: [u8; 32]) -> [u8; 16] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/erase-predicate-key/v1\0");
    hash.update(issuer.as_bytes());
    hash.update(request);
    hash.finalize()[..16].try_into().expect("a SHA-256 digest holds 16 bytes")
}

/// Who resolved a predicate for one database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Resolver {
    /// At its head: by its writer, or by its disposal from the root its ended head is held at.
    Writer,
    /// The erase job, from the root at `through` whose cut is at `cut`.
    Root { through: u64, cut: Timestamp },
}

impl Resolver {
    /// Whether this resolution holds every version at or below `t_e` the database will ever hold.
    pub fn complete(self, t_e: Timestamp) -> bool {
        match self {
            Self::Writer => true,
            Self::Root { cut, .. } => cut >= t_e,
        }
    }
}

/// Every resolution recorded for one predicate erase, by database and resolver.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Resolutions(BTreeMap<Uuid, BTreeMap<Resolver, BTreeSet<Iid>>>);

impl Resolutions {
    pub fn insert(&mut self, database: Uuid, resolver: Resolver, iids: BTreeSet<Iid>) {
        self.0.entry(database).or_default().insert(resolver, iids);
    }

    #[cfg(test)]
    pub fn has_writer(&self, database: Uuid) -> bool {
        self.0.get(&database).is_some_and(|by| by.contains_key(&Resolver::Writer))
    }

    pub fn complete(&self, database: Uuid, t_e: Timestamp) -> bool {
        self.0.get(&database).is_some_and(|by| by.keys().any(|resolver| resolver.complete(t_e)))
    }

    /// Every iid any resolution names: each names an entity the predicate holds, so the union masks nothing the
    /// predicate does not name, whichever database's resolution brought it.
    pub fn all(&self) -> BTreeSet<Iid> {
        self.0.values().flat_map(|by| by.values().flatten().copied()).collect()
    }
}

/// One predicate erase as a read or a pass decides about it: its issuer, its admission time and its scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PredicateErase<'a> {
    pub issuer: Uuid,
    pub t_e: Timestamp,
    /// The issuer and every descendant its lineage manifests named when the entry was written.
    pub scope: &'a [Uuid],
    pub resolutions: &'a Resolutions,
}

/// What a read of one database does about a predicate entry of its chain before it masks with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadResolve {
    /// The recorded resolutions name every version it reads at or below `t_e`.
    Recorded,
    /// It resolves the predicate at its own head, and records what it finds where `record`.
    Resolve { record: bool },
}

impl PredicateErase<'_> {
    /// What a read of `reader`, whose lineage chain is `chain`, does: its writer when `writer`.
    pub fn read_resolve(&self, reader: Uuid, chain: &[Uuid], writer: bool) -> ReadResolve {
        if reader == self.issuer || self.resolutions.complete(reader, self.t_e) {
            return ReadResolve::Recorded;
        }
        if self.scope.contains(&reader) {
            return ReadResolve::Resolve { record: writer };
        }
        let inherited = chain.iter()
            .filter(|database| **database != self.issuer && self.scope.contains(database))
            .all(|database| self.resolutions.complete(*database, self.t_e));
        if inherited { ReadResolve::Recorded } else { ReadResolve::Resolve { record: false } }
    }

    /// Whether the erase job resolves `member` from the root it walks: a database of the scope, other than the
    /// issuer, with no complete resolution.
    pub fn job_resolves(&self, member: Uuid) -> bool {
        member != self.issuer && self.scope.contains(&member) && !self.resolutions.complete(member, self.t_e)
    }

    /// Whether the predicate key is spent, so that no root a fork can still be cut from needs it: every database of the
    /// scope, rooted, rootless or disposed, has a complete resolution recorded, the issuer's being its entry, and every
    /// one with a root, `rooted`, is `covered` by the job.
    pub fn key_spent(&self, rooted: &BTreeSet<Uuid>, covered: &BTreeSet<Uuid>) -> bool {
        self.scope.iter().all(|database| {
            (!rooted.contains(database) || covered.contains(database))
                && (*database == self.issuer || self.resolutions.complete(*database, self.t_e))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ISSUER: Uuid = Uuid::from_u128(1);
    const CHILD: Uuid = Uuid::from_u128(2);
    const GRANDCHILD: Uuid = Uuid::from_u128(3);
    const LATER: Uuid = Uuid::from_u128(4);
    const T_E: Timestamp = Timestamp(100);

    fn string(text: &str) -> EntityId { EntityId::String(text.into()) }

    fn iids(bytes: &[u8]) -> BTreeSet<Iid> {
        bytes.iter().map(|byte| Iid([*byte; 16])).collect()
    }

    fn erase<'a>(scope: &'a [Uuid], resolutions: &'a Resolutions) -> PredicateErase<'a> {
        PredicateErase { issuer: ISSUER, t_e: T_E, scope, resolutions }
    }

    #[test]
    fn a_key_range_names_the_string_and_binary_ids_its_bytes_spell_and_no_other_type() {
        let predicate = ErasePredicate::over_keys([(b"s".to_vec(), Some(b"t".to_vec()))]).unwrap();
        for (id, named) in [
            (string("s"), true), (string("sz"), true), (string("t"), false), (string("a"), false),
            (EntityId::Binary(b"sa".to_vec()), true), (EntityId::Binary(b"u".to_vec()), false),
            (EntityId::Keyword(rtdb_value::id::Keyword::from_name("sa")), false), (EntityId::Integer(1), false),
        ] {
            assert_eq!(predicate.matches(&id), named, "{id:?}");
            assert_eq!(predicate.matches_handle(&id.handle_bytes()), named, "{id:?} by its handle");
        }
    }

    #[test]
    fn an_open_key_range_holds_every_string_above_its_start_and_the_whole_range_every_id() {
        let open = ErasePredicate::over_keys([(b"m".to_vec(), None)]).unwrap();
        assert!(open.matches(&string("zzz")) && !open.matches(&string("a")) && !open.matches(&EntityId::Integer(9)));
        let whole = ErasePredicate::over_keys([(Vec::new(), None)]).unwrap();
        assert!([string("a"), EntityId::Integer(-3), EntityId::Uuid([7; 16])].iter().all(|id| whole.matches(id)));
    }

    #[test]
    fn a_predicate_with_no_range_or_an_inverted_one_is_refused() {
        assert_eq!(ErasePredicate::new(Vec::new()).unwrap_err().code.name, rtdb_value::id::INVALID_TYPED_RANGE);
        assert_eq!(ErasePredicate::over_keys([(b"t".to_vec(), Some(b"s".to_vec()))]).unwrap_err().code.name, rtdb_value::id::INVALID_TYPED_RANGE);
    }

    #[test]
    fn a_typed_predicate_names_integer_ids_by_their_order() {
        let predicate = ErasePredicate::new(vec![
            TypedRange::between(&EntityId::Integer(-5), Some(&EntityId::Integer(5))).unwrap(),
        ]).unwrap();
        assert!(predicate.matches(&EntityId::Integer(-5)) && predicate.matches(&EntityId::Integer(4)));
        assert!(!predicate.matches(&EntityId::Integer(5)) && !predicate.matches(&string("0")));
    }

    #[test]
    fn a_retry_names_the_same_predicate_key_and_another_request_or_issuer_another() {
        let request = request_digest(b"key");
        assert_eq!(key_id(ISSUER, request), key_id(ISSUER, request_digest(b"key")));
        assert_ne!(key_id(ISSUER, request), key_id(ISSUER, request_digest(b"other key")));
        assert_ne!(key_id(ISSUER, request), key_id(CHILD, request));
    }

    #[test]
    fn a_root_resolution_is_complete_only_from_a_root_cut_at_or_after_the_erase() {
        assert!(Resolver::Writer.complete(T_E));
        assert!(Resolver::Root { through: 9, cut: T_E }.complete(T_E));
        assert!(!Resolver::Root { through: 9, cut: Timestamp(99) }.complete(T_E));
    }

    #[test]
    fn a_child_of_the_scope_resolves_until_it_is_completely_resolved_and_only_its_writer_records() {
        let scope = [ISSUER, CHILD];
        let mut resolutions = Resolutions::default();
        assert_eq!(erase(&scope, &resolutions).read_resolve(ISSUER, &[], true), ReadResolve::Recorded);
        assert_eq!(erase(&scope, &resolutions).read_resolve(CHILD, &[ISSUER], true), ReadResolve::Resolve { record: true });
        assert_eq!(erase(&scope, &resolutions).read_resolve(CHILD, &[ISSUER], false), ReadResolve::Resolve { record: false });

        resolutions.insert(CHILD, Resolver::Root { through: 7, cut: Timestamp(99) }, iids(&[2]));
        assert_eq!(erase(&scope, &resolutions).read_resolve(CHILD, &[ISSUER], true), ReadResolve::Resolve { record: true });
        resolutions.insert(CHILD, Resolver::Root { through: 8, cut: Timestamp(200) }, iids(&[2]));
        assert_eq!(erase(&scope, &resolutions).read_resolve(CHILD, &[ISSUER], true), ReadResolve::Recorded);
        let mut written = Resolutions::default();
        written.insert(CHILD, Resolver::Writer, iids(&[3]));
        assert_eq!(erase(&scope, &written).read_resolve(CHILD, &[ISSUER], false), ReadResolve::Recorded);
    }

    #[test]
    fn a_fork_taken_after_the_erase_resolves_only_while_an_ancestor_of_the_scope_is_unresolved() {
        let scope = [ISSUER, CHILD];
        let mut resolutions = Resolutions::default();
        let chain = [CHILD, ISSUER];
        assert_eq!(erase(&scope, &resolutions).read_resolve(LATER, &chain, true), ReadResolve::Resolve { record: false });
        resolutions.insert(CHILD, Resolver::Root { through: 7, cut: Timestamp(99) }, iids(&[2]));
        assert_eq!(erase(&scope, &resolutions).read_resolve(LATER, &chain, true), ReadResolve::Resolve { record: false });
        resolutions.insert(CHILD, Resolver::Writer, iids(&[3]));
        assert_eq!(erase(&scope, &resolutions).read_resolve(LATER, &chain, true), ReadResolve::Recorded);
        assert_eq!(erase(&scope, &resolutions).read_resolve(LATER, &[ISSUER], true), ReadResolve::Recorded);
    }

    #[test]
    fn every_resolution_of_every_database_is_masked_together() {
        let mut resolutions = Resolutions::default();
        resolutions.insert(CHILD, Resolver::Writer, iids(&[2]));
        resolutions.insert(CHILD, Resolver::Root { through: 7, cut: Timestamp(99) }, iids(&[5]));
        resolutions.insert(LATER, Resolver::Writer, iids(&[2, 4]));
        assert_eq!(resolutions.all(), iids(&[2, 4, 5]));
        assert_eq!(Resolutions::default().all(), BTreeSet::new());
    }

    #[test]
    fn the_job_resolves_each_unresolved_database_of_the_scope_but_the_issuer() {
        let scope = [ISSUER, CHILD, GRANDCHILD];
        let mut resolutions = Resolutions::default();
        resolutions.insert(GRANDCHILD, Resolver::Writer, iids(&[3]));
        let erase = erase(&scope, &resolutions);
        assert!(!erase.job_resolves(ISSUER));
        assert!(erase.job_resolves(CHILD));
        assert!(!erase.job_resolves(GRANDCHILD));
        assert!(!erase.job_resolves(LATER));
    }

    #[test]
    fn the_predicate_key_is_spent_once_every_database_of_the_scope_is_completely_resolved_and_every_rooted_one_covered() {
        let scope = [ISSUER, CHILD, GRANDCHILD];
        let mut resolutions = Resolutions::default();
        let rooted = BTreeSet::from([ISSUER, CHILD]);
        let covered = BTreeSet::from([ISSUER, CHILD]);
        assert!(!erase(&scope, &resolutions).key_spent(&rooted, &covered));
        resolutions.insert(CHILD, Resolver::Root { through: 7, cut: Timestamp(99) }, iids(&[2]));
        assert!(!erase(&scope, &resolutions).key_spent(&rooted, &covered));
        resolutions.insert(CHILD, Resolver::Root { through: 8, cut: Timestamp(101) }, iids(&[2]));
        assert!(!erase(&scope, &resolutions).key_spent(&rooted, &covered));
        resolutions.insert(GRANDCHILD, Resolver::Writer, iids(&[3]));
        assert!(erase(&scope, &resolutions).key_spent(&rooted, &covered));
        assert!(!erase(&scope, &resolutions).key_spent(&rooted, &BTreeSet::from([CHILD])));
    }
}
