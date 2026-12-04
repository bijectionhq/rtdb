//! An erase by predicate (rtdb-multi `PredicateEraseReachesDescendants`): the key its predicate is sealed under, and
//! which resolutions of it a read or an erase pass applies. Nothing here reads storage.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_types::{Iid, Timestamp};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

/// The digest an erase request's key is recorded under, so that no record name holds the key.
pub(crate) fn request_digest(key: &[u8]) -> [u8; 32] {
    Sha256::digest(key).into()
}

/// The key-home id of the predicate key of `issuer`'s erase under the request whose key digests to `request`: a retry
/// of the request names the same key.
pub(crate) fn key_id(issuer: Uuid, request: [u8; 32]) -> [u8; 16] {
    let mut hash = Sha256::new();
    hash.update(b"rtdb/erase-predicate-key/v1\0");
    hash.update(issuer.as_bytes());
    hash.update(request);
    hash.finalize()[..16].try_into().expect("a SHA-256 digest holds 16 bytes")
}

/// Who resolved a predicate for one database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Resolver {
    /// Its writer, at its head.
    Writer,
    /// The erase job, from the root at `through` whose cut is at `cut`.
    Root { through: u64, cut: Timestamp },
}

impl Resolver {
    /// Whether this resolution holds every version at or below `t_e` the database will ever hold.
    pub(crate) fn complete(self, t_e: Timestamp) -> bool {
        match self {
            Self::Writer => true,
            Self::Root { cut, .. } => cut >= t_e,
        }
    }
}

/// Every resolution recorded for one predicate erase, by database and resolver.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Resolutions(BTreeMap<Uuid, BTreeMap<Resolver, BTreeSet<Iid>>>);

impl Resolutions {
    pub(crate) fn insert(&mut self, database: Uuid, resolver: Resolver, iids: BTreeSet<Iid>) {
        self.0.entry(database).or_default().insert(resolver, iids);
    }

    #[cfg(test)]
    pub(crate) fn has_writer(&self, database: Uuid) -> bool {
        self.0.get(&database).is_some_and(|by| by.contains_key(&Resolver::Writer))
    }

    pub(crate) fn complete(&self, database: Uuid, t_e: Timestamp) -> bool {
        self.0.get(&database).is_some_and(|by| by.keys().any(|resolver| resolver.complete(t_e)))
    }

    /// Every iid any resolution names: each names an entity the predicate holds, so the union masks nothing the
    /// predicate does not name, whichever database's resolution brought it.
    pub(crate) fn all(&self) -> BTreeSet<Iid> {
        self.0.values().flat_map(|by| by.values().flatten().copied()).collect()
    }
}

/// One predicate erase as a read or a pass decides about it: its issuer, its admission time and its scope.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PredicateErase<'a> {
    pub(crate) issuer: Uuid,
    pub(crate) t_e: Timestamp,
    /// The issuer and every descendant its lineage manifests named when the entry was written.
    pub(crate) scope: &'a [Uuid],
    pub(crate) resolutions: &'a Resolutions,
}

/// What a read of one database does about a predicate entry of its chain before it masks with it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReadResolve {
    /// The recorded resolutions name every version it reads at or below `t_e`.
    Recorded,
    /// It resolves the predicate at its own head, and records what it finds where `record`.
    Resolve { record: bool },
}

impl PredicateErase<'_> {
    /// What a read of `reader`, whose lineage chain is `chain`, does: its writer when `writer`.
    /// The issuer's resolution is the entry itself. A database of the scope resolves until it has a complete
    /// resolution, and only its writer records. A database outside the scope, forked after the entry, holds at or below
    /// `t_e` only what it inherited, so it resolves only while a database of its chain has no complete resolution.
    pub(crate) fn read_resolve(&self, reader: Uuid, chain: &[Uuid], writer: bool) -> ReadResolve {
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
    pub(crate) fn job_resolves(&self, member: Uuid) -> bool {
        member != self.issuer && self.scope.contains(&member) && !self.resolutions.complete(member, self.t_e)
    }

    /// Whether the predicate key is spent, so that no root a fork can still be cut from needs it: every database of the
    /// scope not `disposed` has a complete resolution, the issuer's being its entry, and every one with a root, `rooted`,
    /// is `covered` by the job. A database with no root yet is resolved by its writer, whose log a fork may still be
    /// cut from.
    pub(crate) fn key_spent(&self, disposed: &BTreeSet<Uuid>, rooted: &BTreeSet<Uuid>, covered: &BTreeSet<Uuid>) -> bool {
        self.scope.iter().filter(|database| !disposed.contains(database)).all(|database| {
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

    fn iids(bytes: &[u8]) -> BTreeSet<Iid> {
        bytes.iter().map(|byte| Iid([*byte; 16])).collect()
    }

    fn erase<'a>(scope: &'a [Uuid], resolutions: &'a Resolutions) -> PredicateErase<'a> {
        PredicateErase { issuer: ISSUER, t_e: T_E, scope, resolutions }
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
        assert_eq!(erase(&scope, &resolutions).read_resolve(ISSUER, &[], true), ReadResolve::Recorded, "the entry is the issuer's");
        assert_eq!(erase(&scope, &resolutions).read_resolve(CHILD, &[ISSUER], true), ReadResolve::Resolve { record: true });
        assert_eq!(erase(&scope, &resolutions).read_resolve(CHILD, &[ISSUER], false), ReadResolve::Resolve { record: false });

        resolutions.insert(CHILD, Resolver::Root { through: 7, cut: Timestamp(99) }, iids(&[2]));
        assert_eq!(erase(&scope, &resolutions).read_resolve(CHILD, &[ISSUER], true), ReadResolve::Resolve { record: true },
            "a root cut before the erase may miss what the child held live");
        resolutions.insert(CHILD, Resolver::Root { through: 8, cut: Timestamp(200) }, iids(&[2]));
        assert_eq!(erase(&scope, &resolutions).read_resolve(CHILD, &[ISSUER], true), ReadResolve::Recorded,
            "a root cut after the erase holds every version at or below it");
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
        assert_eq!(erase(&scope, &resolutions).read_resolve(LATER, &chain, true), ReadResolve::Resolve { record: false },
            "a root cut before the erase may miss what the child held live");
        resolutions.insert(CHILD, Resolver::Writer, iids(&[3]));
        assert_eq!(erase(&scope, &resolutions).read_resolve(LATER, &chain, true), ReadResolve::Recorded);
        assert_eq!(erase(&scope, &resolutions).read_resolve(LATER, &[ISSUER], true), ReadResolve::Recorded,
            "a fork of the issuer itself inherits what the entry names");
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
        assert!(!erase.job_resolves(LATER), "a database outside the scope inherits what it holds at or below t_e");
    }

    #[test]
    fn the_predicate_key_is_spent_once_every_live_database_of_the_scope_is_completely_resolved_and_every_rooted_one_covered() {
        let scope = [ISSUER, CHILD, GRANDCHILD];
        let mut resolutions = Resolutions::default();
        let none = BTreeSet::new();
        let rooted = BTreeSet::from([ISSUER, CHILD]);
        let covered = BTreeSet::from([ISSUER, CHILD]);
        assert!(!erase(&scope, &resolutions).key_spent(&none, &rooted, &covered));
        resolutions.insert(CHILD, Resolver::Root { through: 7, cut: Timestamp(99) }, iids(&[2]));
        assert!(!erase(&scope, &resolutions).key_spent(&none, &rooted, &covered), "a root cut before the erase is not complete");
        resolutions.insert(CHILD, Resolver::Root { through: 8, cut: Timestamp(101) }, iids(&[2]));
        assert!(!erase(&scope, &resolutions).key_spent(&none, &rooted, &covered),
            "a database with no root yet may hold versions at or below t_e in its log, which a fork can be cut from");
        assert!(erase(&scope, &resolutions).key_spent(&BTreeSet::from([GRANDCHILD]), &rooted, &covered),
            "a disposed database is read by nothing");
        resolutions.insert(GRANDCHILD, Resolver::Writer, iids(&[3]));
        assert!(erase(&scope, &resolutions).key_spent(&none, &rooted, &covered));
        assert!(!erase(&scope, &resolutions).key_spent(&none, &rooted, &BTreeSet::from([CHILD])), "the issuer is not covered yet");
    }
}
