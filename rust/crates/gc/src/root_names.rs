//! The names that the catalogs of a pass reach, so that no catalog is walked again for each object.
//!
//! The databases of a family share most of their files. Each name is held once under a number, and each catalog is a set of
//! numbers. A family of 200 roots over 100,000 files then takes a few megabytes.

use std::collections::{BTreeMap, BTreeSet};

use number_set::NumberSet;
use rtdb_blob::Walked;
use rtdb_unit_contract::key::ObjectKey;
use rtdb_reclaim::CatalogRoot;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod number_set;

/// How many names one catalog may add. A larger catalog is walked for each question.
pub const MAX_NAMES_OF_ROOT: usize = 65_536;
/// How many different names are held, and how many words of 64 names over all catalogs. At a bound everything is forgotten
/// and read again as it is asked for.
const MAX_NAMES: usize = 1 << 18;
const MAX_WORDS: usize = 1 << 20;

/// A catalog, and whether it is asked as a birth catalog.
pub type Asked = (CatalogRoot, bool);

/// What is known of a catalog that was walked before.
#[derive(Debug, PartialEq, Eq)]
pub enum Remembered {
    /// Whether it names the object.
    Names(Walked<bool>),
    /// It names more objects than are held.
    TooLarge,
}

/// Passive: which catalog names which object. A root is content-addressed, so what one names is read once in a pass.
#[derive(Default)]
pub struct RootNames {
    numbers: BTreeMap<ObjectKey, u32>,
    roots: BTreeMap<Asked, Option<Walked<NumberSet>>>,
    words: usize,
}

impl RootNames {
    /// `None` where the catalog was not walked yet, or was forgotten.
    pub fn recall(&self, asked: &Asked, object: &ObjectKey) -> Option<Remembered> {
        let Some(names) = self.roots.get(asked)? else { return Some(Remembered::TooLarge) };
        Some(Remembered::Names(number_set::answer(names, self.numbers.get(object).copied())))
    }

    /// Keeps what the walk of a catalog collected, `None` where it names too many objects.
    pub fn keep(&mut self, asked: Asked, names: Walked<Option<BTreeSet<ObjectKey>>>) {
        let Some(walk) = number_set::cache_walk(names) else {
            self.roots.insert(asked, None);
            return;
        };
        if number_set::reset_required(self.numbers.len(), walk.seen().len(), self.words, MAX_NAMES, MAX_WORDS) {
            *self = Self::default();
        }
        let indexed = walk.map(|names| {
            let mut set = NumberSet::empty();
            for name in names {
                // A fresh cache gets at most MAX_NAMES_OF_ROOT names, an existing cache at most MAX_NAMES in total.
                let next = self.numbers.len() as u32;
                set.add(*self.numbers.entry(name).or_insert(next));
            }
            set
        });
        self.words += indexed.seen().words();
        self.roots.insert(asked, Some(indexed));
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;

    fn name(at: usize) -> ObjectKey { ObjectKey::new(format!("~objects/{at}")).unwrap() }

    fn root(at: u64) -> Asked { ((Uuid::from_u128(1), at, [0; 32]), false) }

    fn named(answer: bool) -> Option<Remembered> { Some(Remembered::Names(Walked::Whole(answer))) }

    #[test]
    fn each_catalog_answers_for_its_own_names_and_a_gap_stays_a_gap() {
        let mut names = RootNames::default();
        assert_eq!(names.recall(&root(1), &name(1)), None);
        names.keep(root(1), Walked::Whole(Some((0..200).map(name).collect())));
        names.keep(root(2), Walked::Gapped(Some(BTreeSet::from([name(7), name(300)])), ()));
        names.keep(root(3), Walked::Whole(None));
        for at in [0, 63, 64, 199] { assert_eq!(names.recall(&root(1), &name(at)), named(true), "{at}"); }
        assert_eq!(names.recall(&root(1), &name(300)), named(false), "another catalog names it");
        assert_eq!(names.recall(&root(1), &name(301)), named(false), "no catalog names it");
        assert_eq!(names.recall(&root(2), &name(300)), Some(Remembered::Names(Walked::Gapped(true, ()))));
        assert_eq!(names.recall(&root(2), &name(8)), Some(Remembered::Names(Walked::Gapped(false, ()))));
        assert_eq!(names.recall(&root(2), &name(301)), Some(Remembered::Names(Walked::Gapped(false, ()))));
        assert_eq!(names.recall(&root(3), &name(8)), Some(Remembered::TooLarge));
        names.keep(root(2), Walked::Gapped(None, ()));
        assert_eq!(names.recall(&root(2), &name(300)), Some(Remembered::TooLarge));
        let birth = (root(1).0, true);
        assert_eq!(names.recall(&birth, &name(1)), None, "the same root asked as a birth catalog is another question");
    }

    #[test]
    fn reset_precedes_number_or_word_exhaustion() {
        assert!(!number_set::reset_required(MAX_NAMES - 2, 2, MAX_WORDS - 1, MAX_NAMES, MAX_WORDS));
        assert!(number_set::reset_required(MAX_NAMES - 2, 3, 0, MAX_NAMES, MAX_WORDS));
        assert!(number_set::reset_required(0, 0, MAX_WORDS, MAX_NAMES, MAX_WORDS));
        assert!(number_set::reset_required(1, usize::MAX, 0, MAX_NAMES, MAX_WORDS));
    }

    #[test]
    fn at_its_bound_it_forgets_and_answers_for_what_it_keeps_next() {
        let mut names = RootNames::default();
        for at in 0..5 {
            let first = at * MAX_NAMES_OF_ROOT;
            names.keep(root(at as u64), Walked::Whole(Some((first..first + MAX_NAMES_OF_ROOT).map(name).collect())));
            assert_eq!(names.recall(&root(at as u64), &name(first)), named(true));
        }
        assert_eq!(names.recall(&root(0), &name(0)), None);
        assert!(names.numbers.len() <= MAX_NAMES);
    }
}
