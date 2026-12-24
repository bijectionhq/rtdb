//! The names that the catalogs of a pass reach, so that no catalog is walked again for each object.
//!
//! The databases of a family share most of their files. Each name is held once under a number, and each catalog is a set of
//! numbers. A family of 200 roots over 100,000 files then takes a few megabytes.

use super::*;

/// How many names one catalog may add. A larger catalog is walked for each question.
pub(super) const MAX_NAMES_OF_ROOT: usize = 65_536;
/// How many different names are held, and how many words of 64 names over all catalogs. At a bound everything is forgotten
/// and read again as it is asked for.
const MAX_NAMES: usize = 1 << 18;
const MAX_WORDS: usize = 1 << 20;

/// A catalog, and whether it is asked as a birth catalog.
type Asked = (CatalogRoot, bool);

/// What is known of a catalog that was walked before.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Remembered {
    /// Whether it names the object.
    Names(Walked<bool>),
    /// It names more objects than are held.
    TooLarge,
}

/// Passive: which catalog names which object. A root is content-addressed, so what one names is read once in a pass.
#[derive(Default)]
pub(super) struct RootNames {
    numbers: BTreeMap<ObjectKey, u32>,
    roots: BTreeMap<Asked, Option<Walked<Vec<u64>>>>,
    words: usize,
}

impl RootNames {
    /// `None` where the catalog was not walked yet, or was forgotten.
    pub(super) fn recall(&self, asked: &Asked, object: &ObjectKey) -> Option<Remembered> {
        let Some(names) = self.roots.get(asked)? else { return Some(Remembered::TooLarge) };
        let named = self.numbers.get(object).is_some_and(|&number| {
            let (word, bit) = place(number);
            names.seen().get(word).is_some_and(|held| held & bit != 0)
        });
        Some(Remembered::Names(Walked::new(named, names.is_gapped().then_some(()))))
    }

    /// Keeps what the walk of a catalog collected, `None` where it names too many objects.
    pub(super) fn keep(&mut self, asked: Asked, names: Walked<Option<BTreeSet<ObjectKey>>>) {
        let gapped = names.is_gapped();
        let Some(names) = (match names { Walked::Whole(names) | Walked::Gapped(names, ()) => names }) else {
            self.roots.insert(asked, None);
            return;
        };
        if self.numbers.len() + names.len() > MAX_NAMES || self.words >= MAX_WORDS { *self = Self::default(); }
        let mut set = Vec::new();
        for name in names {
            // The bound above keeps every number far below the end of its type.
            let next = self.numbers.len() as u32;
            let (word, bit) = place(*self.numbers.entry(name).or_insert(next));
            if set.len() <= word { set.resize(word + 1, 0); }
            set[word] |= bit;
        }
        self.words += set.len();
        self.roots.insert(asked, Some(Walked::new(set, gapped.then_some(()))));
    }
}

/// The word of `number` in a set, and its bit there.
fn place(number: u32) -> (usize, u64) { ((number / 64) as usize, 1 << (number % 64)) }

#[cfg(test)]
mod tests {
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
        assert_eq!(names.recall(&root(3), &name(8)), Some(Remembered::TooLarge));
        let birth = (root(1).0, true);
        assert_eq!(names.recall(&birth, &name(1)), None, "the same root asked as a birth catalog is another question");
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
