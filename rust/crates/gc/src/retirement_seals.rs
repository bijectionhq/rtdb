use std::collections::{BTreeMap, BTreeSet};

use rtdb_unit_contract::key::ObjectKey;
use rtdb_keys::names::UnitSeal;

#[path = "retirement_seals_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retirement_seals_step;
use retirement_seals_step as step;
use step::{Mark, Reason, Visit};

/// Visit sealed successors first so a retry can recover them from the original seals, and each replacement in `links`
/// before the original that names it.
pub fn settlement_order(
    mut recorded: Vec<ObjectKey>, seals: &[(ObjectKey, UnitSeal)], links: &[(ObjectKey, ObjectKey)],
) -> Vec<ObjectKey> {
    let mut ordered: Vec<_> = seals.iter().map(|(key, _)| key)
        .filter(|key| !recorded.contains(key)).cloned().collect();
    ordered.append(&mut recorded);
    let listed: BTreeSet<&ObjectKey> = ordered.iter().collect();
    let mut replacements: BTreeMap<&ObjectKey, Vec<&ObjectKey>> = BTreeMap::new();
    for (original, replacement) in links {
        if listed.contains(replacement) { replacements.entry(original).or_default().push(replacement); }
    }
    postorder(&ordered, &replacements)
}

fn postorder(ordered: &[ObjectKey], replacements: &BTreeMap<&ObjectKey, Vec<&ObjectKey>>) -> Vec<ObjectKey> {
    let mut opened = BTreeSet::new();
    let mut replacements_first = Vec::with_capacity(ordered.len());
    let mut stack = Vec::new();
    let mut roots = ordered.iter();
    while let Some((key, followed)) = next_seal(&mut stack, &mut roots) {
        match step::visit(followed, opened.insert(key)) {
            Visit::Emit => replacements_first.push(key.clone()),
            Visit::Skip => {}
            Visit::Descend => {
                stack.push((key, true));
                stack.extend(replacements.get(key).into_iter().flatten().map(|&replacement| (replacement, false)));
            }
        }
    }
    replacements_first
}

fn next_seal<'a>(
    stack: &mut Vec<(&'a ObjectKey, bool)>, roots: &mut std::slice::Iter<'a, ObjectKey>,
) -> Option<(&'a ObjectKey, bool)> {
    let (entry, advance) = step::next_entry(stack.pop(), roots.as_slice().first());
    if advance { let _ = roots.next(); }
    entry
}

/// The originals that stay because a replacement they lead to has to wait, or because an object they lead to is gone and
/// took the names behind it along.
pub struct Originals<'a> {
    of: BTreeMap<&'a ObjectKey, Vec<&'a ObjectKey>>,
    marks: BTreeMap<&'a ObjectKey, Mark>,
}

impl<'a> Originals<'a> {
    pub fn of(links: &'a [(ObjectKey, ObjectKey)], unfollowed: &'a [ObjectKey]) -> Self {
        let mut of: BTreeMap<&ObjectKey, Vec<&ObjectKey>> = BTreeMap::new();
        for (original, replacement) in links { of.entry(replacement).or_default().push(original); }
        let mut originals = Self { of, marks: BTreeMap::new() };
        for object in unfollowed { originals.propagate(vec![object], Reason::Loss); }
        originals
    }

    /// Holds every original that leads to `replacement`, over any number of links.
    pub fn replacement_waits(&mut self, replacement: &ObjectKey) {
        let above = self.of.get(replacement).cloned().unwrap_or_default();
        self.propagate(above, Reason::Wait);
    }

    fn propagate(&mut self, mut above: Vec<&'a ObjectKey>, reason: Reason) {
        while let Some(original) = above.pop() {
            if let Some(mark) = step::advance(self.marks.get(original).copied(), reason) {
                self.marks.insert(original, mark);
                above.extend(self.of.get(original).into_iter().flatten());
            }
        }
    }

    pub fn holds(&self, original: &ObjectKey) -> bool { step::holds(self.marks.get(original).copied()) }

    /// Whether `object` is gone with the names behind it, or leads to such an object.
    pub fn leads_to_unfollowed(&self, object: &ObjectKey) -> bool { step::lost(self.marks.get(object).copied()) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_keys::names::LineageId;

    #[test]
    fn settlement_visits_sealed_successors_before_every_recorded_object() {
        let first = ObjectKey::new("first").unwrap();
        let second = ObjectKey::new("second").unwrap();
        let successor = ObjectKey::new("successor").unwrap();
        let seal = UnitSeal { lineage: LineageId([1; 16]), keyring: [2; 16], object: 3 };
        let seals = [(second.clone(), seal), (successor.clone(), seal)];
        let order = settlement_order(vec![first.clone(), second.clone()], &seals, &[]);
        assert_eq!(order, vec![successor, first, second]);
    }

    #[test]
    fn a_replacement_goes_before_its_original_and_holds_it_while_it_waits() {
        let key = |name: &str| ObjectKey::new(name).unwrap();
        let seal = UnitSeal { lineage: LineageId([1; 16]), keyring: [2; 16], object: 3 };
        let links = [(key("original"), key("patch")), (key("patch"), key("replacement")), (key("replacement"), key("patch"))];
        let seals = [(key("patch"), seal), (key("replacement"), seal)];
        // The record itself can list a replacement after its original, and a loop of links ends.
        let order = settlement_order(vec![key("original"), key("other")], &seals, &links[..2]);
        assert_eq!(order, vec![key("replacement"), key("patch"), key("original"), key("other")]);
        assert_eq!(settlement_order(vec![key("original"), key("replacement")], &seals[..1], &links[..2]),
            vec![key("replacement"), key("patch"), key("original")]);
        assert_eq!(settlement_order(vec![key("original")], &seals, &links).len(), 3);

        let mut originals = Originals::of(&links, &[]);
        assert!(!originals.holds(&key("original")));
        originals.replacement_waits(&key("other"));
        assert!(!originals.holds(&key("original")));
        originals.replacement_waits(&key("replacement"));
        assert!(originals.holds(&key("original")) && originals.holds(&key("patch")));
        assert!(!originals.holds(&key("other")));

        let gone = [key("replacement")];
        let mut originals = Originals::of(&links[..2], &gone);
        for held in ["original", "patch", "replacement"] { assert!(originals.leads_to_unfollowed(&key(held))); }
        assert!(!originals.leads_to_unfollowed(&key("other")) && !originals.holds(&key("original")));
        originals.replacement_waits(&key("replacement"));
        assert!(!originals.holds(&key("replacement")));
        for held in ["original", "patch"] {
            assert!(originals.holds(&key(held)) && originals.leads_to_unfollowed(&key(held)));
        }
    }
}
