use rtdb_blob::key::ObjectKey;
use rtdb_keys::names::UnitSeal;

/// Visit sealed successors first so a retry can recover them from the original seals.
pub(super) fn settlement_order(mut recorded: Vec<ObjectKey>, seals: &[(ObjectKey, UnitSeal)]) -> Vec<ObjectKey> {
    let mut ordered: Vec<_> = seals.iter().map(|(key, _)| key)
        .filter(|key| !recorded.contains(key)).cloned().collect();
    ordered.append(&mut recorded);
    ordered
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
        let order = settlement_order(vec![first.clone(), second.clone()], &seals);
        assert_eq!(order, vec![successor, first, second]);
    }
}
