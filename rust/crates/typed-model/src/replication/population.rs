//! A maintained multiset and its exact release position, persisted together.
//! The application verifies the input source and supplies column semantics.
//! Only a complete population can cross a gap in the ordered stream.

use std::collections::BTreeMap;
use serde::{Serialize, Deserialize};
use super::{Cursor, Refusal};
use self::population_step::Corrected;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod population_step;

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    Cursor(Refusal),
    InvalidWeight,
    Order,
    Gap,
}

/// A key that can be retained in a durable population. The selection binds
/// the meaning and codec of the key, including any program generation.
pub trait Contribution: Ord + Clone + Serialize + serde::de::DeserializeOwned {}
impl<K: Ord + Clone + Serialize + serde::de::DeserializeOwned> Contribution for K {}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Image<S, C, K> {
    pub cursor: Cursor<S, C>,
    pub weights: Vec<(K, i64)>,
}

pub struct Population<S, C, K> {
    cursor: Cursor<S, C>,
    weights: BTreeMap<K, i64>,
}

impl<S: Eq, C: Eq, K: Clone + Ord> Population<S, C, K> {
    pub fn cursor(&self) -> &Cursor<S, C> { &self.cursor }
    pub fn weights(&self) -> &BTreeMap<K, i64> { &self.weights }

    /// The caller authenticates the image and supplies an independently selected cut.
    pub fn restore(image: Image<S, C, K>, expected: &Cursor<S, C>) -> Result<Self, Error> {
        if image.cursor != *expected { return Err(Error::Cursor(Refusal::DifferentCut)); }
        if image.weights.windows(2).any(|p| matches!(p, [left, right] if left.0 >= right.0)) {
            return Err(Error::Order);
        }
        Self::complete(None, None, image.cursor, image.weights.into_iter().collect(), |_, _| false)
    }

    pub fn image(&self) -> Image<S, C, K> where S: Clone, C: Clone {
        Image { cursor: self.cursor.clone(), weights: self.weights.iter().map(|(k, &v)| (k.clone(), v)).collect() }
    }

    pub fn complete(
        installed: Option<&Self>, prior: Option<&Cursor<S, C>>, next: Cursor<S, C>,
        weights: BTreeMap<K, i64>, monotone: impl FnOnce(&C, &C) -> bool,
    ) -> Result<Self, Error> {
        Cursor::validate_population(installed.map(Self::cursor), prior, &next, monotone).map_err(Error::Cursor)?;
        if weights.values().any(|&weight| !population_step::is_weight(weight)) { return Err(Error::InvalidWeight); }
        Ok(Self { cursor: next, weights })
    }

    /// Both inputs hold only positive weights, so differences always fit.
    pub fn changes_since(&self, prior: Option<&Self>) -> BTreeMap<K, i64> {
        let Some(prior) = prior else { return self.weights.clone() };
        let mut delta = BTreeMap::new();
        for (k, &count) in &self.weights {
            let before = population_step::weight_of(prior.weights.get(k).copied());
            if let Some(change) = population_step::change_of(count, before) { delta.insert(k.clone(), change); }
        }
        for (k, &count) in &prior.weights {
            if !self.weights.contains_key(k) { delta.insert(k.clone(), population_step::withdrawal_of(count)); }
        }
        delta
    }

    /// Stage an exact one-release correction. A failed fold leaves the prior intact.
    pub fn corrected(
        &self, prior: &Cursor<S, C>, next: Cursor<S, C>, delta: &BTreeMap<K, i64>,
        monotone: impl FnOnce(&C, &C) -> bool,
    ) -> Result<Self, Error> {
        Cursor::validate_population(Some(self.cursor()), Some(prior), &next, monotone).map_err(Error::Cursor)?;
        if !population_step::is_next_release(prior.sequence, next.sequence) { return Err(Error::Gap); }
        let mut weights = self.weights.clone();
        for (key, &change) in delta {
            match population_step::corrected(population_step::weight_of(weights.get(key).copied()), change) {
                Corrected::Refused => return Err(Error::InvalidWeight),
                Corrected::Emptied => { weights.remove(key); }
                Corrected::Weighs(count) => { weights.insert(key.clone(), count); }
            }
        }
        Ok(Self { cursor: next, weights })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn replay_and_reopen_equal_complete_population() {
        let at = |sequence| Cursor { scope: 7u8, sequence, cut: sequence };
        let base = Population::complete(None, None, at(3), BTreeMap::from([(1, 2)]), |_, _| false).unwrap();
        let delta = BTreeMap::from([(1, -2), (2, 1)]);
        assert!(matches!(base.corrected(&at(3), at(5), &delta, |a, b| a < b), Err(Error::Gap)));
        let staged = base.corrected(&at(3), at(4), &delta, |a, b| a < b).unwrap();
        assert_eq!(staged.changes_since(Some(&base)), delta);
        let mut image = staged.image();
        let restored = Population::restore(image.clone(), &at(4)).unwrap();
        assert_eq!(restored.weights(), &BTreeMap::from([(2, 1)]));
        assert!(Population::restore(image.clone(), &at(3)).is_err());
        image.weights.push((2, 1));
        assert!(matches!(Population::restore(image, &at(4)), Err(Error::Order)));
        assert!(restored.corrected(&at(4), at(5), &delta, |a, b| a < b).is_err());
        assert_eq!(restored.cursor(), &at(4));
    }
}
