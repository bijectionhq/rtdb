//! Places by word, in a [`SlotTable`] that grows with them.
//!
//! The hash of a word is fixed, so the same words in the same order give the same table in every process. Nothing walks
//! the table, and no word is ever taken out.

use rtdb_value::error::Result;

use super::super::flat_keys::Place;
use super::super::group_table_step::{SlotStoreOutcome, slot_store_outcome};
use super::super::slot_table::{SlotTable, slot_hash, word_hash};
use super::super::vectorized_join::{WordKey, word_matches};
use super::batch::size_error;

/// The slots that the first word makes.
const FIRST_SLOTS: usize = 4;

/// The bytes of one slot. A table that grows holds its old slots beside twice as many, so at most five for each word.
pub(super) const ENTRY_BYTES: usize = size_of::<Option<WordKey>>();

/// The place of each word. It takes no room before the first word.
#[derive(Default)]
pub(super) struct WordPlaces {
    slots: Option<SlotTable<WordKey>>,
}

fn hash_of(word: u64) -> u32 { slot_hash(word_hash(word)) }

impl WordPlaces {
    pub(super) fn get(&self, word: u64) -> Option<Place> {
        let slots = self.slots.as_ref()?;
        slots.find(hash_of(word), |key| word_matches(key.word, word)).ok().map(|key| key.first)
    }

    /// The place that `word` already has, or `None` once it has `first`.
    pub(super) fn claim(&mut self, word: u64, first: Place) -> Result<Option<Place>> {
        let slots = self.slots.get_or_insert_with(|| SlotTable::sized(FIRST_SLOTS));
        let vacancy = match slots.find(hash_of(word), |key| word_matches(key.word, word)) {
            Ok(key) => return Ok(Some(key.first)),
            Err(vacancy) => vacancy,
        };
        let stored = slots.store(vacancy, WordKey { word, first });
        match slot_store_outcome(stored, slots.crowded()) {
            SlotStoreOutcome::Conflict => return Err(super::super::broken("The slot of a new word is taken")),
            SlotStoreOutcome::Stored => {}
            SlotStoreOutcome::StoredAndGrow => *slots = slots.doubled(|key| hash_of(key.word)).ok_or_else(size_error)?,
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_word_keeps_its_first_place_while_the_table_grows() {
        let mut places = WordPlaces::default();
        let word = |number: usize| ((number as u64) << 32) | 7;
        assert_eq!(places.get(word(0)), None);
        for number in 0..1_000 {
            assert_eq!(places.claim(word(number), Place::new(number).unwrap()).unwrap(), None);
            assert_eq!(places.claim(word(number), Place::new(number + 1).unwrap()).unwrap(), Place::new(number));
        }
        for number in 0..1_000 { assert_eq!(places.get(word(number)), Place::new(number)); }
        assert_eq!(places.get(word(1_000)), None);
    }

    #[test]
    fn a_growing_table_holds_at_most_five_slots_for_each_word() {
        let mut places = WordPlaces::default();
        let mut before = 0;
        for number in 0..10_000 {
            places.claim(number as u64, Place::new(number).unwrap()).unwrap();
            let slots = places.slots.as_ref().unwrap().slots();
            let moving = if slots == before { slots } else { before + slots };
            assert!(moving <= (number + 1) * 5);
            before = slots;
        }
    }
}
