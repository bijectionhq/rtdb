//! Containers that hold the reservation for what they hold.
//!
//! An entry goes in only where its place is paid for: the claim comes first, in steps, and an entry that finds a paid place
//! asks no budget. No method inserts and claims later. What a claim pays for is the stated bound of the container's kind
//! ([`rtdb_storage_encoding::container_bytes`]), and the reservation covers it for every number of entries the container has had
//! (`memory::room`, `verification/verus/memory_reservation`). An entry that owns memory elsewhere carries the reservation
//! for that itself. Dropping the container frees its memory first and gives the bytes back then.

use std::{
    collections::BTreeSet,
    ops::{Deref, DerefMut},
    sync::Arc,
};

use rtdb_value::error::{Anomaly, Result};

use crate::memory::{MemoryBudget, MemoryReservation, room::{Kind, Room, grown}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod paid_step;
use paid_step::{self as step, Offer, Wants};

/// The fewest entries that a vector pays for once it has one.
const FEWEST: usize = 4;

/// A vector that pays for its buffer, and for both buffers while it moves.
pub struct PaidVec<T> {
    entries: Vec<T>,
    room: Room,
    reservation: MemoryReservation,
}

impl<T> PaidVec<T> {
    const KIND: Kind = Kind::Vector(size_of::<T>());

    /// An empty vector. It asks the budget for nothing.
    pub fn new(memory: &Arc<MemoryBudget>) -> Self {
        Self { entries: Vec::new(), room: Room::none(), reservation: memory.empty_reservation() }
    }

    pub fn with_capacity(memory: &Arc<MemoryBudget>, entries: usize) -> Result<Self> {
        let mut paid = Self::new(memory);
        paid.move_to(entries)?;
        Ok(paid)
    }

    pub fn push(&mut self, entry: T) -> Result<()> {
        if step::is_full(self.entries.len(), self.room.entries()) { self.grow(1)?; }
        self.entries.push(entry);
        Ok(())
    }

    /// Fills up to `count` entries with `entry`. A longer vector stays as it is.
    pub fn fill_to(&mut self, count: usize, entry: T) -> Result<()> where T: Clone {
        let Some(more) = step::missing(count, self.entries.len()) else { return Ok(()) };
        if step::exceeds(count, self.room.entries()) { self.grow(more)?; }
        self.entries.resize(count, entry);
        Ok(())
    }

    /// Appends `entries` with at most one move.
    pub fn append(&mut self, entries: &[T]) -> Result<()> where T: Copy {
        self.room_for(entries.len())?;
        self.entries.extend_from_slice(entries);
        Ok(())
    }

    /// Pays for `more` entries before they come. Where the budget has no room for a buffer that doubles, it pays for what
    /// they need.
    pub fn room_for(&mut self, more: usize) -> Result<()> {
        let needed = match step::wants(self.entries.len(), more, self.capacity()) {
            Wants::Nothing => return Ok(()),
            Wants::TooMany => return Err(too_large()),
            Wants::Room(needed) => needed,
        };
        let doubled = grown(self.capacity(), needed, FEWEST);
        let moved = self.move_to(doubled);
        match step::retry_size(moved.is_err(), doubled, needed) {
            Some(needed) => self.move_to(needed),
            None => moved,
        }
    }

    /// Pays for `capacity` entries in all, for a caller that knows how many can come.
    pub fn hold(&mut self, capacity: usize) -> Result<()> {
        if step::exceeds(capacity, self.capacity()) { self.move_to(capacity) } else { Ok(()) }
    }

    /// The entries that are paid for.
    pub fn capacity(&self) -> usize { self.room.entries() }

    pub fn budget(&self) -> &Arc<MemoryBudget> { self.reservation.budget() }

    pub fn pop(&mut self) -> Option<T> { self.entries.pop() }

    /// Lets go of the entries from `count` on. The buffer stays, and so does its claim.
    pub fn truncate(&mut self, count: usize) { self.entries.truncate(count); }

    /// Takes out all entries. The buffer stays, and so does its claim.
    pub fn drain(&mut self) -> std::vec::Drain<'_, T> { self.entries.drain(..) }

    #[cold]
    fn grow(&mut self, more: usize) -> Result<()> {
        let needed = step::with_more(self.entries.len(), more).ok_or_else(too_large)?;
        self.move_to(grown(self.room.entries(), needed, FEWEST))
    }

    /// Moves to a buffer for `capacity` entries, which are more than there is room for.
    fn move_to(&mut self, capacity: usize) -> Result<()> {
        let old = self.room.entries();
        // The old buffer has as many bytes as were claimed for it.
        self.reservation.make_room(&mut self.room, capacity, self.reservation.bytes(), Self::KIND)?;
        let moved = self.entries.try_reserve_exact(step::beyond(capacity, self.entries.len()));
        self.reservation.trim_room(&mut self.room, step::kept_places(moved.is_ok(), capacity, old), Self::KIND);
        moved.map_err(|_| too_large())
    }
}

fn too_large() -> Anomaly { Anomaly::from_code(crate::errors::RESERVATION_SIZE, "A container exceeds addressable memory") }

impl<T> Deref for PaidVec<T> {
    type Target = [T];
    fn deref(&self) -> &[T] { &self.entries }
}

impl<T> DerefMut for PaidVec<T> {
    fn deref_mut(&mut self) -> &mut [T] { &mut self.entries }
}

impl<T> AsRef<[T]> for PaidVec<T> {
    fn as_ref(&self) -> &[T] { &self.entries }
}

impl<'a, T> IntoIterator for &'a PaidVec<T> {
    type Item = &'a T;
    type IntoIter = std::slice::Iter<'a, T>;
    fn into_iter(self) -> Self::IntoIter { self.entries.iter() }
}

/// The entries of a [`PaidVec`] on their way out. The buffer is paid for until it is freed.
pub struct PaidEntries<T> {
    entries: std::vec::IntoIter<T>,
    _reservation: MemoryReservation,
}

impl<T> Iterator for PaidEntries<T> {
    type Item = T;
    fn next(&mut self) -> Option<T> { self.entries.next() }
    fn size_hint(&self) -> (usize, Option<usize>) { self.entries.size_hint() }
}

impl<T> IntoIterator for PaidVec<T> {
    type Item = T;
    type IntoIter = PaidEntries<T>;
    fn into_iter(self) -> PaidEntries<T> { PaidEntries { entries: self.entries.into_iter(), _reservation: self.reservation } }
}

/// A set that answers membership and has no way to walk its entries. They stand in an ordered tree, and it pays for the
/// nodes of that tree, however full they are.
pub struct PaidHashSet<T> {
    entries: BTreeSet<T>,
    room: Room,
    first: usize,
    reservation: MemoryReservation,
}

impl<T: Ord> PaidHashSet<T> {
    const KIND: Kind = Kind::OrderedTree(size_of::<T>());

    /// An empty set whose first claim pays for at least `first` entries. Each later one pays for twice as many.
    pub fn new(memory: &Arc<MemoryBudget>, first: usize) -> Self {
        Self { entries: BTreeSet::new(), room: Room::none(), first, reservation: memory.empty_reservation() }
    }

    /// Whether `entry` is new.
    pub fn insert(&mut self, entry: T) -> Result<bool> {
        let held = self.entries.len();
        let full = step::is_full(held, self.room.entries());
        match step::offer(full, full && self.entries.contains(&entry)) {
            Offer::Present => return Ok(false),
            Offer::Paid => {}
            Offer::Claims => {
                let needed = step::with_more(held, 1).ok_or_else(too_large)?;
                let places = grown(held, step::first_claim(needed, self.first), 0);
                self.reservation.make_room(&mut self.room, places, 0, Self::KIND)?;
            }
        }
        Ok(self.entries.insert(entry))
    }

    pub fn contains(&self, entry: &T) -> bool { self.entries.contains(entry) }
}

/// An ordered set that pays for its nodes, however full they are.
pub struct PaidTreeSet<T> {
    entries: BTreeSet<T>,
    room: Room,
    first: usize,
    reservation: MemoryReservation,
}

impl<T: Ord> PaidTreeSet<T> {
    const KIND: Kind = Kind::OrderedTree(size_of::<T>());

    /// An empty set whose first claim pays for at least `first` entries. Each later one pays for twice as many.
    pub fn new(memory: &Arc<MemoryBudget>, first: usize) -> Self {
        Self { entries: BTreeSet::new(), room: Room::none(), first, reservation: memory.empty_reservation() }
    }

    /// Whether `entry` is new.
    pub fn insert(&mut self, entry: T) -> Result<bool> {
        let held = self.entries.len();
        let full = step::is_full(held, self.room.entries());
        match step::offer(full, full && self.entries.contains(&entry)) {
            Offer::Present => return Ok(false),
            Offer::Paid => {}
            Offer::Claims => {
                let needed = step::with_more(held, 1).ok_or_else(too_large)?;
                self.reservation.make_room(&mut self.room, grown(held, needed, self.first), 0, Self::KIND)?;
            }
        }
        Ok(self.entries.insert(entry))
    }
}

impl<T> Deref for PaidTreeSet<T> {
    type Target = BTreeSet<T>;
    fn deref(&self) -> &BTreeSet<T> { &self.entries }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_vector_claims_both_buffers_while_it_moves_and_one_after() {
        let memory = MemoryBudget::new(1 << 20);
        let mut paid = PaidVec::new(&memory);
        assert_eq!(memory.used_bytes(), 0);
        for entry in 0..5u64 { paid.push(entry).unwrap(); }
        assert_eq!((memory.used_bytes(), memory.peak_bytes()), (8 * 8, (4 + 8) * 8));
        paid.fill_to(3, 9).unwrap();
        paid.fill_to(20, 9).unwrap();
        assert_eq!((paid.len(), paid[4], paid[19], memory.used_bytes()), (20, 4, 9, 20 * 8));
        assert_eq!(paid.into_iter().count(), 20);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn appended_bytes_double_where_there_is_room_and_take_what_they_need_otherwise() {
        let memory = MemoryBudget::new(100);
        let mut paid = PaidVec::new(&memory);
        paid.append(&[1u8; 20]).unwrap();
        paid.append(&[2]).unwrap();
        assert_eq!((paid.capacity(), memory.used_bytes(), memory.peak_bytes()), (40, 40, 60));
        paid.append(&[3; 25]).unwrap();
        assert_eq!((paid.len(), paid.capacity(), memory.used_bytes(), memory.peak_bytes()), (46, 46, 46, 86));
        assert!(paid.append(&[4; 9]).unwrap_err().is_memory_exhausted());
        assert_eq!((paid.len(), memory.used_bytes()), (46, 46), "a refusal changes nothing");
        paid.truncate(1);
        paid.append(&[5; 45]).unwrap();
        paid.hold(50).unwrap();
        assert_eq!((paid.as_ref()[1], paid.pop(), paid.capacity(), memory.used_bytes()), (5, Some(5), 50, 50));
        drop(paid);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_refused_entry_changes_nothing() {
        let memory = MemoryBudget::new((4 + 8) * 8 - 1);
        let mut paid = PaidVec::new(&memory);
        for entry in 0..4u64 { paid.push(entry).unwrap(); }
        assert!(paid.push(4).unwrap_err().is_memory_exhausted());
        assert_eq!((&paid[..], memory.used_bytes()), (&[0, 1, 2, 3][..], 4 * 8));

        let sixteen = rtdb_storage_encoding::container_bytes::ordered_tree(16, size_of::<u64>()).unwrap().bytes;
        let memory = MemoryBudget::new(sixteen);
        let mut set = PaidHashSet::new(&memory, 1);
        for entry in 0..16u64 { assert!(set.insert(entry).unwrap()); }
        assert!(set.insert(16).is_err());
        assert!(!set.insert(15).unwrap(), "an entry that is there needs no place");
        assert!(!set.contains(&16));
        assert_eq!(memory.used_bytes(), sixteen);
    }

    #[test]
    fn a_tree_is_paid_for_before_its_entries_come() {
        let memory = MemoryBudget::new(1 << 20);
        let mut set = PaidTreeSet::new(&memory, 2);
        assert!(set.insert(1u64).unwrap() && set.insert(2).unwrap() && !set.insert(2).unwrap());
        let two = memory.used_bytes();
        assert!(set.insert(3).unwrap() && set.insert(4).unwrap());
        assert!(memory.used_bytes() >= two);
        assert_eq!(set.range(2..).copied().collect::<Vec<_>>(), [2, 3, 4]);
        drop(set);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn a_reservation_covers_settles_and_extends() {
        let memory = MemoryBudget::new(100);
        let mut lease = memory.empty_reservation();
        lease.cover(40).unwrap();
        lease.cover(30).unwrap();
        assert_eq!(lease.bytes(), 40);
        lease.settle_to(30).unwrap();
        lease.extend(5).unwrap();
        assert_eq!((lease.bytes(), memory.used_bytes()), (35, 35));
        assert!(lease.extend(66).is_err() && lease.cover(101).is_err() && lease.settle_to(101).is_err());
        assert!(lease.extend(usize::MAX).unwrap_err().is_memory_exhausted());
        assert_eq!((lease.bytes(), memory.used_bytes()), (35, 35), "a refusal changes nothing");
        drop(lease);
        assert_eq!(memory.used_bytes(), 0);
    }
}
