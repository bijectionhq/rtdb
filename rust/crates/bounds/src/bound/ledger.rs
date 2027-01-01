#[path = "ledger_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ledger_step;

use std::collections::BTreeMap;

use rtdb_storage_encoding::byte_reader::Reader;

pub use super::account::{Accounts, BlockRow, BoundRow, LEASE_MICROS, Mode, Refused, Short};
use super::pool;

impl BoundRow {
    /// Whether the account may be deleted, where `blocks` are the blocks that were read and `leased` says that a lease still
    /// counts on their headroom. An absent account gives every later answer that this one would give.
    pub fn emptied(&self, blocks: &BTreeMap<u64, BlockRow>, leased: bool) -> bool {
        let headroom = blocks.values().try_fold(0u64, |held, block| ledger_step::summed(held, block.headroom));
        let (Some(headroom), Some(accounts)) = (headroom, self.accounts()) else { return false };
        pool::emptied(self.max, accounts.blocks, headroom, self.free, self.debt, !self.credits.is_empty(), leased)
    }

    /// The owners holding a block, every one of which a reclaim reads.
    pub fn owners(&self) -> impl Iterator<Item = u64> + '_ { self.blocks.keys().copied() }

    /// The reclaim at one cut: every other owner's headroom folded back, expired or not. `others` must be every owner the parent
    /// lists but `owner`; an owner missing from it leaves the reclaim incomplete ([`Missing`]), and nothing is refused on it.
    pub fn reclaim<'b>(
        &mut self, owner: u64, others: impl IntoIterator<Item = (u64, &'b mut BlockRow)>,
    ) -> Result<u64, Missing> {
        let mut seen = std::collections::BTreeSet::new();
        let mut back = 0u64;
        for (other, block) in others {
            if !ledger_step::folds_back(owner, other) { continue; }
            seen.insert(other);
            back = ledger_step::reclaimed(back, self.fold(other, block));
        }
        let missing: Vec<u64> = self.owners().filter(|other| ledger_step::is_missing(owner, *other, seen.contains(other))).collect();
        if missing.is_empty() { Ok(back) } else { Err(Missing { owners: missing }) }
    }

    /// Close all leases of a committed total after a failed reclaim at this cut.
    /// The caller must supply the complete predecessor, including the requesting owner's block.
    pub fn enter_exact(&mut self, blocks: &mut BTreeMap<u64, BlockRow>) -> Result<(), Missing> {
        let owners: Vec<_> = self.owners().filter(|owner| !blocks.contains_key(owner)).collect();
        if !owners.is_empty() {
            return Err(Missing { owners });
        }
        for (&owner, block) in blocks {
            self.fold(owner, block);
            block.lapse(i64::MIN);
        }
        self.mode = Mode::Exact;
        Ok(())
    }
}

/// A reclaim that did not read every block the parent lists: the owners still to read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Missing {
    pub owners: Vec<u64>,
}

/// The parent row's `blocks` column: a version byte, then each owner and its outstanding block, both little-endian `u64`.
pub fn encode_blocks(blocks: &BTreeMap<u64, u64>) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(ledger_step::column_bytes(blocks.len()));
    bytes.push(BLOCKS_VERSION);
    for (owner, granted) in blocks {
        bytes.extend_from_slice(&owner.to_le_bytes());
        bytes.extend_from_slice(&granted.to_le_bytes());
    }
    bytes
}

/// The owners' blocks `bytes` hold, `None` for a version or length it does not know, or an owner named twice or out of order.
pub fn decode_blocks(bytes: &[u8]) -> Option<BTreeMap<u64, u64>> {
    let mut reader = Reader::new(bytes);
    ledger_step::block_version(reader.u8(), BLOCKS_VERSION)?;
    let mut blocks = BTreeMap::new();
    let mut last = None;
    while reader.peek().is_some() {
        let (owner, granted) = next_block(&mut reader)?;
        if !ledger_step::lists_next(last, owner, granted) { return None; }
        last = Some(owner);
        blocks.insert(owner, granted);
    }
    Some(blocks)
}

/// The next owner and its outstanding block.
fn next_block(reader: &mut Reader<'_>) -> Option<(u64, u64)> {
    let owner = reader.u64_le().ok()?;
    Some((owner, reader.u64_le().ok()?))
}

/// The format version of the parent row's `blocks` column.
pub const BLOCKS_VERSION: u8 = 1;

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_000_000;

    fn lent(bound: &mut BoundRow, owner: u64, need: u64) -> BlockRow {
        let mut block = BlockRow::default();
        bound.lend(owner, &mut block, need, NOW).expect("room");
        block
    }

    #[test]
    fn absent_rows_start_in_lending_mode_without_balances_or_a_lease() {
        let parent = BoundRow::default();
        let block = BlockRow::default();
        assert_eq!(Mode::default(), Mode::Lending);
        assert_eq!(parent.mode, Mode::Lending);
        assert_eq!((parent.max, parent.free, parent.debt), (0, 0, 0));
        assert!(parent.blocks.is_empty() && parent.credits.is_empty());
        assert_eq!(block, BlockRow { spent: 0, headroom: 0, lease_until: 0, lent_under: 0 });
        assert_eq!(parent.stores(1, &block), Some(false));
    }

    #[test]
    fn a_block_has_a_row_exactly_while_its_parent_lists_it() {
        let mut parent = BoundRow::new(10);
        assert_eq!(parent.stores(1, &BlockRow::default()), Some(false));
        let mut block = lent(&mut parent, 1, 4);
        assert_eq!(parent.stores(1, &block), Some(true));
        assert_eq!(parent.stores(2, &block), None, "the parent lists nothing for this owner");
        assert_eq!(parent.stores(1, &BlockRow::default()), None, "the parent still lists the block");
        parent.fold(1, &mut block);
        assert_eq!(parent.stores(1, &block), Some(false));
        let full = BlockRow { spent: u64::MAX, headroom: 1, ..BlockRow::default() };
        assert_eq!(parent.stores(1, &full), None);
    }

    #[test]
    fn a_zero_maximum_accepts_a_zero_lend_without_registering_a_block() {
        let mut parent = BoundRow::new(0);
        let mut block = BlockRow::default();
        assert_eq!(parent.lend(1, &mut block, 0, NOW), Some(0));
        assert_eq!(parent.lend(1, &mut block, 1, NOW), None);
        assert_eq!(block.granted(), 0);
        assert!(parent.blocks.is_empty());
        assert!(parent.accounts().is_some_and(|accounts| accounts.conserved()));
    }

    #[test]
    fn spent_never_expires_and_a_lapsed_lease_returns_headroom_only() {
        let mut bound = BoundRow::new(100);
        let block = lent(&mut bound, 1, 10).spend(20, 100, NOW).unwrap();
        let later = NOW + LEASE_MICROS;
        assert_eq!(block.live_headroom(100, later), 0, "past its lease the owner cannot spend its headroom");
        let mut lapsed = block;
        assert_eq!(bound.fold(1, &mut lapsed), 30, "the fold returns the headroom");
        assert_eq!(lapsed.spent, 20, "what was spent stays spent");
        assert_eq!(bound.granted(1), 20);
        assert!(bound.accounts().is_some_and(|accounts| accounts.conserved()));
    }

    #[test]
    fn the_fit_bit_says_whether_the_bound_is_full_or_only_short_of_this_spend() {
        assert!(Refused { max: 10, spent: 10, delta: 1 }.full(), "no positive spend fits");
        assert!(!Refused { max: 10, spent: 8, delta: 3 }.full(), "a smaller spend would fit");
    }

    #[test]
    fn the_blocks_column_round_trips_and_refuses_what_it_does_not_know() {
        let blocks = BTreeMap::from([(1, 50), (7, 5)]);
        assert_eq!(decode_blocks(&encode_blocks(&blocks)), Some(blocks));
        let mut bytes = encode_blocks(&BTreeMap::new());
        bytes[0] = BLOCKS_VERSION + 1;
        assert_eq!(decode_blocks(&bytes), None);
        assert_eq!(decode_blocks(&[BLOCKS_VERSION, 0]), None);
    }
}
