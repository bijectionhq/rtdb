//! The rows of an ordered page, and where the page after it goes on.
//!
//! The Verus area is `page_room`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Rows up to a limit. Once the page is full it holds the position of its last row, taken from that row as it was read and not
/// as the page shows it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub struct RowPage<R, K> {
    rows: Vec<R>,
    last: Option<K>,
    limit: usize,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<R, K> RowPage<R, K> {
    pub closed spec fn shown(self) -> Seq<R> { self.rows@ }
    pub closed spec fn resume(self) -> Option<K> { self.last }
    pub closed spec fn limit(self) -> int { self.limit as int }

    /// The page keeps its limit, and has a position exactly where it is full and holds a row.
    pub open spec fn sound(self) -> bool {
        &&& self.shown().len() <= self.limit()
        &&& (self.resume() is Some) == (0 < self.limit() && self.shown().len() == self.limit())
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<R, K> RowPage<R, K> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.sound(), out.limit() == limit, out.shown().len() == 0))]
    pub fn new(limit: usize) -> Self {
        Self { rows: Vec::with_capacity(if limit < 1024 { limit } else { 1024 }), last: None, limit }
    }

    /// Whether the next row is the one past the page.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => requires self.sound(), ensures out == (self.shown().len() == self.limit())))]
    pub fn is_full(&self) -> bool { self.rows.len() >= self.limit }

    /// Adds a row that was read, as `shown` shows it. `key` is its position, asked only of the row that fills the page.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires
            old(self).sound(), old(self).shown().len() < old(self).limit(),
            key.requires((&row,)), shown.requires((row,)),
        ensures
            final(self).sound(), final(self).limit() == old(self).limit(),
            final(self).shown().len() == old(self).shown().len() + 1,
            final(self).shown().drop_last() == old(self).shown(),
            shown.ensures((row,), final(self).shown().last()),
            final(self).resume() matches Some(at) ==> key.ensures((&row,), at),
    ))]
    pub fn push<S, P: FnOnce(&S) -> K, V: FnOnce(S) -> R>(&mut self, row: S, key: P, shown: V) {
        let last = if self.rows.len() + 1 == self.limit { Some(key(&row)) } else { None };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = self.rows@; }
        self.rows.push(shown(row));
        self.last = last;
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.rows@.drop_last() =~= before); }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.shown()))]
    pub fn rows(&self) -> &[R] { self.rows.as_slice() }

    /// The rows, and the position of the last one where the page is full.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0@ == self.shown(), out.1 == self.resume()))]
    pub fn into_parts(self) -> (Vec<R>, Option<K>) { (self.rows, self.last) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_page_resumes_at_its_last_row_as_it_was_read() {
        let page = |limit: usize| {
            let mut page = RowPage::new(limit);
            for row in [5, 7, 9] { if !page.is_full() { page.push(row, |row| *row, |row| row * 10); } }
            page.into_parts()
        };
        assert_eq!(page(0), (vec![], None));
        assert_eq!(page(1), (vec![50], Some(5)));
        assert_eq!(page(2), (vec![50, 70], Some(7)));
        assert_eq!(page(4), (vec![50, 70, 90], None));
    }
}
