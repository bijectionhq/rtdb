use super::*;
use rtdb_format::key_bound::{WalkStep, walk_step};
use std::iter::Peekable;

/// A page that may nominate keys: its file, its place there and the key bounds recorded for it.
pub(super) type NominationPage = (usize, usize, Option<(Vec<u8>, Vec<u8>)>);

/// What a walk needs from its reader next.
pub(super) enum Turn {
    /// The keys of the first unread page, through [`RangeWalk::read_page`].
    Page { trie: usize, page: usize },
    /// The histories of these keys, in the walk's direction. No key left in the walk comes before one of them.
    Keys(Vec<(Vec<u8>, Iid)>),
    /// Nothing: every key of the range was given out.
    Drained,
}

/// The keys one range of a seek has still to give out, from the live runs and the persisted pages.
///
/// Its methods are the only moves of a seek, those of `steps` in `verification/verus/primary_walk/laws.rs`: a live key
/// joins the waiting ones ([`Self::turn`]), a page leaves the unread ones after each of its rows was asked for a key
/// ([`Self::read_page`]), and the settled keys leave together ([`Turn::Keys`]). So no key is lost, and none is given
/// out before one that leads it.
pub(super) struct RangeWalk<'q, 'k, L: Iterator<Item = (&'k [u8], Iid)>> {
    seek: KeySeek<'q>,
    /// The type byte of a binary id, which the live keys leave out.
    tag: u8,
    live: Vec<Peekable<L>>,
    pages: Vec<NominationPage>,
    /// How many of `pages` were read.
    read: usize,
    waiting: BTreeSet<(Vec<u8>, Iid)>,
    resolved: BTreeSet<Iid>,
}

impl<'q, 'k, L: Iterator<Item = (&'k [u8], Iid)>> RangeWalk<'q, 'k, L> {
    /// `waiting` are the live keys of a table whose live runs are not ordered by key. `pages` are the pages that may
    /// hold a key of the range, in any order.
    pub(super) fn new(
        seek: KeySeek<'q>, tag: u8, live: Vec<Peekable<L>>, waiting: BTreeSet<(Vec<u8>, Iid)>, mut pages: Vec<NominationPage>,
    ) -> Self {
        pages.sort_by(|left, right| {
            rtdb_format::key_bound::page_order(seek.reverse, left.2.as_ref().map(slices), right.2.as_ref().map(slices))
        });
        Self { seek, tag, live, pages, read: 0, waiting, resolved: BTreeSet::new() }
    }

    /// The pages in the order the walk reads them, the ones read included.
    pub(super) fn pages(&self) -> &[NominationPage] { &self.pages }

    pub(super) fn untouched(&self) -> bool { self.read == 0 }

    /// Decides the next move, with room for `room` more keys. `take` admits each live key taken and `hold` the bytes of
    /// each key that waits.
    pub(super) fn turn(
        &mut self, room: usize, take: &mut impl FnMut() -> Result<()>, hold: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<Turn> {
        let reverse = self.seek.reverse;
        loop {
            let following = self.pages.get(self.read).map(|(_, _, keys)| keys.as_ref());
            let next_live = next_live_key(&mut self.live, reverse).map(|(_, key, _)| key);
            let settled = self.seek.settled_prefix(&self.waiting, room, following, next_live);
            // Fill a prefix from whichever source may nominate the next unsettled key.
            let mut took = false;
            let mut added = 0;
            while settled + added < room {
                let Some((run, key, iid)) = next_live_key(&mut self.live, reverse) else { break; };
                let mut handle = Vec::with_capacity(key.len() + 1);
                handle.push(self.tag);
                handle.extend_from_slice(key);
                if !self.seek.settled(&handle, following, None) { break; }
                take()?;
                numbered_mut(&mut self.live, run)?.next();
                took = true;
                if !self.resolved.contains(&iid) {
                    hold(handle.len())?;
                    added += usize::from(self.waiting.insert((handle, iid)));
                }
            }
            match walk_step(took, settled, room, self.read < self.pages.len()) {
                WalkStep::Recount => continue,
                WalkStep::ReadPage => {
                    let (trie, page, _) = numbered(&self.pages, self.read, miss)?;
                    return Ok(Turn::Page { trie: *trie, page: *page });
                }
                WalkStep::Resolve => {
                    let batch = (0..settled)
                        .filter_map(|_| if reverse { self.waiting.pop_last() } else { self.waiting.pop_first() })
                        .collect();
                    return Ok(Turn::Keys(batch));
                }
                WalkStep::Drained => return Ok(Turn::Drained),
            }
        }
    }

    /// Reads the page [`Turn::Page`] named: asks each of its `rows` for the key it nominates, then leaves the page.
    /// `nominee` may leave out a row whose identity was resolved.
    pub(super) fn read_page(
        &mut self, rows: usize, mut nominee: impl FnMut(&KeySeek<'q>, usize, &BTreeSet<Iid>) -> Result<Option<(Vec<u8>, Iid)>>,
        hold: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        for row in 0..rows {
            if let Some((key, iid)) = nominee(&self.seek, row, &self.resolved)? {
                hold(key.len())?;
                self.waiting.insert((key, iid));
            }
        }
        self.read += 1;
        Ok(())
    }

    /// Whether the history of `iid` is still to be given out: an identity two sources named is given out once.
    pub(super) fn resolve(&mut self, iid: Iid) -> bool { self.resolved.insert(iid) }

    /// No page, live key or waiting key is left. A page handed to a prefetch is still unread.
    pub(super) fn exhausted(&mut self) -> bool {
        self.read == self.pages.len() && self.waiting.is_empty() && next_live_key(&mut self.live, self.seek.reverse).is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iid(n: u8) -> Iid { Iid([n; 16]) }

    /// Walks `live` and `pages`, whose keys are single bytes, and answers the keys in the order given out.
    fn walked(reverse: bool, room: usize, live: &[&[u8]], pages: &[&[u8]]) -> Vec<u8> {
        let tag = EntityId::Binary(Vec::new()).handle_parts(&mut [0; 8]).0;
        let range = byte_range(b"\x01", b"\xf0").unwrap();
        let seek = KeySeek { range: &range, reverse, wanted: None };
        let runs = live.iter().map(|run| {
            let mut keys: Vec<(&[u8], Iid)> = run.chunks(1).map(|key| (key, iid(key[0]))).collect();
            keys.sort();
            if reverse { keys.reverse(); }
            keys.into_iter().peekable()
        }).collect();
        let bounded = pages.iter().enumerate().map(|(at, keys)| {
            (0, at, Some((vec![*keys.iter().min().unwrap()], vec![*keys.iter().max().unwrap()])))
        }).collect();
        let mut walk = RangeWalk::new(seek, tag, runs, BTreeSet::new(), bounded);
        let mut out = Vec::new();
        loop {
            match walk.turn(room, &mut || Ok(()), &mut |_| Ok(())).unwrap() {
                Turn::Page { page, .. } => walk.read_page(pages[page].len(), |_, row, resolved| {
                    let key = pages[page][row];
                    Ok((!resolved.contains(&iid(key))).then(|| (vec![tag, key], iid(key))))
                }, &mut |_| Ok(())).unwrap(),
                Turn::Keys(batch) => for (key, iid) in batch {
                    if walk.resolve(iid) { out.push(key[1]); }
                },
                Turn::Drained => break,
            }
        }
        assert!(walk.exhausted());
        out
    }

    #[test]
    fn a_walk_gives_out_every_key_once_and_in_order_whichever_source_holds_it() {
        let live: &[&[u8]] = &[&[3, 9, 40], &[4, 9, 41]];
        let pages: &[&[u8]] = &[&[20, 30, 9], &[5, 6], &[6, 22], &[50]];
        let mut keys: Vec<u8> = live.iter().chain(pages).flat_map(|keys| keys.iter().copied()).collect();
        keys.sort();
        keys.dedup();
        for room in [1, 2, 3, 100] {
            assert_eq!(walked(false, room, live, pages), keys, "room {room}");
            assert_eq!(walked(true, room, live, pages), keys.iter().rev().copied().collect::<Vec<_>>(), "room {room}");
        }
        assert_eq!(walked(false, 2, &[], pages), [5, 6, 9, 20, 22, 30, 50]);
        assert_eq!(walked(false, 2, live, &[]), [3, 4, 9, 40, 41]);
        assert!(walked(false, 2, &[], &[]).is_empty());
    }
}
