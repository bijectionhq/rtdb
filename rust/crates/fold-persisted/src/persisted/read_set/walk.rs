use super::*;
use super::waiting::{Named, Waiting, first_head};
use rtdb_format::key_bound::{WalkStep, walk_step};

/// A page that may nominate keys.
pub(super) struct NominationPage {
    pub(super) trie: usize,
    /// Its place in the file.
    pub(super) page: usize,
    /// The key bounds recorded for it.
    pub(super) keys: Option<(Vec<u8>, Vec<u8>)>,
    /// The one row it holds, where its bounds name one.
    pub(super) row: Option<Iid>,
}

/// The keys that a walk gave up.
#[derive(Default)]
pub(super) struct Shed {
    pub(super) keys: usize,
    pub(super) bytes: usize,
}

/// What a walk needs from its reader next.
pub(super) enum Turn {
    /// The keys of the first unread page, through [`RangeWalk::read_page`]. `again` where a page of the same one row was
    /// read before: it names no other key, so a window is not charged for it.
    Page { trie: usize, page: usize, again: bool },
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
/// out before one that leads it. A page of one row that was named already leaves unread ([`Self::pass`]): every version of
/// the row names the key that waits, so this is the same move (`a_page_of_a_named_row_is_read_unopened`).
pub(super) struct RangeWalk<'q, 'k, L: Iterator<Item = (&'k [u8], Iid)>> {
    seek: KeySeek<'q>,
    /// The type byte of a binary id, which the live keys leave out.
    tag: u8,
    live: Vec<L>,
    /// The next key of each of `live`.
    heads: Vec<Option<(&'k [u8], Iid)>>,
    pages: Vec<NominationPage>,
    /// How many of `pages` were read.
    read: usize,
    waiting: Waiting,
    resolved: BTreeSet<Iid>,
    /// The rows of `waiting` and `resolved`.
    named: BTreeSet<Iid>,
    /// The one row of the last such page read. The pages of one row stand together, since they have the same key bounds.
    last_row: Option<Iid>,
    /// The nearest key that was given up. The walk gives out no key from there on, and its range is not exhausted.
    end: Option<Vec<u8>>,
    /// The furthest key passed over that no key left in the walk comes before.
    passed: Option<Vec<u8>>,
}

impl<'q, 'k, L: Iterator<Item = (&'k [u8], Iid)>> RangeWalk<'q, 'k, L> {
    /// `found` are the live keys of a table whose live runs are not ordered by key. `pages` are the pages that may
    /// hold a key of the range, in any order.
    pub(super) fn new(
        seek: KeySeek<'q>, tag: u8, mut live: Vec<L>, found: Vec<(Vec<u8>, Iid)>, mut pages: Vec<NominationPage>,
    ) -> Self {
        pages.sort_by(|left, right| {
            rtdb_format::key_bound::page_order(seek.reverse, left.keys.as_ref().map(slices), right.keys.as_ref().map(slices))
                .then(left.row.cmp(&right.row))
        });
        let named = found.iter().map(|(_, iid)| *iid).collect();
        let mut waiting = Waiting::new(seek.reverse);
        waiting.join(found.into_iter().map(waits).collect());
        let heads = live.iter_mut().map(Iterator::next).collect();
        Self { seek, tag, live, heads, pages, read: 0, waiting, resolved: BTreeSet::new(), named, last_row: None, end: None, passed: None }
    }

    /// The pages in the order the walk reads them, the ones read included.
    pub(super) fn pages(&self) -> &[NominationPage] { &self.pages }

    pub(super) fn untouched(&self) -> bool { self.read == 0 }

    /// The place in [`Self::pages`] of the first unread page.
    pub(super) fn at(&self) -> usize { self.read }

    /// Whether `page` can name no key that is not named already.
    pub(super) fn is_named(&self, page: &NominationPage) -> bool { page.row.is_some_and(|row| self.named.contains(&row)) }

    /// Leaves the first unread pages that name nothing new.
    fn pass(&mut self) {
        while self.pages.get(self.read).is_some_and(|page| self.is_named(page)) { self.read += 1; }
    }

    /// Decides the next move, with room for `room` more keys. `take` admits each live key taken and `hold` the bytes of
    /// each key that waits.
    pub(super) fn turn(
        &mut self, room: usize, take: &mut impl FnMut() -> Result<()>, hold: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<Turn> {
        let reverse = self.seek.reverse;
        loop {
            self.pass();
            let following = self.pages.get(self.read).map(|page| page.keys.as_ref());
            let next_live = next_live_key(&self.heads, reverse).map(|(_, key, _)| key);
            let settled = self.waiting.settled(room, self.seek.ends(following), next_live, self.end.as_deref());
            // Fill a prefix from whichever source may nominate the next unsettled key.
            let mut took = false;
            let mut taken = Vec::new();
            while settled + taken.len() < room {
                let Some((run, key, iid)) = next_live_key(&self.heads, reverse) else { break; };
                let mut handle = Vec::with_capacity(key.len() + 1);
                handle.push(self.tag);
                handle.extend_from_slice(key);
                if !self.seek.settled(&handle, following, None, None) { break; }
                take()?;
                *numbered_mut(&mut self.heads, run)? = numbered_mut(&mut self.live, run)?.next();
                took = true;
                if !self.resolved.contains(&iid) {
                    hold(handle.len())?;
                    self.named.insert(iid);
                    taken.push(waits((handle, iid)));
                }
            }
            if !taken.is_empty() { self.waiting.join(taken); }
            match walk_step(took, settled, room, self.read < self.pages.len()) {
                WalkStep::Recount => continue,
                WalkStep::ReadPage => {
                    let page = numbered(&self.pages, self.read, miss)?;
                    let again = page.row.is_some() && page.row == self.last_row;
                    return Ok(Turn::Page { trie: page.trie, page: page.page, again });
                }
                WalkStep::Resolve => return Ok(Turn::Keys(self.take_settled(settled))),
                WalkStep::Drained => return Ok(Turn::Drained),
            }
        }
    }

    fn take_settled(&mut self, settled: usize) -> Vec<(Vec<u8>, Iid)> {
        self.waiting.take(settled).into_iter().map(|(key, iid)| (key, Iid(iid))).collect()
    }

    /// The settled keys, `room` of them at most, for a walk that reads no more.
    pub(super) fn ready(&mut self, room: usize) -> Vec<(Vec<u8>, Iid)> {
        let following = self.pages.get(self.read).map(|page| page.keys.as_ref());
        let next_live = next_live_key(&self.heads, self.seek.reverse).map(|(_, key, _)| key);
        let settled = self.waiting.settled(room, self.seek.ends(following), next_live, self.end.as_deref());
        self.take_settled(settled)
    }

    /// Notes the keys of rows that show nothing. One that every page left unread and every live key comes after can end a
    /// page of rows (`a_key_that_shows_nothing_ends_a_page`).
    pub(super) fn pass_over(&mut self, keys: Vec<Vec<u8>>) {
        self.pass();
        let (seek, end) = (&self.seek, self.end.as_deref());
        let following = self.pages.get(self.read).map(|page| page.keys.as_ref());
        let next_live = next_live_key(&self.heads, seek.reverse).map(|(_, key, _)| key);
        for key in keys {
            if seek.settled(&key, following, next_live, end)
                && self.passed.as_deref().is_none_or(|passed| leads(seek.reverse, passed, &key))
            {
                self.passed = Some(key);
            }
        }
    }

    /// The furthest key passed over, for a walk that gave none out. It holds only while [`Self::ready`] is empty: a waiting
    /// key may come before it.
    pub(super) fn take_passed(&mut self) -> Option<Vec<u8>> { self.passed.take() }

    /// Gives up the last waiting keys once there are twice as many as `keep`. A later walk that starts after a key given
    /// out before them finds them again (`a_walk_that_gives_keys_up_is_sound_before_them`).
    pub(super) fn shed(&mut self, keep: usize) -> Shed {
        let mut shed = Shed::default();
        if self.waiting.len() < keep.saturating_mul(2) { return shed; }
        for (key, iid) in self.waiting.give_up(keep.max(1)) {
            self.named.remove(&Iid(iid));
            shed.keys += 1;
            shed.bytes = shed.bytes.saturating_add(key.len());
            if self.end.as_deref().is_none_or(|end| leads(self.seek.reverse, &key, end)) { self.end = Some(key); }
        }
        shed
    }

    /// Reads the page [`Turn::Page`] named: asks each of its `rows` for the key it nominates, then leaves the page.
    /// `nominee` may leave out a row whose identity was resolved.
    pub(super) fn read_page(
        &mut self, rows: usize, mut nominee: impl FnMut(&KeySeek<'q>, usize, &BTreeSet<Iid>) -> Result<Option<(Vec<u8>, Iid)>>,
        hold: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        let mut found = Vec::new();
        for row in 0..rows {
            if let Some((key, iid)) = nominee(&self.seek, row, &self.resolved)? {
                hold(key.len())?;
                self.named.insert(iid);
                found.push(waits((key, iid)));
            }
        }
        self.waiting.join(found);
        self.last_row = numbered(&self.pages, self.read, miss)?.row.or(self.last_row);
        self.read += 1;
        Ok(())
    }

    /// Whether the history of `iid` is still to be given out: an identity two sources named is given out once.
    pub(super) fn resolve(&mut self, iid: Iid) -> bool { self.resolved.insert(iid) }

    /// No page, live key or waiting key is left. A page handed to a prefetch is still unread.
    pub(super) fn exhausted(&mut self) -> bool {
        self.end.is_none() && self.read == self.pages.len() && self.waiting.len() == 0 && next_live_key(&self.heads, self.seek.reverse).is_none()
    }
}

fn waits((key, iid): (Vec<u8>, Iid)) -> Named { (key, iid.0) }

/// The next live key, the run that holds it and the identity that it names.
fn next_live_key<'k>(heads: &[Option<(&'k [u8], Iid)>], reverse: bool) -> Option<(usize, &'k [u8], Iid)> {
    let run = first_head(reverse, heads)?;
    heads.get(run).copied().flatten().map(|(key, iid)| (run, key, iid))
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
            keys.into_iter()
        }).collect();
        let bounded = pages.iter().enumerate().map(|(at, keys)| {
            let (least, most) = (*keys.iter().min().unwrap(), *keys.iter().max().unwrap());
            NominationPage { trie: 0, page: at, keys: Some((vec![least], vec![most])), row: (least == most).then(|| iid(least)) }
        }).collect();
        let mut walk = RangeWalk::new(seek, tag, runs, Vec::new(), bounded);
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
    fn a_walk_that_gives_keys_up_ends_before_the_first_of_them() {
        let tag = EntityId::Binary(Vec::new()).handle_parts(&mut [0; 8]).0;
        let range = byte_range(b"\x01", b"\xf0").unwrap();
        for reverse in [false, true] {
            let pages = (0..3).map(|page| NominationPage { trie: 0, page, keys: Some((vec![1], vec![9])), row: None }).collect();
            let mut walk = RangeWalk::new(
                KeySeek { range: &range, reverse, wanted: None }, tag, Vec::<std::iter::Empty<_>>::new(), Vec::new(), pages,
            );
            let mut out = Vec::new();
            for page in 0..3u8 {
                let keys: Vec<u8> = (1..=9).filter(|key| key % 3 == page).collect();
                walk.read_page(keys.len(), |_, row, _| Ok(Some((vec![tag, keys[row]], iid(keys[row])))), &mut |_| Ok(())).unwrap();
                if page < 2 { assert!(walk.ready(9).is_empty()); }
                let Shed { keys, bytes } = walk.shed(2);
                assert_eq!(bytes, keys * 2);
            }
            out.extend(walk.ready(9).into_iter().map(|(key, _)| key[1]));
            let mut expected: Vec<u8> = (1..=9).collect();
            if reverse { expected.reverse(); }
            assert!(!out.is_empty() && out.len() < 9);
            assert_eq!(out, expected[..out.len()], "reverse {reverse}");
            assert!(!walk.exhausted(), "the keys given up are left");
        }
    }

    #[test]
    fn a_key_passed_over_ends_a_page_only_before_every_unread_page() {
        let tag = EntityId::Binary(Vec::new()).handle_parts(&mut [0; 8]).0;
        let range = byte_range(b"\x01", b"\xf0").unwrap();
        let seek = KeySeek { range: &range, reverse: false, wanted: None };
        let page = |page, least, most| NominationPage { trie: 0, page, keys: Some((vec![least], vec![most])), row: None };
        let mut walk = RangeWalk::new(
            seek, tag, Vec::<std::iter::Empty<_>>::new(), Vec::new(), vec![page(0, 1, 6), page(1, 4, 9)],
        );
        walk.read_page(0, |_, _, _| Ok(None), &mut |_| Ok(())).unwrap();
        walk.pass_over([1, 3, 2, 4, 6].map(|key| vec![tag, key]).to_vec());
        assert_eq!(walk.take_passed(), Some(vec![tag, 3]));
        assert_eq!(walk.take_passed(), None);
    }

    #[test]
    fn a_page_of_one_row_is_read_only_until_the_row_is_named() {
        let tag = EntityId::Binary(Vec::new()).handle_parts(&mut [0; 8]).0;
        let range = byte_range(b"\x01", b"\xf0").unwrap();
        for hot in [1u8, 5, 9] {
            for reverse in [false, true] {
                let mut pages = vec![NominationPage { trie: 0, page: 0, keys: Some((vec![1], vec![9])), row: None }];
                pages.extend((1..=10_000).map(|page| NominationPage { trie: 0, page, keys: Some((vec![hot], vec![hot])), row: Some(iid(hot)) }));
                let mut walk = RangeWalk::new(
                    KeySeek { range: &range, reverse, wanted: None }, tag, Vec::<std::iter::Empty<_>>::new(), Vec::new(), pages,
                );
                let (mut read, mut out) = (Vec::new(), Vec::new());
                loop {
                    match walk.turn(4, &mut || Ok(()), &mut |_| Ok(())).unwrap() {
                        Turn::Page { page, again, .. } => {
                            // The first page of the hot row holds only versions that the read does not admit.
                            let hidden = page == 1;
                            let keys: Vec<u8> = if page == 0 { (1..=9).filter(|key| *key != hot).collect() } else { vec![hot] };
                            read.push((page, again));
                            walk.read_page(keys.len(), |_, row, _| {
                                Ok((!hidden).then(|| (vec![tag, keys[row]], iid(keys[row]))))
                            }, &mut |_| Ok(())).unwrap();
                        }
                        Turn::Keys(batch) => for (key, iid) in batch {
                            if walk.resolve(iid) { out.push(key[1]); }
                        },
                        Turn::Drained => break,
                    }
                }
                read.sort_unstable();
                assert_eq!(read, [(0, false), (1, false), (2, true)], "hot {hot}, reverse {reverse}");
                let keys = if reverse { (1..=9).rev().collect::<Vec<u8>>() } else { (1..=9).collect() };
                assert_eq!(out, keys);
                assert!(walk.exhausted());
            }
        }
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
