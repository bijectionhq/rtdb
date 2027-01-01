use super::*;

const TAG: u8 = 7;

fn iid(n: u8) -> [u8; 16] { [n; 16] }

/// Walks `live` and `pages`, whose keys are single bytes, and answers the keys in the order given out.
fn walked(reverse: bool, room: usize, live: &[&[u8]], pages: &[&[u8]]) -> Vec<u8> {
    let runs = live.iter().map(|run| {
        let mut keys: Vec<LiveKey<'_>> = run.chunks(1).map(|key| (key, iid(key[0]))).collect();
        keys.sort();
        if reverse { keys.reverse(); }
        keys.into_iter()
    }).collect();
    let bounded = pages.iter().enumerate().map(|(at, keys)| {
        let (least, most) = (*keys.iter().min().unwrap(), *keys.iter().max().unwrap());
        NominationPage { trie: 0, page: at, keys: Some((vec![least], vec![most])), row: (least == most).then(|| iid(least)) }
    }).collect();
    let mut walk = RangeWalk::new(reverse, TAG, runs, Vec::new(), bounded);
    let mut out = Vec::new();
    loop {
        match walk.turn(room, &mut (), |_, waits| Ok::<_, ()>(Charged::of(waits))).unwrap() {
            Turn::Page { page, .. } => walk.read_page(pages[page].len(), &mut (), |_, row, given| {
                let key = pages[page][row];
                Ok::<_, ()>((!given.contains(&iid(key))).then(|| (vec![TAG, key], iid(key))))
            }).unwrap(),
            Turn::Keys(batch) => out.extend(batch.into_iter().map(|(key, _)| key[1])),
            Turn::Drained => break,
        }
    }
    assert!(walk.exhausted());
    out
}

#[test]
fn a_new_walk_knows_the_collected_keys_before_reading_any_page() {
    let pages = vec![NominationPage { trie: 1, page: 0, keys: None, row: Some(iid(4)) }];
    let keys = vec![(vec![TAG, 4], iid(4)), (vec![TAG, 4], iid(4))];
    let walk = RangeWalk::new(false, TAG, Vec::<std::iter::Empty<_>>::new(), keys, pages);
    assert!(walk.untouched());
    assert_eq!(walk.at(), 0);
    assert!(walk.is_named(walk.pages().first().unwrap()));
}

#[test]
fn a_walk_that_gives_keys_up_ends_before_the_first_of_them() {
    for reverse in [false, true] {
        let pages = (0..3).map(|page| NominationPage { trie: 0, page, keys: Some((vec![1], vec![9])), row: None }).collect();
        let mut walk = RangeWalk::new(reverse, TAG, Vec::<std::iter::Empty<_>>::new(), Vec::new(), pages);
        let mut out = Vec::new();
        for page in 0..3u8 {
            let keys: Vec<u8> = (1..=9).filter(|key| key % 3 == page).collect();
            walk.read_page(keys.len(), &mut (), |_, row, _| Ok::<_, ()>(Some((vec![TAG, keys[row]], iid(keys[row]))))).unwrap();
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
    let page = |page, least, most| NominationPage { trie: 0, page, keys: Some((vec![least], vec![most])), row: None };
    let mut walk = RangeWalk::new(
        false, TAG, Vec::<std::iter::Empty<_>>::new(), Vec::new(), vec![page(0, 1, 6), page(1, 4, 9)],
    );
    walk.read_page(0, &mut (), |_, _, _| Ok::<_, ()>(None)).unwrap();
    walk.pass_over([1, 3, 2, 4, 6].map(|key| vec![TAG, key]).to_vec());
    assert_eq!(walk.take_passed(), Some(vec![TAG, 3]));
    assert_eq!(walk.take_passed(), None);
}

#[test]
fn a_page_of_one_row_is_read_only_until_the_row_is_named() {
    for hot in [1u8, 5, 9] {
        for reverse in [false, true] {
            let mut pages = vec![NominationPage { trie: 0, page: 0, keys: Some((vec![1], vec![9])), row: None }];
            pages.extend((1..=10_000).map(|page| NominationPage { trie: 0, page, keys: Some((vec![hot], vec![hot])), row: Some(iid(hot)) }));
            let mut walk = RangeWalk::new(reverse, TAG, Vec::<std::iter::Empty<_>>::new(), Vec::new(), pages);
            let (mut read, mut out) = (Vec::new(), Vec::new());
            loop {
                match walk.turn(4, &mut (), |_, waits| Ok::<_, ()>(Charged::of(waits))).unwrap() {
                    Turn::Page { page, again, .. } => {
                        // The first page of the hot row holds only versions that the read does not admit.
                        let hidden = page == 1;
                        let keys: Vec<u8> = if page == 0 { (1..=9).filter(|key| *key != hot).collect() } else { vec![hot] };
                        read.push((page, again));
                        walk.read_page(keys.len(), &mut (), |_, row, _| {
                            Ok::<_, ()>((!hidden).then(|| (vec![TAG, keys[row]], iid(keys[row]))))
                        }).unwrap();
                    }
                    Turn::Keys(batch) => out.extend(batch.into_iter().map(|(key, _)| key[1])),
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
