#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub struct Cut {
    pub log_number: u128,
    pub epoch: u64,
    pub through: u64,
}

pub struct Acknowledged<W> {
    cut: Cut,
    writes: Vec<W>,
    charges: Vec<u64>,
    tail: [u8; 32],
}

#[cfg(verus_keep_ghost)]
verus! {
    impl<W> Acknowledged<W> {
        pub closed spec fn cut_value(&self) -> Cut { self.cut }
        pub closed spec fn write_values(&self) -> Seq<W> { self.writes@ }
        pub closed spec fn charge_values(&self) -> Seq<u64> { self.charges@ }
        pub closed spec fn tail_bytes(&self) -> Seq<u8> { self.tail@ }
    }
}

impl<W> Acknowledged<W> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.write_values()))]
    pub(crate) fn writes(&self) -> &[W] {
        &self.writes
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.0 == self.cut_value(), out.1@ == self.write_values(),
            out.2@ == self.charge_values(), out.3@ == self.tail_bytes(),
    ))]
    pub(crate) fn into_parts(self) -> (Cut, Vec<W>, Vec<u64>, [u8; 32]) {
        (self.cut, self.writes, self.charges, self.tail)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next as int + offset as int == at as int && writer_epoch == entry_epoch),
))]
pub(crate) fn admits_entry(next: u64, offset: usize, at: u64, writer_epoch: u64, entry_epoch: u64) -> bool {
    next.checked_add(offset as u64) == Some(at) && writer_epoch == entry_epoch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == (observed == cut.through && writes@.len() > 0 && writes@.len() == charges@.len()),
        out matches Some(accepted) ==> accepted.cut_value() == cut && accepted.write_values() == writes@
            && accepted.charge_values() == charges@ && accepted.tail_bytes() == tail@,
))]
pub(crate) fn bind<W>(
    cut: Cut, observed: u64, writes: Vec<W>, charges: Vec<u64>, tail: [u8; 32],
) -> Option<Acknowledged<W>> {
    if observed != cut.through || writes.is_empty() || writes.len() != charges.len() {
        return None;
    }
    Some(Acknowledged { cut, writes, charges, tail })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (cut.log_number == log_number && cut.epoch == epoch),
))]
pub(crate) fn belongs_to(cut: &Cut, log_number: u128, epoch: u64) -> bool {
    cut.log_number == log_number && cut.epoch == epoch
}

#[test]
fn acknowledged_batch_keeps_entries_and_charges_together_at_its_original_cut() {
    let cut = |through| Cut { log_number: 7, epoch: 5, through };
    assert!(bind(cut(11), 10, vec![81, 82], vec![200, 212], [93; 32]).is_none());
    assert!(bind(cut(11), 11, vec![81, 82], vec![212], [93; 32]).is_none());
    assert!(bind::<u64>(cut(11), 11, vec![], vec![], [93; 32]).is_none());
    let (cut, writes, charges, tail) = bind(cut(11), 11, vec![81, 82], vec![200, 212], [93; 32])
        .unwrap().into_parts();
    assert_eq!(cut.through, 11);
    assert!(belongs_to(&cut, 7, 5));
    assert!(!belongs_to(&cut, 8, 5));
    assert!(!belongs_to(&cut, 7, 6));
    assert_eq!(writes, vec![81, 82]);
    assert_eq!(charges, vec![200, 212]);
    assert_eq!(tail, [93; 32]);
}
