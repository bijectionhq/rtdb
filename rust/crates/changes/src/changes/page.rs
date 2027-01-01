//! One admission fold for the native and wire representations of a change page.
//! The caller authenticates the cut and decides which rows may be disclosed.
//! Validate the page before filtering any fragments or acknowledging the cursor.
use super::{ChangeCursor, ChangeGroup, ChangeLimits, RangeCompleteness, ReceiptedChange, Replaced, RowChange, ChangeAction,
    ChangeTransition, delivery, group_limit, series_event_bytes};
use rtdb_schema::model::Row;
use rtdb_storage_encoding::coord::Cut;

#[path = "change_page_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_page_step;
#[path = "page_evidence_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_evidence_step;
use page_evidence_step::Claim;
#[path = "page_admit_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_admit_step;

pub use super::cursor_order::complete_through;
pub use super::delivery::{may_name_events, partly_shown, within_limits};

pub use super::changes_step::{ChangeActionTag, InvalidPage};

impl ChangeActionTag {
    /// Erased ranges have the same disclosure rules as erased rows. The
    /// range codec also binds the start and end to the named place.
    pub fn admit_delivery(
        self, positioned: bool, receipt: bool, admission: bool, address: (&[u8], &[u8]), before: usize,
    ) -> Result<(), InvalidPage> {
        let (place, id) = address;
        super::changes_step::delivery_shape(
            self, positioned, receipt, admission, place.len(), id.len(), before, rtdb_schema::model::MAX_KEY_BYTES,
        )
    }
}

impl RowChange {
    /// Native rows arrive expanded. Check every image before a host can
    /// strip predecessors or private units in a narrower projection.
    pub fn admit_shape(&self) -> Result<(), InvalidPage> {
        self.action.tag().admit_delivery(true, true, false,
            (&self.place, &self.id), self.before.len())?;
        let erased = matches!(self.action, ChangeAction::Erased);
        evidence(page_evidence_step::erase_names_row(erased, self.id.len()))?;
        evidence(self.series_agrees())?;
        let put = if let ChangeAction::Put(row) = &self.action { Some(row) } else { None };
        evidence(self.before.iter().chain(put).all(|row| self.image_agrees(row)))
    }

    /// Whether the edit of a series is of the event's own address. Any other action has no edit.
    fn series_agrees(&self) -> bool {
        let ChangeAction::InstantSeries(edit) = &self.action else { return true; };
        let units = if let rtdb_series::instant::Op::Put(sample) = &edit.op { Some(sample.units.len()) } else { None };
        page_evidence_step::series_agrees(
            edit.place == self.place, edit.table == self.table, edit.series_id == self.id, units,
        )
    }

    fn image_agrees(&self, row: &Row) -> bool {
        page_evidence_step::image_agrees(row.key.prefix == self.place, row.key.suffix == self.id, row.units.len())
    }
}

fn evidence(agrees: bool) -> Result<(), InvalidPage> {
    if agrees { Ok(()) } else { Err(InvalidPage::PartialEvidence) }
}

fn claim(replaced: Replaced) -> Claim {
    match replaced {
        Replaced::NotStated => Claim::Unstated,
        Replaced::Nothing | Replaced::PutAgain => Claim::Fresh,
        Replaced::Shown => Claim::Shown,
        Replaced::Masked | Replaced::Expired | Replaced::Unselected => Claim::Withheld,
    }
}

fn admit_evidence(entry: &ReceiptedChange, partial: bool) -> Result<(), InvalidPage> {
    entry.change.admit_shape()?;
    let put = matches!(entry.change.action, ChangeAction::Put(_));
    let delete = matches!(entry.change.action, ChangeAction::Delete);
    let before = entry.change.before.len();
    evidence(page_evidence_step::claim_agrees(claim(entry.replaced), put, before))?;
    let matched = entry.transition.map(|transition| transition.matched);
    evidence(page_evidence_step::transition_agrees(matched, partial, put, delete, before))
}

/// Bounds of the requested scan. A zero group limit selects RTDB's maximum.
#[derive(Clone, Copy, Debug)]
pub struct Window {
    pub after: u64,
    pub through: Option<u64>,
    pub groups: u32,
}

/// A position is a native ordinal, or a hosted writer key paired with an interest.
/// A whole-commit reader has no intra-commit ordering requirement.
pub enum Order<K> {
    Whole,
    Positioned { after: Option<K>, end: Option<K>, events: u32 },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Admitted {
    pub complete_through: u64,
    pub advances: bool,
    pub deliveries: usize,
}

fn order_bounds<K>(order: Order<K>) -> (Option<K>, Option<K>, Option<usize>) {
    match order {
        Order::Whole => (None, None, None),
        Order::Positioned { after, end, events } => (after, end, Some(ChangeLimits { events, ..Default::default() }.event_limit())),
    }
}

fn charge_entry<K: Copy + Ord>(
    key: K, last: Option<K>, resume: Option<K>, at: u64, after: u64, used: usize, most: usize,
) -> Result<usize, InvalidPage> {
    let owed = delivery::owed(at, after, resume.map(|start| key > start));
    if !delivery::receipt_admitted(owed, last.is_some_and(|prior| key < prior)) {
        return Err(InvalidPage::Receipt);
    }
    delivery::charge(used, most, last == Some(key)).ok_or(InvalidPage::DeliveryLimit)
}

fn admit_entries<K: Copy + Ord>(
    entries: impl Iterator<Item = Result<Option<K>, InvalidPage>>,
    at: u64, after: u64, resume: Option<K>, limit: Option<usize>, deliveries: &mut usize,
) -> Result<Option<K>, InvalidPage> {
    let mut last = None;
    for entry in entries {
        let positioned = page_admit_step::positioned_entry(limit, entry?).ok_or(InvalidPage::Receipt)?;
        if let Some((most, key)) = positioned {
            *deliveries = charge_entry(key, last, resume, at, after, *deliveries, most)?;
            last = Some(key);
        }
    }
    Ok(last)
}

fn finish_page<K: Copy + Ord>(
    after: u64, through: u64, (resume, end, limit): (Option<K>, Option<K>, Option<usize>),
    previous: Option<u64>, last: Option<K>, deliveries: usize,
) -> Result<Admitted, InvalidPage> {
    let stops = delivery::stops_within(limit.is_some(), previous, through, last == end);
    let complete_through = page_admit_step::page_end(end.is_some(), stops, complete_through(through, end.is_some()))
        .ok_or(InvalidPage::Continuation)?;
    let advances = delivery::moves_on(after, through, resume.is_some(), resume == end);
    Ok(Admitted { complete_through, deliveries, advances })
}

impl Window {
    /// Each inner iterator is a nonempty group. Its entries name a delivery
    /// on a positioned page and carry no position on a whole-commit page.
    pub fn admit<K: Copy + Ord, I: ExactSizeIterator<Item = Result<Option<K>, InvalidPage>>>(
        self, after: u64, through: u64, order: Order<K>,
        groups: impl IntoIterator<Item = Result<(u64, I), InvalidPage>>,
    ) -> Result<Admitted, InvalidPage> {
        if !delivery::page_window(self.after, after, through, self.through) {
            return Err(InvalidPage::Window);
        }
        let (resume, end, limit) = order_bounds(order);
        let mut previous = None;
        let mut last = None;
        let mut deliveries = 0;
        for (index, group) in groups.into_iter().enumerate() {
            let (at, entries) = group?;
            if !page_admit_step::group_admitted(
                index, group_limit(self.groups), delivery::within(at, after, through, resume.is_some()),
                delivery::group_advances(previous, at, through, entries.len()),
            ) {
                return Err(InvalidPage::Group);
            }
            previous = Some(at);
            last = admit_entries(entries, at, after, resume, limit, &mut deliveries)?;
        }
        finish_page(after, through, (resume, end, limit), previous, last, deliveries)
    }

    /// Whole-page clients that have already projected the deliveries to groups.
    pub fn whole(self, after: u64, through: u64, groups: impl Iterator<Item = (u64, usize)>) -> Result<Admitted, InvalidPage> {
        self.admit(after, through, Order::<()>::Whole, groups.map(|(at, count)| {
            Ok((at, change_page_step::whole_entry(count).map(Ok).into_iter()))
        }))
    }
}

/// Native in-process accounting charges the retained image sizes of every
/// fragment. Wire images are shared and are measured once by their codec.
pub fn change_bytes(change: &RowChange) -> usize {
    let table = change_page_step::table_bytes(change.table.schema.len(), change.table.name.len());
    let address = change_page_step::address_bytes(table, change.place.len(), change.id.len());
    let envelope = change_page_step::envelope_bytes(std::mem::size_of::<Option<ChangeTransition>>());
    let base = change_page_step::base_bytes(envelope, address);
    let retained = change.before.iter().fold(base, |bytes, row| {
        change_page_step::retain_image(bytes, row.charged_bytes())
    });
    let payload = match &change.action {
        ChangeAction::InstantSeries(edit) => Some(series_event_bytes(edit)),
        ChangeAction::Put(after) => Some(after.charged_bytes()),
        ChangeAction::Touched | ChangeAction::Delete | ChangeAction::Erased
        | ChangeAction::ErasedAddress | ChangeAction::Schema => None,
    };
    change_page_step::finish_change(retained, payload)
}

/// A producer reserves one whole delivery (all its fragments) or nothing.
pub struct NativeBudget {
    limits: ChangeLimits,
    deliveries: usize,
    bytes: usize,
}

impl NativeBudget {
    pub fn new(limits: ChangeLimits) -> Self { Self { limits, deliveries: 0, bytes: 0 } }

    pub fn reserve(&mut self, group_count: usize, bytes: usize) -> bool {
        let used = self.bytes.saturating_add(bytes);
        let Some(next) = delivery::native_charge(
            self.deliveries, self.limits.event_limit(), group_count, group_limit(self.limits.groups),
            used, self.limits.byte_limit(), super::MAX_BYTES,
        ) else { return false; };
        self.deliveries = next;
        self.bytes = used;
        true
    }
}

/// The ordinal of a native fragment, once it agrees with the one before it and with the commit `at` of its group.
fn admit_fragment(
    prior: Option<&ReceiptedChange>, entry: &ReceiptedChange, database: [u8; 16], at: u64, partial: bool,
) -> Result<Option<std::num::NonZeroU64>, InvalidPage> {
    let follows = prior.is_none_or(|prior| page_admit_step::fragments_agree(
        prior.receipt == entry.receipt, prior.change.table == entry.change.table,
        prior.change.place == entry.change.place, prior.change.id == entry.change.id,
    ));
    if !page_admit_step::fragment_admitted(follows, entry.receipt.commit.is_at(database, at)) {
        return Err(InvalidPage::Receipt);
    }
    admit_evidence(entry, partial)?;
    Ok(Some(entry.receipt.ordinal))
}

fn ranges_admitted(ranges: &[RangeCompleteness], complete_through: u64) -> Result<(), InvalidPage> {
    evidence(ranges.iter().all(|range| page_admit_step::range_agrees(range.complete_through.0, complete_through)))
}

/// Check the native answer before a host discards images, receipts or a
/// partial end. The caller supplies the visible ceiling of this particular read.
pub fn native(
    database: [u8; 16], after: ChangeCursor, ceiling: u64, limits: ChangeLimits,
    cut: Cut, cursor: ChangeCursor, groups: &[ChangeGroup<ReceiptedChange>], ranges: &[RangeCompleteness],
) -> Result<Admitted, InvalidPage> {
    if !page_admit_step::is_of_cut(cut.database_id() == database, cut.version() == cursor.version()) {
        return Err(InvalidPage::Window);
    }
    let window = Window { after: after.version().0, through: Some(ceiling), groups: limits.groups };
    let order = Order::Positioned { after: after.ordinal(), end: cursor.ordinal(), events: limits.events };
    let admitted = window.admit(window.after, cut.position(), order, groups.iter().map(|group| {
        let partial = partly_shown(after.ordinal().is_some(), window.after, cursor.ordinal().is_some(), cut.position(), group.at.0);
        let mut previous = None::<&ReceiptedChange>;
        Ok((group.at.0, group.events.iter().map(move |entry| {
            admit_fragment(previous.replace(entry), entry, database, group.at.0, partial)
        })))
    }))?;
    admit_native_size(groups, admitted.deliveries, limits)?;
    ranges_admitted(ranges, admitted.complete_through)?;
    Ok(admitted)
}

fn admit_native_size(groups: &[ChangeGroup<ReceiptedChange>], deliveries: usize, limits: ChangeLimits) -> Result<(), InvalidPage> {
    let bytes = groups.iter().flat_map(|group| &group.events)
        .fold(0usize, |total, entry| total.saturating_add(change_bytes(&entry.change)));
    let fits = within_limits(deliveries, limits.event_limit(), bytes, limits.byte_limit());
    if !page_admit_step::native_size(bytes, super::MAX_BYTES, fits) {
        return Err(InvalidPage::ByteLimit);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroU64;
    use rtdb_storage_encoding::coord::Version;
    use crate::changes::ChangeReceipt;
    use rtdb_schema::model::TableName;

    #[test]
    fn disclosure_requires_the_action_address_and_a_positioned_receipt() {
        use ChangeActionTag::{Erased, ErasedAddress, InstantSeries, Put, Schema, Touched};
        let empty = (&[][..], &[][..]);
        let prefix = (&b"home"[..], &[][..]);
        assert_eq!(Schema.admit_delivery(false, false, false, empty, 0), Ok(()));
        assert_eq!(Schema.admit_delivery(true, false, false, prefix, 1), Err(InvalidPage::Receipt));
        assert_eq!(Erased.admit_delivery(false, false, false, prefix, 0), Ok(()));
        assert_eq!(Erased.admit_delivery(true, true, true, prefix, 0), Err(InvalidPage::Receipt));
        assert_eq!(ErasedAddress.admit_delivery(true, true, false, prefix, 0), Err(InvalidPage::PartialEvidence));
        assert_eq!(Put.admit_delivery(true, true, false, prefix, 0), Err(InvalidPage::PartialEvidence));
        let limit = vec![1; rtdb_schema::model::MAX_KEY_BYTES];
        assert_eq!(Put.admit_delivery(true, true, false, (&limit, &limit), 2), Ok(()));
        let over = vec![1; limit.len() + 1];
        assert_eq!(Put.admit_delivery(true, true, false, (&limit, &over), 0), Err(InvalidPage::PartialEvidence));
        assert!(InstantSeries.admits_projection(false, true, true, 0));
        assert!(!InstantSeries.admits_projection(false, true, false, 0));
        assert!(!Put.admits_projection(true, true, true, 0));
        assert!(Touched.admits_projection(true, true, true, 0));
        assert!(!Touched.admits_projection(true, true, true, 1));
    }

    #[test]
    fn only_a_fresh_delivery_spends_a_slot_and_a_partial_end_needs_its_last_delivery() {
        let window = Window { after: 7, through: Some(8), groups: 2 };
        let key = [1u8; 32];
        let run = |groups: &[(u64, &[u64])], through, end, events| {
            let order = Order::Positioned { after: Some((key, 0)), end, events };
            window.admit(7, through, order, groups.iter().map(|(at, interests)| {
                Ok((*at, interests.iter().map(|interest| Ok(Some((key, *interest))))))
            }))
        };
        let end = Some((key, 1));
        assert_eq!(run(&[(7, &[1, 1])], 7, end, 1),
            Ok(Admitted { complete_through: 6, advances: true, deliveries: 1 }));
        assert_eq!(run(&[(7, &[0])], 7, None, 1), Err(InvalidPage::Receipt));
        assert_eq!(run(&[(7, &[2]), (8, &[1, 1])], 8, end, 2),
            Ok(Admitted { complete_through: 7, advances: true, deliveries: 2 }));
        assert_eq!(run(&[(7, &[2, 1])], 7, end, 2), Err(InvalidPage::Receipt));
        assert_eq!(run(&[(7, &[1, 2])], 7, None, 1), Err(InvalidPage::DeliveryLimit));
        assert_eq!(run(&[(7, &[1]), (8, &[1])], 8, end, 1), Err(InvalidPage::DeliveryLimit));
        assert_eq!(run(&[(7, &[1]), (8, &[1])], 8, end, 2).unwrap().deliveries, 2);
        assert_eq!(run(&[(7, &[1])], 8, end, 1), Err(InvalidPage::Continuation));
        assert_eq!(run(&[(7, &[2])], 7, end, 1), Err(InvalidPage::Continuation));
        assert_eq!(run(&[], 7, end, 1), Err(InvalidPage::Continuation));
        assert!(run(&[], 7, None, 1).unwrap().advances);
        assert!(!window.whole(7, 7, std::iter::empty()).unwrap().advances);
        assert_eq!(window.whole(7, 8, [(7, 1)].into_iter()), Err(InvalidPage::Group));
        assert_eq!(window.whole(7, 8, [(8, 0)].into_iter()), Err(InvalidPage::Group));
        assert_eq!(window.whole(7, 8, [(8, 1), (8, 1)].into_iter()), Err(InvalidPage::Group));
        assert_eq!(window.whole(7, 9, std::iter::empty()), Err(InvalidPage::Window));
        assert_eq!(window.whole(6, 8, std::iter::empty()), Err(InvalidPage::Window));
    }

    #[test]
    fn native_fragments_use_the_producer_byte_charge_and_the_exact_cut() {
        let database = [5; 16];
        let commit = Cut::new(database, 9);
        let receipt = ChangeReceipt { commit, ordinal: NonZeroU64::new(1).unwrap() };
        let event = ReceiptedChange {
            receipt, transition: None, replaced: Replaced::NotStated,
            change: RowChange {
                table: TableName::new("app", "rows").unwrap(), id: vec![1], place: b"home".to_vec(),
                action: ChangeAction::Erased, before: vec![],
            },
        };
        let bytes = 2 * change_bytes(&event.change);
        let group = ChangeGroup { at: Version(9), events: vec![event.clone(), event] };
        let limits = ChangeLimits { groups: 1, events: 1, bytes: bytes as u32 };
        let mut budget = NativeBudget::new(limits);
        assert!(!budget.reserve(1, super::super::MAX_BYTES + 1));
        assert!(!budget.reserve(2, bytes));
        assert_eq!((budget.deliveries, budget.bytes), (0, 0));
        assert!(budget.reserve(1, bytes));
        assert!(!budget.reserve(1, 0));
        assert_eq!((budget.deliveries, budget.bytes), (1, bytes));
        let check = |group, limits, complete| {
            let mark = RangeCompleteness { start: vec![], end: None, complete_through: Version(complete) };
            native(database, ChangeCursor::Commit(Version(8)), 9, limits, commit, receipt.cursor(), &[group], &[mark])
        };
        assert_eq!(check(group.clone(), limits, 8).unwrap().deliveries, 1);
        let narrow = ChangeLimits { bytes: limits.bytes - 1, events: 2, ..limits };
        assert_eq!(check(group.clone(), narrow, 8).unwrap().deliveries, 1);
        let mut budget = NativeBudget::new(narrow);
        assert!(budget.reserve(1, bytes));
        assert!(!budget.reserve(1, 0));
        assert_eq!(check(group.clone(), limits, 9), Err(InvalidPage::PartialEvidence));
        let mut malformed = group.clone();
        malformed.events[1].change.action = ChangeAction::ErasedAddress;
        assert_eq!(check(malformed, limits, 8), Err(InvalidPage::PartialEvidence));
        let mut displaced = group.clone();
        displaced.events[1].change.id = vec![2];
        assert_eq!(check(displaced, limits, 8), Err(InvalidPage::Receipt));
        let mut forged = group.clone();
        forged.events[1].replaced = Replaced::Shown;
        assert_eq!(check(forged, limits, 8), Err(InvalidPage::PartialEvidence));
        let mut wrong = group;
        wrong.events[0].receipt.commit = Cut::new([7; 16], 9);
        assert_eq!(check(wrong, limits, 8), Err(InvalidPage::Receipt));
    }

    #[test]
    fn first_delivery_can_reach_only_the_hard_native_boundary() {
        let limits = ChangeLimits { groups: 1, events: 2, bytes: 1 };
        let mut budget = NativeBudget::new(limits);
        assert!(!budget.reserve(1, usize::MAX));
        assert!(budget.reserve(1, super::super::MAX_BYTES));
        assert!(!budget.reserve(1, 0));
        assert_eq!((budget.deliveries, budget.bytes), (1, super::super::MAX_BYTES));
    }

    #[test]
    fn one_oversized_wire_delivery_is_indivisible_but_two_must_fit() {
        assert!(within_limits(1, 2, 10, 5));
        assert!(!within_limits(2, 2, 10, 5));
        assert!(within_limits(2, 2, 5, 5));
        assert!(!within_limits(3, 2, 5, 5));
        assert!(!may_name_events(false, false, true));
        assert!(!may_name_events(false, true, false));
    }
}
