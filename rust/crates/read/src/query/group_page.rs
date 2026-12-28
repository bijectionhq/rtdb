use super::Group;

pub use super::group_limits::{GroupOrder, GroupTerm};

/// Checked bytes one finished [`Group`] holds in memory, its own slot included.
pub(crate) fn checked_group_bytes(group: &Group) -> Option<u64> {
    let base = u64::try_from(std::mem::size_of_val(group)).ok()?;
    group.key.iter().chain(&group.measures).try_fold(base, |held, value| {
        let one = u64::try_from(value.held_bytes()).ok()?;
        held.checked_add(one)
    })
}
