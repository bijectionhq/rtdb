use super::Group;
use rtdb_value::error::Result;

pub use super::group_limits::{GroupOrder, GroupTerm};

/// Checked bytes one finished [`Group`] holds in memory, its own slot included.
pub fn checked_group_bytes(group: &Group) -> Result<u64> {
    let base = u64::try_from(std::mem::size_of_val(group))
        .map_err(|_| crate::workspace::exhausted())?;
    group.key.iter().chain(&group.measures).try_fold(base, |held, value| {
        let one = u64::try_from(value.held_bytes())
            .map_err(|_| crate::workspace::exhausted())?;
        crate::workspace::checked_add_bytes(held, one)
    })
}
