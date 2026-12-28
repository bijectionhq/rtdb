//! Rollback-safe admission guard for a single series operation.

use rtdb_budget::{admission::Admission, workspace::{checked_add_bytes, meter, workspace_step}};
use rtdb_value::error::Result;

/// Track only this operation's admissions, even when the parent account is shared.
/// Failed or cancelled operations return all outstanding bytes to the caller.
pub struct Pending<'a, A: Admission> {
    pub parent: &'a mut A,
    held: u64,
}

impl<'a, A: Admission> Pending<'a, A> {
    pub fn new(parent: &'a mut A) -> Self { Self { parent, held: 0 } }
    /// Takes over `held` bytes that `parent` charged for this operation before.
    pub fn adopt(parent: &'a mut A, held: u64) -> Self { Self { parent, held } }
    pub fn retain(mut self) -> u64 { std::mem::take(&mut self.held) }
}

impl<A: Admission> Admission for Pending<'_, A> {
    fn admit(&mut self, bytes: u64) -> Result<()> {
        let held = checked_add_bytes(self.held, bytes)?;
        self.parent.admit(bytes)?;
        self.held = held;
        Ok(())
    }
    fn charged(&self) -> u64 { self.parent.charged() }
    /// Returns at most what this operation holds, so the parent never gives back another operation's bytes.
    fn release(&mut self, bytes: u64) {
        let released = meter::part(bytes, self.held);
        self.held -= released;
        self.parent.release(released);
    }
    fn ceiling(&mut self) -> &mut Option<u64> { self.parent.ceiling() }
    fn headroom(&self) -> Option<u64> { self.parent.headroom() }
}

impl<A: Admission> Drop for Pending<'_, A> {
    fn drop(&mut self) { if workspace_step::should_drop_release(self.held) { self.parent.release(self.held); } }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_budget::workspace::Workspace;

    #[test]
    fn an_operation_returns_its_own_bytes_once_and_never_those_of_the_account() {
        let mut account = Workspace::default();
        account.charge(17).unwrap();
        let mut operation = Pending::new(&mut account);
        operation.charge(5).unwrap();
        operation.release(9);
        assert_eq!(operation.charged(), 17);
        operation.charge(3).unwrap();
        drop(operation);
        assert_eq!(account.charged(), 17);
    }

    #[test]
    fn an_operation_returns_the_bytes_that_it_took_over() {
        let mut account = Workspace::default();
        account.charge(17).unwrap();
        let mut operation = Pending::adopt(&mut account, 5);
        operation.charge(3).unwrap();
        operation.release(2);
        assert_eq!(operation.charged(), 18);
        drop(operation);
        assert_eq!(account.charged(), 12);
    }

    #[test]
    fn a_charge_that_no_word_counts_refuses_before_the_account_holds_it() {
        let mut account = Workspace::unlimited();
        let mut operation = Pending::new(&mut account);
        operation.charge(u64::MAX).unwrap();
        operation.parent.release(u64::MAX);
        assert!(operation.charge(1).is_err());
        assert_eq!(operation.charged(), 0);
    }
}
