//! Rollback-safe admission guard for a single series operation.

use rtdb_budget::admission::Admission;
use rtdb_value::error::Result;

/// Track only this operation's admissions, even when the parent account is shared.
/// Failed or cancelled operations return all outstanding bytes to the caller.
pub struct Pending<'a, A: Admission> {
    pub parent: &'a mut A,
    held: u64,
}

impl<'a, A: Admission> Pending<'a, A> {
    pub fn new(parent: &'a mut A) -> Self { Self { parent, held: 0 } }
    pub fn retain(mut self) -> u64 { std::mem::take(&mut self.held) }
}

impl<A: Admission> Admission for Pending<'_, A> {
    fn admit(&mut self, bytes: u64) -> Result<()> {
        self.parent.admit(bytes)?;
        self.held += bytes;
        Ok(())
    }
    fn charged(&self) -> u64 { self.parent.charged() }
    /// Returns at most what this operation holds, so the parent never gives back another operation's bytes.
    fn release(&mut self, bytes: u64) {
        let released = self.held.min(bytes);
        self.held -= released;
        self.parent.release(released);
    }
    fn ceiling(&mut self) -> &mut Option<u64> { self.parent.ceiling() }
    fn headroom(&self) -> Option<u64> { self.parent.headroom() }
}

impl<A: Admission> Drop for Pending<'_, A> {
    fn drop(&mut self) { if self.held != 0 { self.parent.release(self.held); } }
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
}
