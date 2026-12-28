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
    fn release(&mut self, bytes: u64) {
        self.held -= bytes;
        self.parent.release(bytes);
    }
    fn ceiling(&mut self) -> &mut Option<u64> { self.parent.ceiling() }
    fn headroom(&self) -> Option<u64> { self.parent.headroom() }
}

impl<A: Admission> Drop for Pending<'_, A> {
    fn drop(&mut self) { if self.held != 0 { self.parent.release(self.held); } }
}
