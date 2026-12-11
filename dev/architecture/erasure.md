# Erasure

The committed erase ledger supplies the family mask and the R53 purge receipt accounts for physical settlement across the family.
See [the erasure specification](../../spec/erasure.allium).

## Retirement evidence

Once an erase retires, EraseStatus returns the family purge receipt with the minimum signed lineage floor and a digest committing to the retired ledger entries and closed-unit digests.
The pool signature covers both values.
Receipts issued before retirement retain their existing canonical encoding.
An operation that requires retired erase evidence receives the retryable `EraseRetired` conflict, which asks the caller to re-plan at a current basis.
