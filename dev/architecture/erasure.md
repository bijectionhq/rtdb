# Erasure

The committed erase ledger supplies the family mask and the R53 purge receipt accounts for physical settlement across the family.
See [the erasure specification](../../spec/erasure.allium).

## Retirement evidence

Hosted EraseStatus archives the first complete R53 receipt at the issuer's erase cut.
The archive requires the committed family-mask digest, the issuer's durable settlement and every surface settled.
The create-only record preserves the evidence and its original observation time across repeated requests.
Each retirement commits the issuer, erase cut, family mask and sorted closed-unit digests to a SHA-256 chain.
A create-only record and a compare-and-swap on the issuer's retirement head precede deletion of the ledger entry and its selector pages.
Exact reads distinguish retirement from absence even before a retried collector finishes deletion.

Once an erase retires, EraseStatus returns the family purge receipt with the minimum signed lineage floor and a digest committing to the retired ledger entries and closed-unit digests.
The pool signature covers both values.
Receipts issued before retirement retain their existing canonical encoding.
An operation that requires retired erase evidence receives the retryable `EraseRetired` conflict, which asks the caller to re-plan at a current basis.
