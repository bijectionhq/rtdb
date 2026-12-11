# Erasure

The committed erase ledger supplies the family mask and the R53 purge receipt accounts for physical settlement across the family.
See [the erasure specification](../../spec/erasure.allium).

## Retirement evidence

Hosted EraseStatus archives the first complete R53 receipt at the issuer's erase cut.
The archive requires the committed family-mask digest, the issuer's durable settlement and every surface settled.
The create-only record preserves the evidence and its original observation time across repeated requests.
Hosted status arms the ordinary collection due after archiving, including on a retry after the archive already landed.
Each retirement commits the issuer, erase cut, family mask and sorted closed-unit digests to a SHA-256 chain.
A create-only record and a compare-and-swap on the issuer's retirement head precede deletion of the ledger entry and its selector pages.
Exact reads distinguish retirement from absence even before a retried collector finishes deletion.

Single-owner collection takes the minimum floor from checkpoint-verified published roots of the whole lineage, including recursive forks and loss successors until their disposals settle.
A member awaiting its first checked root holds the family minimum, and a family with a placed member waits for the R87 owner path.
An in-progress disposal retains a separate family edge after unlink so it still constrains the floor until the disposal receipt lands.
Collection judges the witness window, decision lease plus skew and recorded in-flight bound against the keepers' witnessed lower bound.
It preserves the joined protection-generation floors when retiring exact-generation evidence.

The `domainStorage.eraseRetirement` policy supplies `witnessWindow`, `decisionLease` and `skew` as ISO 8601 durations.
Enable it only for a domain whose producers mint an unrepeatable incarnation and require a live-incarnation witness before using an existing unit.
The deployment bounds must cover every witness and lease that could still reference a candidate erase, including those admitted under earlier settings.

Once an erase retires, EraseStatus returns the family purge receipt with the minimum signed lineage floor and a digest committing to the retired ledger entries and closed-unit digests.
The pool signature covers both values.
Receipts issued before retirement retain their existing canonical encoding.
An operation that requires retired erase evidence receives the retryable `EraseRetired` conflict, which asks the caller to re-plan at a current basis.

## Ordered unit bindings

The shared binding judgement takes positive liveness from the exact binding cell at the append's predecessor.
A live incumbent is reused, and a vacancy can create a unit using the binding owner's nonce.
A reference to a particular incarnation requires a matching live incumbent, even after closure evidence retires.
Store-minted units carry the binding's R97 cell and use an incarnation domain distinct from wrapping generation units.
The create verdict requires a create-only live binding in the same decision as the carrier attachment.
