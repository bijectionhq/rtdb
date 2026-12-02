# Held recovery of an original mixed Store receipt

The source check covers the selected successful primary at RTDB `2ccd79032c64099d5be69eec23d56b5660db8afe` and Bijection `84256af92202fd1942c730dffbc74c9acb08973b`. The receiver's address stage supplies its actual `ClosePlan::Writes` arm and the initiating World admits the held Epoch's exact recovered predecessor.
The binding includes any original excluded-epoch list and this projection assumes all selected epochs are admitted.
The modeled result covers successful held recovery after a complete append. The hosted mixed Fact readiness gate remains disabled on this RTDB source.

[RTDB stages the selected primary](../rust/crates/tx/src/transact.rs) on the held predecessor. [The close writer](../rust/crates/tx/src/transact/address_close.rs) takes the ordinal from the complete mixed sequence. An Epoch writes the closure stamp and the queue payload carrying the original previous epoch. A Fact writes the empty permanent marker, canonical policy companion, and route steps at its own position in the same append. The ordinary write gate and suffix overlap check protect those keys. The candidate must complete execution and its constraints before it yields the recorded effects. The [ordered publication check](lean/ordered_effect_publication.py) separately checks installation and receipt publication after complete dispatch.

Bijection's World first requires the matching primary Root receipt at the original write version. The binding includes the reservation, exact ordered batch, each target kind, source, routes, and Fact policy commitments. The recovery reader checks each exact source queue key and its original written version. It retains the Epoch's original previous epoch and chooses the first visible marker for each Fact in a forward prefix page. The policy must be at that marker's exact occurrence and source. If the marker belongs to this append, the policy must match this append's commitment. A repeated close can therefore preserve the earlier original policy while its current queue receipt still authenticates the current append.

The [source-loading Lean check](lean/mixed_original_receipt.py) checks the matching key geometry and position decisions, the native-produced epoch and first-Fact projection, repeated-Fact behavior, and refusal for wrong receipt or write identity. Its mixed witness includes an Epoch, one repeated Fact and one first-time Fact. The controls change global ordinal, queue write version, held earliest-marker bound, policy lookup position, and first policy commitment binding in copies of the source. The model uses exact logical fields for the encoded keys and assumes a complete held page of authentic installed effects, ordered by the checked key layout. Generated wire decode, transport and installed deployments, durable journal and Store correspondence, and digest authenticity remain premises.

Collect the exact Bijection files listed in the [check](lean/mixed_original_receipt.py) under their repository-relative paths for `--bijection`.

```text
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/mixed_original_receipt.py --lean /path/to/lean --bijection /path/to/exact-bijection --output target/mixed-original-receipt/check --baseline-only
```
