# Supplying a complete ordinary Store effect group

This local Lean slice follows one ordinary accepted Store append after resolution has produced its full candidate effect vector.
It covers the typed handoff from that selected vector to the decoded ordinary `Tx` that supplies the publication gate.

`TransactState::resolve_store` takes the accepted candidate's `then.effects` and moves the vector into `ResolvedTransact.effects`.
`TransactPipeline` encodes that prepared record and forwards the resulting bytes in the same append decision.
`multi::pipeline::journal_record` classifies the encoded record and, for `Tx`, stores the original payload bytes in `Record::Tx`.
On the receiving path, `Replay::apply_entry` forwards the live entry to `Replay::apply`, which decodes that envelope's payload and checks its `Tx` variant before passing the decoded record to `apply_with_effects`.
The ordinary `apply_capturing` arm supplies the whole decoded `tx.effects` vector to `publish`.

The check proves that an exact codec round trip carries the same selected group into publication, preserving every occurrence, count, and relative order, including repeated effects.
It also checks the unmodified byte copy into the Tx envelope and the ordinary receiver's variant boundary.
Four controls omit the first selected effect, reverse the selected effects, rewrite the envelope payload, and forward only the first decoded effect.
Each fails a synthetic witness with distinct ordered values and a repeated effect.

The [live publication installation proof](ordered-effect-publication.md) supplies the separate terminal-state and receipt semantics for the vector delivered to it.
This proof requires the complete already-selected effect vector, exact encoder and decoder correspondence, and the same authenticated payload reaching the admitted replay position.
Effects absent before selection, unobserved journal inputs, compression and framing behavior, async replay, checkpoint completeness, and installed durability remain correspondence obligations.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized PYTHONDONTWRITEBYTECODE=1 python3 verification/lean/ordered_effect_supplier.py \
  --lean /path/to/lean --output target/ordered-effect-supplier
```
