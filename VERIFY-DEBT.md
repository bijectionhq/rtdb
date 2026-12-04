# Verify debt

The owner ordered the full end-to-end implementation first, with build, test and proof deferred to one final pass (2026-12-04).
Each commit that lands behaviour with unrun tests or proofs appends a line here, naming the commit and what the final pass must run.
The final pass works through this list at one RTDB and Logkeeper SHA pair and deletes the file when it is empty.

## Standing items

- Clippy `-D warnings` fails outside multi and e2e: crypt `aad.rs:7`, `aad.rs:10`, `key_table.rs:135`, `receiver_clock.rs:132`, `tokens.rs:526`; fold `history.rs:143`; plan `expr.rs:515` (`never_loop`, deny by default); plain warnings in format, index, storage, maintenance, tls and trie (reported by logkeeper-04).
- Joint M4 e2e ×5 and the full `verification/run.py` sweep, at the final SHA pair.
- Bijection-side changes since 6fd9daa92fb (CC-RV-37, CC-RV-40) were reviewed from source only.

## Per commit

- `66a664fca3` seal_terminal proto: no serving side yet; TERM-v1 adds the service and its tests.
- `test(e2e): a disposed D′'s tombstones hold no name or label` (phase3): run `RUST_MIN_STACK=16777216 cargo test --locked -p rtdb-e2e --test scenarios after_search_a_fork`; the decode expects D′'s root cut to be `ForkCut::DeclaredLoss { lost: parent }`.
