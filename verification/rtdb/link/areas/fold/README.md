# Fold link names

The portable runner derives Lean theorem names by prefixing each function key in the fold section of [specs.json](../../specs.json) with `link_`.
The area links intake ordering from `rtdb-fold-core` and the SHARD-v1 acknowledgement and readiness models kept beside the Verus harness in `verification/verus/fold/`.
Neither model has a production caller; whoever wires one moves it back into the owning crate with its coordinates typed.

The classic cursor decision, base selection, cover and install-evidence stubs were retired with their links once production replay ordering moved to `rtdb-log`'s `replay_order` and recovery to the newest published root object.
The former fold differential for replay, install refusal and pre-hash encoding is archived at [RTDB revision b4033d9565](https://github.com/bijectionhq/rtdb/blob/b4033d9565fb016431455682a23aba12fb63d3f5/verification/rtdb/RTDB/Recovery/Oracle.lean).
