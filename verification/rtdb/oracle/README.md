# RTDB differential oracle

Run `lake exe rtdb-oracle --emit selftest` from the Lean package directory.
It regenerates `oracle/selftest.jsonl` using the executable Kafka reference.
Each line contains the input records and the committed slots, including the null slots for inert records.

An area registers a `Fixture` with its gate's area name, fixed output path relative to the Lake package, and deterministic contents produced from that area's executable reference.
Register it in `RTDB.Oracle.fixtures` and pass its tracked output as `--fixture` to the gate.
