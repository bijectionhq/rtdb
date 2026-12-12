# RTDB differential oracle

The Classic self-test recipe is preserved at [RTDB revision 96296767365](https://github.com/bijectionhq/rtdb/blob/96296767365ab708ee9aabcc1997f8b472591853/verification/rtdb/oracle/README.md).
`selftest.jsonl` contains the retained fixture from that historical run.

An area registers a `Fixture` with its gate's area name, fixed output path relative to the Lake package, and deterministic contents produced from that area's executable reference.
Register it in `RTDB.Oracle.fixtures` and pass its tracked output as `--fixture` to the gate.
