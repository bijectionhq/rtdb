# Typed engine conformance

Bijection can depend on `rtdb-conformance` at a pinned RTDB Git revision.
`vectors` returns the C1–C7 corpus as setup batches followed by typed operations and expected outcomes.
Implement `Runner` and call `run` for each vector to exercise the same contract against another typed engine client.
The runner supplies a fresh parent or the corpus's own tables in an empty scratch database.
The crate also exports the complete refusal catalogue, including refusals that need injected clock, history or receipt states.

The manually dispatched GitHub Actions workflow runs the memory suite, the server's refusal encoding checks and the live adapter suite.
Provide a disposable RTDB cell at the workflow revision with maintenance and row-due signing enabled, an empty database, and credentials that can read unrestricted data, submit schema and row changes, erase, fork, attach, read the attached child and raise the parent's history floor.
Discard the scratch cell after the run because the suite writes data, erases test units, creates a child and raises the history floor.
Supply private CA and client TLS material through workflow secrets when the endpoint uses them.
