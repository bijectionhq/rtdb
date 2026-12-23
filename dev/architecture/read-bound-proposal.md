# Proposal: a bound on reads

**This is a proposal. None of it is built.** It was written on 2026-12-23 from the source.
Costs are counted from the source and not measured.

## What happens today

`SET statement_timeout = '5s'` is accepted, and `SHOW` gives it back.
It bounds only how long an undecided commit is sent again.
A query runs until it ends, its client cancels it or closes the connection, or its `grpc-timeout` passes.
PostgreSQL ends the whole statement with SQLSTATE `57014`, and a client that sets the value relies on that.
No setting limits the CPU that one caller uses on a primary.
The caller's share of concurrent calls limits the number of its Flight and native calls, and not their work.
Only an enrolled read replica has a CPU allowance (`ReadCpuAllowance`).

## The two bounds

**A time for each statement.** `statement_timeout` ends every statement, as in PostgreSQL.
The time starts when the statement starts, and includes the sending of its rows.
At the end the statement's cancellation token fires, and the answer has its own code with SQLSTATE `57014`.
A write that may be with the writer answers `40003`, as a cancelled one does now.
The node's `statementTimeout` is the default for pgwire, Flight SQL and native calls; the shorter of it and a `grpc-timeout` counts.
It needs a timer beside the token of each statement, and no change of a format.
A scan that waits for its turn already refuses at `ReadSettings::deadline`, which nothing sets.

**CPU for each caller.** Each principal has an allowance of CPU milliseconds a second on each node.
`QueryCpu` already measures and refuses with `QUERY_CPU_EXHAUSTED`; a primary has to hold one for each principal instead of one for each database.
It protects callers from each other, which a time cannot do: ten short queries can use as much as one long query.
It also refuses work on a node that is idle, and the right number depends on the machine.

## Recommendation

**Build the time first, and with no default.** Clients expect it, and a node without the setting behaves as today.
Build the CPU allowance second, off by default, when one caller is seen to slow others down.

## What the owner decides

1. Whether a node that already sets `statementTimeout` may start to end its long queries on upgrade. The recommendation is yes, with a line in the release notes, because the name promises it.
2. Whether the default counts for Flight SQL and native calls. The recommendation is yes, and that watches and change feeds are exempt.
3. Whether the CPU allowance is one number for a node or a number for each database. The recommendation is one for a node.
