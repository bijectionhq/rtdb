# Proposal: how much memory one SQL transaction may take

**This is a proposal. None of it is built.** It was written on 2026-12-23 from the source, and nothing in it is measured.
It goes with [the queue for memory](memory-wait-proposal.md), and each can be decided without the other.

## What happens today

- The resolver of SQL writes reserves its memory from the execution budget of the whole node (`ResolveContext::memory`).
- The scope for queries has the same limit as the node, so it only counts.
- One large open transaction can therefore take the execution memory of every database of the node.
  Whoever asks next is refused, and that is often somebody else.
- `FairMemoryPool` already shares memory between the databases of a node, but the resolver does not take part, and the pool does not know single transactions.

## Proposal

1. The resolver takes its memory from the share that its database has in the existing pool.
2. Each open transaction gets a scope with a limit under that share (`MemoryBudget::scope_with_limit`).
   Its staged rows, its plans and its copies of pages are charged there.
3. The limit is a setting of the node. The suggested default is half of the share that the database has when the transaction opens.
4. A refusal names the limit of the transaction, so that the user sees which transaction is too large, and not that the node is full.

There is no new counter: the charges are those of today, in a narrower scope.

## What a legitimate large transaction needs

- A record may hold 64 MiB before compression.
- A row that is staged by itself reserves its document and 4 KiB more. Rows that are staged as a page cost much less.
  So many small rows, written one by one, reach the limit long before the record does.
- A limit below what a record of 64 MiB needs refuses writes that succeed today.
  Before the limit is chosen, measure the highest reservation against the size of the record for a wide update, a narrow update, a patch, and single inserts.

## Together with the queue for memory

| What does not fit | What happens |
| --- | --- |
| the limit of the transaction | refused at once: only the transaction itself could make room |
| the share of the database, or the node | today refused; with the queue, a request that may wait does so |

- Two transactions that both hold staged rows can wait for each other. Only the fixed time of the queue ends that.
  It is rarer if a transaction reserves its first pages before it stages anything.
- Commit and rollback never wait, and neither does the writer when it stages: they are what gives memory back.
- The page on the queue lets only the root make somebody wait. If the resolver may also wait for the share of its database, that page needs a second rule.

## To decide

- The limit, after the measurement.
- Whether the share of the database also bounds its queries. If not, a query can still take what the resolver leaves.
