# Proposal: a write session that waits for memory

**This is a proposal. None of it is built.** It was written on 2026-12-23 from the source.

## What happens today

- `MemoryBudget::reserve` answers at once. It charges the scope and each parent, or refuses with `ResourceExhausted`.
- A release only lowers the counters. It wakes nobody, so nothing can wait for room except by asking again.
- A write session reserves 32 times the encoded size of a message before it judges it.
  When the node is full, the reservation fails and the session ends, although room may come free a moment later.
  The client has to open a new session and send the same bytes again.

## The other wait

The writer already waits in one place, for the room that Logkeeper gives for appends (`writer/leave.rs`).

| | Wait for an append | Wait for memory (proposed) |
| --- | --- | --- |
| What is short | Logkeeper's room for unacknowledged appends | `rtdb_budget::MemoryBudget` of the node |
| Who owns it and wakes the waiter | Logkeeper, `Writer::ready` | the root budget, on release |
| Who waits | the writer of one database, with a batch that it has decided | a write session, with a message that nobody has judged |
| Limit | none: the batch must land, or the writer must end | a fixed time |
| Ends early | shutdown, end or move of the writer | deadline of the call, end of the call, shutdown |
| When it ends | nothing was sent | the session ends as it does today |

They are two resources with two owners, so neither wait can stand in for the other.
There is one queue for each: Logkeeper keeps its own, and the root budget gets the only one for memory.

**The writer never waits for memory.** It keeps `reserve`, which refuses at once.
A writer in the queue would not hear the command that ends it, and memory that others wait for may be freed only by its next append.
The order is therefore always memory first, append second, and the two waits cannot block each other.

## Proposal

1. The root budget owns one queue, first come, first served. A release wakes the first waiter if its request now fits.
   A new request that may wait does not pass a waiter. One that may not wait is judged as today.
2. Waiting is a separate async call. `reserve` keeps its meaning, and every present caller keeps `reserve`.
   Only the intake of a write session uses the new call, before the message goes to the writer.
3. A session has at most one waiting request. It reads no further message while it waits, so the transport slows the client down.
4. The encoded bytes of the message are charged before the wait. A message whose encoded bytes do not fit is refused at once.
   So the waiting messages themselves stay inside the limit.
5. The wait ends after a fixed time, at the deadline of the call, when the call ends, or at shutdown.
   The place in the queue is given back in each case. The request has not reached the writer, so nothing was applied by this attempt.
6. Refused at once, as today: a request larger than the limit of any budget on its path, and all work that others need to finish before they release memory, such as flush, replay and reclaim.

## What must hold

- A waiter holds no memory that another waiter needs, except its own encoded bytes.
- A release is never lost: a waiter that joins between the failed charge and the wake is still woken.
- A waiter that is cancelled after it was given room gives the room back and wakes the next one.
- The first waiter may be large and hold back small ones behind it. The fixed time bounds that.

## To decide

- The fixed time. It should be shorter than the time after which clients retry; measure both before choosing.
- Whether a refusal in a child scope with a limit of its own may wait. The proposal is no: only the room of the root is waited for.
- Whether it is needed at all. First count how often a session ends for this reason, and how soon room came free afterwards.
