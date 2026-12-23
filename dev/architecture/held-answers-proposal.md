# How long a recorded answer is held

**The end after 24 hours is written on a branch and not on main.** It waits until Bijection reads without a witness where it needs none. This page was written on 2026-12-23 from the source.

A recorded read stores its answer in lease space and gives the client a sealed handle.
Today the answer ends when the history floor passes its cut, by an erase of something it names, or with its database.
A floor that never moves ends none, so each different recorded read adds an object for good.

## What a handle is used for

| Use | How long after the read it makes sense |
| --- | --- |
| The guard of a write | Until the write is decided. That is seconds, or as long as a person thinks over a form. |
| The start of a watch | Seconds, because the feed takes over from there. Later the client reads again anyway. |
| The contributors of a count, page by page | Until the last page, so minutes |
| The repeat of a decided request | It needs no answer. The receipt answers it, for 24 hours. |

A recipe travels with the client and is stored nowhere. It says how to evaluate the answer again and is worth nothing without it.

## Which end

| Option | What it means |
| --- | --- |
| A time from the read | Simple to say, but the answers of one cut then end one by one, and the fence knows only one floor for all |
| **A time from the commit that replaced the cut** | One floor for all, on the fence that restores and the history floor already use. An answer lasts at least that long after its read. |
| A number of answers for each cut or database | A client that reads much ends the answers of another one |
| The client gives the handle back | Useful, but a client that crashes gives nothing back |

**I recommend 24 hours from the commit that replaced the cut.**
It is the time for which a receipt answers a repeat, so no client has to learn a second one.
The time is that of the keepers, and each collection of the writer moves the floor.
A control record has no time of its own and ends nothing.

## What the client gets then

A guard, a watch or a page with such a handle is refused as an invalid read witness, and never passes or conflicts wrongly.
The refusal carries `answer_floor`, the lowest position whose answers can still be held, so the client knows that it has to read again and not that its input was wrong.
Only a caller whose seal was opened learns the floor.
A new recorded read at a cut below the floor is refused in the same way. A plain read there still works for as long as the history has the cut.

## Why it is safe to delete

- The writer first refuses every guard below the new floor, then stores the floor, and only then deletes. So no guard is judged with an answer that a repeat could no longer find.
- A guard that was opened before and is judged after is refused too, because the writer compares its cut with its own floor at the judgement.
- Replay needs no answer: the log holds the decision, not the guard's evidence.

## What stays open

- **A quiet database.** The answers of the newest cut stay for as long as no commit replaces it. That is right for a form that was opened yesterday, and only the number of different reads bounds it. At about ten thousand different recorded reads a day at one cut, an end by number for that cut would be worth building.
- **Reads that need no proof** should not record at all. `ReadRequest.unwitnessed` gives them neither a witness nor a handle.
- **The contributors of a count at an old cut.** They need the recorded count, so they end with it. A proposal, not built: the client could present the digest of the count, and the server would count again at that cut and compare. That needs no stored answer, but the first page costs a whole count.
