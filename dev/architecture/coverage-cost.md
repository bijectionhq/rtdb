# What 100% proof coverage would cost, and what it could mean

**This page is an estimate and holds no decision.**
It was written on 2026-12-23 from the source, by text search and by reading.
Nothing was compiled or proved for it, and many of the proofs written this week have not been run.

The coverage number counts functions.
A function counts when it carries a proved contract itself, or when it only passes values between functions that count.
On 22 December that was 5,098 of 37,674 functions, or 13.5% (`verification/rtdb/census-units.tsv`).
The rule for "only passes values" became stricter on 23 December, so this share and a newer one can't be compared.
**In our samples, about a quarter of the remaining deciding functions could be proved without another design.**
So 100% as counted today isn't a matter of more of the same work.

## What is open

A text search over all crates in scope finds about 34,000 open functions.
It counts a little differently from the census, which has 32,576.

| Crates | Open | Decides nothing, by its text | Decides, small | Decides, large |
|---|---:|---:|---:|---:|
| `fold-persisted` | 2,758 | 985 | 1,673 | 100 |
| `typed` (sorted by text only, the list of its lane differs) | 2,631 | 603 | 1,868 | 160 |
| `writer` | 1,931 | 638 | 1,165 | 128 |
| `cell` | 1,753 | 534 | 1,076 | 143 |
| `format` | 1,672 | 491 | 1,091 | 90 |
| `tx` (sorted by text only, the list of its lane is missing) | 1,530 | 419 | 1,022 | 89 |
| `adapter-services` | 1,391 | 410 | 879 | 102 |
| all others | 20,338 | 6,124 | 13,141 | 1,073 |
| **All** | **34,004** | **10,204** | **21,915** | **1,885** |

We drew 60 of the small deciding functions at random in each of three crates and read them.

| What it would take | `fold-persisted` | `writer` | `adapter-services` | Of 180 | Over all crates | Range |
|---|---:|---:|---:|---:|---:|---:|
| closes as it is | 3 | 2 | 2 | 4% | 850 | 400 to 1,700 |
| closes after a type is split off | 5 | 12 | 11 | 16% | 3,400 | 2,400 to 4,700 |
| closes with more proved building blocks, for example for stored fields and errors | 4 | 2 | 6 | 7% | 1,500 | 850 to 2,500 |
| decides nothing on a second reading | 12 | 10 | 15 | 21% | 4,500 | 3,400 to 5,900 |
| needs another design | 36 | 34 | 26 | 53% | 11,700 | 10,100 to 13,300 |

"Needs another design" means that the function waits for storage or the network, walks a map, or holds a large part of the state, which our prover has no contract for.

**How sure this is.**
The range covers chance alone (95%).
It assumes that the other crates are like these three, and nobody has checked that.
One reader sorted all 180, and tried no proof.
Where a proof was written, 25 of 52 hand-picked functions closed, so the first three rows are more likely too high than too low.
In a second reading of 58 functions that were listed as deciding nothing, at least 5 did decide something, so that row is too high as well.

## Three meanings of 100%

### A. Every function has a contract

- **It covers** each line of code that runs, against what its own contract says.
- **It doesn't promise** that the contracts together give what a user relies on, that the storage, the clock or the network behave as assumed, or that a contract asks for the right thing.
- **It costs** about 5,700 functions of the kind that we know how to do (4,400 to 7,200).
  At about 10 lines of proof and 12 lines of controls for each, that is some 125,000 lines.
  A good round of one lane closes about 40, so it is about 140 such rounds, before repairs.
  About 13,600 more need a new design of running code, and we have no basis for a number there.
  About 14,700 decide nothing. They count only if everything that they call counts, or if the rule of counting changes.
  Without the new design the number would stop near 30%.

### B. Every decision is made in a proved step, and a rule or a review checks what calls it

- **It covers** each choice that can lose data, show it to the wrong reader or answer wrongly, as a small function without storage or network.
- **It doesn't promise** that the caller hands over the right values or obeys the answer. A text rule or a person checks that, and a text rule can miss a new caller.
- **It costs** a step for up to 19,300 deciding functions.
  At most 3,400 of the small ones call a proved function today, by a match of names.
  Many make the same choice, so the number of steps is smaller, but nobody has counted them.
  A step costs about as many lines as in A, and needs no new design of the code around it.
  It can be done in the order of danger, and each step is worth something alone.
  About 6,900 text rules exist already. The rest would need a rule or a recorded review.
- **It needs first** a count of the decisions, because the coverage number of today can't show this progress.

### C. Every guarantee in the spec has a law that rests on named, tested premises

- **It covers** the 20 promises of `spec/rtdb.allium`, for example that an acknowledged write isn't lost and that an erased row isn't readable.
- **It doesn't promise** that the running code is the modelled system. That link is B, or tests.
- **It costs** 20 laws, their links and the tests of the premises.
  Today `verification/rtdb/TRACE.md` calls all 20 partial.
  One has a theorem under its own name, for a part of it, and 19 have none, though many parts are proved.
  The premise ledger in the spec has 30 rows that name each premise, who makes it true and where a law uses it, but it has no column that says which test covers it. A test can find a false premise, and can't prove a true one.
  Six guarantees also list open points: some are missing theorems, and some are places where the code doesn't do yet what they say.
  The number of laws is small, but each is hard, and we have no basis for a time.

## What I would choose

I'd take C as the goal and B as the way there, beginning with the decisions that the 20 guarantees rest on, because A spends most of its work where no user would notice a mistake; that is a judgement, not a result.
