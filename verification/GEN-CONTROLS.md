# Written negative controls

A contract that refuses no wrong code says nothing. `gen_controls.py` finds each executable function with a Verus
contract at which no registered control must fail, and writes one for it: a text edit of a decision, the function that
must refuse it and the category of the diagnostic. It reads source and registries. It compiles and proves nothing.

RTDB and Logkeeper carry the same `gen_controls.py`, `gen_controls_selftest.py` and guide. Keep the copies
identical. Only Logkeeper has a `run.py` in its Verus directory, and its rules on names and counts follow from that file.

```sh
python3 verification/gen_controls.py --file <rs_path>          # what the file's decisions still lack
python3 verification/gen_controls.py --since origin/main       # only functions that this branch wrote or changed
python3 verification/gen_controls.py --missing-only --json     # every function without a control, for another tool
python3 verification/gen_controls.py --missing-only --apply    # register the edits without a doubt
python3 verification/gen_controls_selftest.py
```

`--unit NAME` selects an area. `--per-function N` offers more than one edit of a function.
Without `--missing-only` a controlled function is read too, and only decisions that no control changes are offered.

## What it edits

In this order, the first that applies:

| Kind | Edit |
| --- | --- |
| `check` | A condition that guards a refusal never holds: `if false && c { return Err(..) }` |
| `conjunct` | One side of `&&` is dropped |
| `bound`, `limit` | `<` and `<=`, `>` and `>=`; a compared number plus one |
| `inverted` | `==` and `!=`, a dropped `!`, `is_some` and `is_none` |
| `verdict` | `true` and `false` |
| `either` | <code>&#124;&#124;</code> becomes `&&` |
| `arm`, `branch` | A match arm answers as its neighbour; a branch is never taken |
| `option`, `constant` | `Some(..)` becomes `None`; the final expression becomes a constant of its type |
| `update`, `arithmetic` | A statement is dropped; `+` and `-`. Always doubtful |

Contracts and ghost code are never edited. The find text is the fewest whole lines that occur once in the file.

## Doubts

The tool cannot know that Verus refuses an edit, or that it refuses nothing else. A candidate lists each reason for
which the declared diagnostic can be wrong: no postcondition says what the result is, a loop invariant, later arithmetic,
an index, a callee's precondition or a proof step can fail first, the two sides of a bound agree. Logkeeper compares how
often a diagnostic occurs, so there a second postcondition or exit is a doubt as well.

`--apply` registers only candidates without a doubt. `--apply --doubtful` registers all of them: run those controls and
correct each `expect` before you land it.

A registered control is a claim until its area has run. When a run refutes one:

- **The control verified.** Decide whether the edit is equivalent. If it is, remove the control. If it is not, the
  contract is too weak, and that is the finding: strengthen the contract.
- **Something else failed too.** Correct `expect`.
- **It does not compile.** Remove it, and add its shape to the self-test.

## Beside the other tools

Generated mutants (`MUTANTS.md`) judge every operator site of a unit in a run and store no text. A unit that
registers `mutants` needs nothing from here, and the tool passes over it. A control written by hand that edits a contract together with
its body tests an independent law. This tool writes none of those.
