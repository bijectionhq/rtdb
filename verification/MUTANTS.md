# Generated mutants

An area's negative controls show that its contracts refuse wrong code.
`mutants.py` derives those controls from the shipped functions, so an edit to a
function changes its mutants and no find/replace text has to follow it.
RTDB and Logkeeper carry the same `mutants.py` and `mutants_selftest.py`. Keep
the copies identical.

## What runs

For each shipped Rust file that an area's harness mounts:

1. A probe places `assert(false)` at the entry of every executable function. A
   function that accepts it is **unreached**: Verus does not check its body in
   this area, or its precondition is unsatisfiable.
2. Every reached function is mutated by the operators below. One verifier run
   carries one mutant of each function, since Verus checks a function against
   the contracts of the others and never against their bodies.
3. A mutant is **killed** when an obligation located in its own function is
   refused. It is **stillborn** when it does not compile, **inconclusive** when
   the solver gives up or the failure has no location, and otherwise it
   **survives**. A failure in another function never kills it.

| Operator | Edit |
| --- | --- |
| `erase` | The body becomes a constant of its return type |
| `guard` | An `if`, `while` or match guard condition becomes `true` or `false` |
| `relation` | `<` and `<=`, `>` and `>=`, `==` and `!=` |
| `boolean`, `negation` | `&&` and `\|\|`, and a dropped `!` |
| `arithmetic` | `+` and `-`, `+=` and `-=` |
| `method` | `min` and `max`, `is_some` and `is_none`, `checked_add` and `checked_sub`, and similar pairs |
| `literal` | A flipped boolean, or an integer plus one |
| `option` | `Some(..)` becomes `None` |
| `arm` | A match arm takes the body of the next arm that differs and binds nothing it uses |
| `statement` | An assignment or a call statement is dropped |

Contracts, loop invariants, `proof!` blocks and other ghost code are never
mutated. A changed `assert` fails on its own account and would report a kill
that says nothing about the shipped code.

## Register an area

Give the area a `mutants` entry in its `area.json`. The runner then surveys it
with its controls and fails the area on anything the entry does not explain:

```json
"mutants": {
  "survivors": {"path.rs::function": {"relation: a <= 0 => a < 0": "Why the two are the same."}},
  "unreached": {"path.rs": "Where the file is verified, or why it is not."},
  "unmutated": {"path.rs::function": "Why no mutant of it can be killed."}
}
```

Every reason must describe the current result. A survivor that is now killed,
an unreached function that is now reached and an unmutated function that is now
covered all fail the area. A survivor is named by the code it changes, so
editing that code retires the entry and asks for a new judgement. Before you
accept a survivor, decide whether the mutant is equivalent. If it is not, the
contract is too weak: strengthen the contract.

`verification/rtdb/run_area.py AREA --mutants` surveys an area that has no entry
and reports what one would have to explain. No area has an entry yet: write the
first ones from the report of a real run. The evidence directory keeps the
report as `<area>-mutants.json`.

## Retire a hand-written control

With controls enabled, the survey names each control that a killed mutant makes
redundant. Either both produce the same code, or the mutant edits only code the
control also edits and every obligation (category and clause) that refused the
control refused the mutant too. Remove only the controls it names, and only from
a registered area. A control that another file names stays until that reference
moves.

A control that weakens a contract together with its body shows that an
independent law refuses the pair. Generated mutants leave contracts alone, so
they never replace one.

## When a find text no longer matches

A hand-written control replaces its `find` text by its `replace` text, and `find` must occur once in the source.
A refactor that renames, moves or reformats that code leaves the control without its place.
`verification/heal_controls.py` finds these controls and carries each edit from the last commit where it matched to the current source.
It repairs an edit only when the change around it is mechanical, so the control plants the same defect as before.

| Mode | What it does |
| --- | --- |
| `--check` | Lists the edits that do not match once and proposes nothing |
| `--dry-run` | Shows each repair and each refusal. This is the default |
| `--apply` | Writes the repairs into the registers |
| `--json` | Gives the same report as JSON, with any mode |

`MANUAL_REVIEW` means that the tool cannot show that the defect is the same, and it names the commit and the reason.
A person then reads that change and writes the edit again, or retires the control if its defect can no longer be written.
The tool runs no compiler and no prover.
A repaired control still owes the run of its area, so record that run in `VERIFY-DEBT.md`.

Some controls edit a Logkeeper or Datum source.
The tool reads it at the commit that RTDB pins, from a clone of that repository beside this one.
`--logkeeper DIR` and `--datum DIR` name another clone.
Without a clone that holds the pinned commit, the tool counts the edit under `upstream edits not read`.

RTDB and Logkeeper carry the same `heal_controls.py` and `heal_controls_selftest.py`.
Keep the copies identical.
`python3 -B verification/heal_controls_selftest.py` tests the tool and needs only git and Python.

## What a kill means

Verus refuses a mutant when it cannot prove it. That is evidence that the
contract constrains the mutated code. It does not prove the mutant wrong.
