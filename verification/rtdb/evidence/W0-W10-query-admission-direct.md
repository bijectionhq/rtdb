# W0 W10-query-admission-direct

- SHA: `fed67d7cfb13a8f4e6ff858ac04a48a944ef4dd5`
- Host: `sachas-mini.home`
- Range: `HEAD^..HEAD`
- Worktree changes: present
- free_disk_gib: 82.6
- `BIJECTION_LOCAL_EXECUTION=owner-authorized python3 /tmp/rtdb-w10-query-admission-commit.AJJ3Z0/check.py` (.): exit 0

Result: PASS

Every tracked proof and gate input matched the reported SHA.
The landing rebase to `f1fd3dee7b` preserved those inputs.
The worktree status recorded the untracked local Lake cache.
The direct check elaborated 85 modules, including `RTDB.Query.ReadAdmission`, `RTDB.System.Default.ReadRepresentation` and `RTDB.System`, with warnings as errors.
It reused cached objects from the `c35dcee4ec` System gate where the source and its imports matched and the object existed.
The source fences checked the RTDB tree, and the axiom audit checked 12,268 declarations in the imported System environment.
The roots `RTDB.System` and `RTDB.System.Default.ReadRepresentation` have a 118-module import closure with fingerprint `449bdd7e1f6022e96c96b959f2365576cebc582922ec2c5b899fea34cee9d030`.
The [first-settlement evidence](W0-W10-first-key-settlement-direct.md) records the scratch library, audit and fingerprint procedures.
For this run, traverse those two roots' RTDB imports depth-first in source order and visit each module once, compiling each dependency before its caller.
Compile a module when its source differs from the cache baseline, an import was rebuilt, or the baseline object is absent.
Otherwise reuse its baseline `.olean` and companion objects in the scratch library.

The semaphore-held Lake stage remains pending.
From a fresh checkout of `f1fd3dee7b`, this gate checks the composed System target and the query projection.

```sh
BIJECTION_LOCAL_EXECUTION=owner-authorized python3 verification/rtdb/gate.py W0 W10-query-admission --range HEAD^..HEAD --lean RTDB.System RTDB.System.Default.ReadRepresentation
```
