# EG-W1 W1-0a Codex Multi branch census

- SHA: `f9712f4cfa4b35375cc727083f6bce939b7f7af9` (RTDB `origin/main`, commit date `2026-12-02T22:53:28+01:00`).
- Worktree changes: none
- Verdict: pass. Every fetched `origin/codex/multi-*` ref with commits ahead of the pinned main has a row.
- Axioms: none. This census uses Git metadata and diffs.

## Commands

- `git fetch origin` → exit 0.
- `git rev-parse origin/main`, `git rev-parse HEAD`, `git status --porcelain=v1` and `git show -s --format=%cI <main>` → exit 0 each.
- `git for-each-ref --format='%(refname:short) %(objectname)' 'refs/remotes/origin/codex/multi-*'` and `git show <main>:verification/rtdb/OWNERS.tsv` → exit 0 each.
- For each fetched tip, `git log --format='%h %s' --topo-order <main>..<tip>` → exit 0.
- For each ahead tip, `git merge-base <main> <tip>`, `git diff --no-ext-diff --no-renames --name-only <base>..<tip> --` and `git diff --no-ext-diff --no-renames --unified=0 <base>..<tip> --` → exit 0 each.

## Branch verdicts

Under OD-EG8b, `keep` retains a ref as an extraction source through W1-0b.
`Retire` is the proposed disposal after owner review and extraction of the independent fixes.
The tips and commit lists pin the branch histories at the census SHA.
Counts use the merge-base-to-tip net diff.

| Branch under `origin/codex/` | Tip | Merge base | Ahead | Changed files | Outside transferred rows | Outside residual lane | Matching additions | Verdict |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| [multi-bounded-receipts](#multi-bounded-receipts) | `4e5357599d6d` | `94a0b93e8ac8` | 30 | 81 | 32 | 53 | 125 | **Retire**. Bounded-receipt stack inherits managed-grant changes. Independent fixture candidates are indexed below. |
| [multi-endgame](#multi-endgame) | `45e37f0e251a` | `421aa21e8c8d` | 6 | 18 | 7 | 11 | 0 | **Keep**. Keep as the narrow extraction source for the signed-control test and split cell fixture fix. Reassess after W1-0b. |
| [multi-endgame-current](#multi-endgame-current) | `3e62fc3a17e7` | `5864491a16c2` | 15 | 32 | 12 | 20 | 34 | **Retire**. Continues the funded-writer candidate and managed-grant stack. |
| [multi-endgame-main](#multi-endgame-main) | `b016b75e9c34` | `46d49ea11bd9` | 11 | 28 | 12 | 18 | 4 | **Retire**. Inherits the retired managed-grant foundation. The read change is a behavior change. |
| [multi-endgame-main-v2](#multi-endgame-main-v2) | `c922846baad6` | `94a0b93e8ac8` | 30 | 76 | 27 | 47 | 125 | **Retire**. Inherits route sharding and recovered managed grants. Independent fixture candidates are indexed below. |
| [multi-endgame-main-v3](#multi-endgame-main-v3) | `9c3089ce5963` | `b6d6af449e27` | 42 | 108 | 34 | 65 | 191 | **Retire**. Inherits route sharding and pins qualified managed grants. Independent fixture candidates are indexed below. |
| [multi-endgame-rebased](#multi-endgame-rebased) | `33b9d292d22a` | `3cca8b9d6596` | 23 | 46 | 15 | 28 | 98 | **Retire**. Ends at a patch-equivalent route-sharding commit. |
| [multi-funded-activation](#multi-funded-activation) | `39608cab3dbc` | `3cca8b9d6596` | 16 | 35 | 12 | 20 | 46 | **Retire**. Inherits the managed-grant stack and changes name-reuse behavior. |
| [multi-funded-db](#multi-funded-db) | `4cfcbaf5cb88` | `5864491a16c2` | 16 | 31 | 12 | 21 | 52 | **Retire**. The recovery ballot change depends on the funded-writer stack. |
| [multi-funded-delta-pause](#multi-funded-delta-pause) | `705de80cf82c` | `3cca8b9d6596` | 17 | 38 | 12 | 20 | 69 | **Retire**. Inherits the managed-grant stack and changes cutover behavior. |
| [multi-funding-recovery](#multi-funding-recovery) | `92ed4911e54e` | `94a0b93e8ac8` | 34 | 91 | 29 | 55 | 184 | **Retire**. Inherits route sharding and managed grants. Its pin and recovery changes are outside readiness extraction. |
| [multi-hosted-enrollment](#multi-hosted-enrollment) | `18c61cc9f557` | `94a0b93e8ac8` | 25 | 48 | 15 | 28 | 104 | **Retire**. Extends managed-grant authorization with roster certification. |
| [multi-hosted-funding](#multi-hosted-funding) | `675ebdfcdd02` | `3cca8b9d6596` | 24 | 50 | 16 | 31 | 117 | **Retire**. Serves from managed application grants. The independent Arrow fixture has a newer equivalent. |
| [multi-hosted-runtime](#multi-hosted-runtime) | `67b72a2a6d08` | `94a0b93e8ac8` | 28 | 69 | 19 | 41 | 164 | **Retire**. Copies the managed-grant control-outage stack and extends it. |
| [multi-offline-bases](#multi-offline-bases) | `e8d1799d476d` | `94a0b93e8ac8` | 31 | 78 | 28 | 48 | 125 | **Retire**. Inherits route sharding and managed grants. The retained-basis tip changes behavior. |
| [multi-page-reap](#multi-page-reap) | `27e079acec36` | `b6d6af449e27` | 38 | 102 | 34 | 65 | 167 | **Retire**. Inherits route sharding and managed grants. The standalone fixture patches also occur on multi-endgame-main-v3. |
| [multi-placement-point-lookups](#multi-placement-point-lookups) | `6f8751e44251` | `3cca8b9d6596` | 19 | 37 | 14 | 25 | 63 | **Retire**. Inherits managed grants. Placement performance belongs to the endgame placement workstream. |
| [multi-portable-pages](#multi-portable-pages) | `bd87a74ff8cb` | `94a0b93e8ac8` | 25 | 68 | 25 | 42 | 99 | **Retire**. Inherits route sharding and managed grants. Cursor custody changes behavior. |
| [multi-recover-alias](#multi-recover-alias) | `937bf14c3016` | `b6d6af449e27` | 38 | 106 | 33 | 63 | 173 | **Retire**. Inherits route sharding and managed grants. Independent fixture candidates also occur on multi-endgame-main-v3. |
| [multi-sharded-placement](#multi-sharded-placement) | `bfcc4ede4c3e` | `3cca8b9d6596` | 22 | 45 | 15 | 27 | 98 | **Retire**. Ends at a patch-equivalent route-sharding commit. |
| [multi-stable-history](#multi-stable-history) | `d55b10bd0b19` | `3cca8b9d6596` | 17 | 36 | 12 | 21 | 46 | **Retire**. Inherits the managed-grant stack and changes lineage behavior. |
| [multi-terminal-read-drain](#multi-terminal-read-drain) | `9242b47c34f3` | `3cca8b9d6596` | 24 | 46 | 15 | 28 | 103 | **Retire**. Inherits managed grants and changes terminal-read behavior. |

## Readiness extraction candidates

- eg-multi-agent: `cd3155764d` (`2918129820` equivalent) switches the exact recovery key custody test to the signed control journal.
- eg-multi-agent and eg-w2-sim: `45e37f0e2` (`1d63a25652` equivalent) adjusts the warm replica budget in `multi/tests/cell.rs` and reconnects for the checkpoint replay in `multi/tests/cell/checkpoint_oracle.rs`.
- eg-multi-serve: `ee7c72936d` (`81d0095ad7`, `9fb2bbd43d` equivalents) changes the persisted fixture assertion to the Arrow continuation prefix.
- r-w4-temporal or the current transaction fixture owner: `7da1137dae` (`71b15e1d09` equivalent) retains the original replay fixture for a later mutation. The equivalent line already exists on the pinned main, outside the transferred rows.
- The Logkeeper manifest pins and CI workflow changes are outside the transferred rows.
- The owner-approved retirement includes managed-grant commits `1d28dc7408`, `08a2b144fa`, `95028b97e5` and route-sharding commit `d9b238a7cd`, including their rebased copies.

## Branch details

Paths are grouped by their §H.2 transferee or their owner at the pinned SHA.
Each matching addition records `tip line=source ID`.
The last section gives the matching source text with trailing whitespace trimmed.

### multi-bounded-receipts

Tip `4e5357599d6d704f1758c1b6504bc5dea30f6559`, merge base `94a0b93e8ac87514af7509d044c1094a29ad44c6`.

Commits ahead of main, newest first:

```text
4e5357599d feat(flight): bound durable retries for row writes
71b15e1d09 test(store): own the mutated replay fixture
935f2a40c0 feat(multi): preserve portable pagination through lossless cutover
2c377051d1 refactor(multi): certify funded placement against the application roster
86a445b262 feat(multi): serve from certified application grants
81d0095ad7 test(ordered-index): check the Arrow replay decoder fixture
ec46b2d313 fix(recovery): drain funded reads after terminal certification
f56c9228ec refactor(placement): shard DynamoDB route and worker reservations
3134e7e1cb refactor(lineage): derive logical history from signed publications
95d14b5323 fix(recovery): order funded cutover pause and cancellation
d7dd7bfc1b perf(placement): fetch warm candidates by deployment
115275208f feat(recovery): require terminal proof before reusing a funded application name
2e29ccd149 fix(multi): withdraw funded reads when terminal close is certified
2e27e284e8 fix(multi): verify funded eligibility before a recovery ballot
c62e227e0d feat(multi): keep verified application grants live during control outages
eb62345fe2 feat(multi): order funded writer candidates in application history
8216861b3f fix(recovery): settle managed sources before sealing disposal
69f53a31c2 fix(multi): read signed bases below an unresolved accepted tail
e5ba06cdef perf(placement): project capacity per worker and failed zone
e33a28a9c3 fix(multi): serve basis reads from the quorum-published prefix
293e70a38c feat(recovery): certify the exact successor in the source close
5134924328 fix(activation): reread control state after transient contention
ad1d21c97d fix(recovery): pin the funded destination before closing the source
d4bb0f0103 fix(multi): retain a writer through directory read failures
d93ab98c5d test(multi): fund warm replicas and reconnect checkpoint replays
279f295ac6 test(recovery): verify custody settlement against signed control history
682710b623 feat(multi): carry exact query bases through lossless recovery
9894664f4f test(dst): require hosted minority and warm replica replays
996c69c73e fix(multi): reclaim capacity for terminal workers
89e7fafdb8 fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/lib.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/cold_sql.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/pipeline.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/flight-sql/src/service.rs`
  - `rust/crates/flight-sql/src/v1.rs`
  - `rust/crates/flight-sql/src/v1/error.rs`
  - `rust/crates/node/src/multi_serving.rs`
  - `rust/crates/node/src/ordered_index/tree.rs`
  - `rust/crates/node/src/serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w3-storage (outside transferred rows)
  - `rust/crates/s3/src/versions/staging_uploads.rs`
  - `rust/crates/storage/src/read_lease.rs`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
  - `rust/crates/tx/src/transact.rs`
  - `rust/crates/tx/src/transact/pipeline.rs`
  - `rust/crates/tx/src/transact/retry.rs`
  - `rust/crates/tx/src/transact/tests.rs`
- r-w7-erase (outside transferred rows)
  - `rust/crates/crypt/src/file.rs`
  - `rust/crates/crypt/src/lib.rs`
  - `rust/crates/crypt/src/local.rs`
  - `rust/crates/crypt/src/tokens.rs`
  - `rust/crates/crypt/src/tokens/page_keys.rs`
  - `rust/crates/storage/src/sealing/delivery.rs`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-consensus-keeper.md`
  - `dev/doc/rtdb-multi-plan.md`
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`
  - `rust/crates/store/src/lib.rs`
  - `rust/crates/store/src/page_keys.rs`
  - `rust/crates/store/src/token_keys.rs`

Matching additions:

```text
allium/rtdb-multi.allium 241=1 242=2 244=3 351=4 555=5
dev/doc/rtdb-multi-writer-driven.md 376=6 580=7
rust/crates/db/src/multi.rs 603=8
rust/crates/db/src/multi/ordered_writer.rs 41=9 42=10 44=11 45=12 51=13 52=14 86=15 105=16 107=17 115=18 119=19 122=20 193=21 196=22 201=23 204=24 205=25 212=26 213=27 214=28 216=25 234=29 296=30 297=31 300=32 301=33 336=34 345=35 346=36 358=37 359=38
rust/crates/db/src/multi/pipeline.rs 1779=39 1780=40
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49 5833=50 5835=50 5837=51 5879=52 5884=48 5885=53 5904=54 5925=48 5926=55 5927=56
rust/crates/db/src/replay.rs 733=57 755=58 757=59 758=60
rust/crates/flight-sql/src/v1.rs 487=61
rust/crates/journal-logkeeper/src/lib.rs 254=62 255=63
rust/crates/node/src/multi_serving.rs 1924=64 1958=65 1988=66 1989=67 1992=68
rust/crates/server/src/multi/activation/history.rs 133=69
rust/crates/server/src/multi/activation/installation.rs 175=70 176=71 177=72 178=73 185=74 204=75
rust/crates/server/src/multi/activation/operator.rs 839=76
rust/crates/server/src/multi/activation/recovery.rs 465=77 520=78 529=79 777=80 944=81 968=82 969=83 1032=84 1405=85 1440=86 1967=87 1969=88 1976=89 1988=90 2045=91 2063=92 2103=93 2109=94 2110=95 2136=96 2439=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-endgame

Tip `45e37f0e251a27b387b8e46d61ee4c75d9b8041e`, merge base `421aa21e8c8d8df7f7f66edc4bafe17c22a80511`.

Commits ahead of main, newest first:

```text
45e37f0e25 test(multi): fund warm replicas and reconnect checkpoint replays
cd3155764d test(recovery): verify custody settlement against signed control history
7062ab780a feat(multi): carry exact query bases through lossless recovery
8e02f98472 test(dst): require hosted minority and warm replica replays
387ef49ea9 fix(multi): reclaim capacity for terminal workers
dbb79dfd8a fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/serving_authority.rs`
- eg-multi-route
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

None.

### multi-endgame-current

Tip `3e62fc3a17e7120e7c61cdb00d0ff0779c27da8e`, merge base `5864491a16c26174a1eecd0f61bf5f00c8f84002`.

Commits ahead of main, newest first:

```text
3e62fc3a17 feat(multi): order funded writer candidates in application history
80d31e3354 fix(recovery): settle managed sources before sealing disposal
fd7c4ec203 fix(multi): read signed bases below an unresolved accepted tail
f382d72c3d perf(placement): project capacity per worker and failed zone
8b3d25dea9 fix(multi): serve basis reads from the quorum-published prefix
41d6dc17cd feat(recovery): certify the exact successor in the source close
54a62235cd fix(activation): reread control state after transient contention
7d44cb3886 fix(recovery): pin the funded destination before closing the source
eb638f37e2 fix(multi): retain a writer through directory read failures
35bdef0464 test(multi): fund warm replicas and reconnect checkpoint replays
0cd3452d59 test(recovery): verify custody settlement against signed control history
2d9f027e42 feat(multi): carry exact query bases through lossless recovery
766fd7dc72 test(dst): require hosted minority and warm replica replays
27c8e0838a fix(multi): reclaim capacity for terminal workers
15ce130abe fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/serving_authority.rs`
- eg-multi-route
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 223=1 224=2
dev/doc/rtdb-multi-writer-driven.md 333=6 523=7
rust/crates/db/src/multi.rs 578=8
rust/crates/db/src/multi/ordered_writer.rs 43=16 45=17 49=18 53=19 56=20 141=23 144=24 145=25
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49
rust/crates/server/src/multi/activation/recovery.rs 413=77 468=78 712=80 1688=93 1694=94 1695=95 1721=96 2024=97
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-endgame-main

Tip `b016b75e9c345e413c36167527a5e66653550801`, merge base `46d49ea11bd96af966859dd8f7b4145675eb3cea`.

Commits ahead of main, newest first:

```text
b016b75e9c fix(multi): serve basis reads from the quorum-published prefix
c8e615c11a feat(recovery): certify the exact successor in the source close
aa06c1eeba fix(activation): reread control state after transient contention
e4b0b9d414 fix(recovery): pin the funded destination before closing the source
6a04677833 fix(multi): retain a writer through directory read failures
d71d77c7de test(multi): fund warm replicas and reconnect checkpoint replays
616a5863dc test(recovery): verify custody settlement against signed control history
8c8c40be37 feat(multi): carry exact query bases through lossless recovery
427174f9c0 test(dst): require hosted minority and warm replica replays
e4c0d1cd98 fix(multi): reclaim capacity for terminal workers
943bba6376 fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/serving_authority.rs`
- eg-multi-route
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
rust/crates/server/src/multi/activation/recovery.rs 413=77 468=78 712=80 1967=97
```

### multi-endgame-main-v2

Tip `c922846baad60ae5f70e7d5fb97577ebf1242ecd`, merge base `94a0b93e8ac87514af7509d044c1094a29ad44c6`.

Commits ahead of main, newest first:

```text
c922846baa fix(multi): require immutable application writer rosters
0a5eaba1f5 feat(multi): carry cursor custody in hosted archives
935f2a40c0 feat(multi): preserve portable pagination through lossless cutover
2c377051d1 refactor(multi): certify funded placement against the application roster
86a445b262 feat(multi): serve from certified application grants
81d0095ad7 test(ordered-index): check the Arrow replay decoder fixture
ec46b2d313 fix(recovery): drain funded reads after terminal certification
f56c9228ec refactor(placement): shard DynamoDB route and worker reservations
3134e7e1cb refactor(lineage): derive logical history from signed publications
95d14b5323 fix(recovery): order funded cutover pause and cancellation
d7dd7bfc1b perf(placement): fetch warm candidates by deployment
115275208f feat(recovery): require terminal proof before reusing a funded application name
2e29ccd149 fix(multi): withdraw funded reads when terminal close is certified
2e27e284e8 fix(multi): verify funded eligibility before a recovery ballot
c62e227e0d feat(multi): keep verified application grants live during control outages
eb62345fe2 feat(multi): order funded writer candidates in application history
8216861b3f fix(recovery): settle managed sources before sealing disposal
69f53a31c2 fix(multi): read signed bases below an unresolved accepted tail
e5ba06cdef perf(placement): project capacity per worker and failed zone
e33a28a9c3 fix(multi): serve basis reads from the quorum-published prefix
293e70a38c feat(recovery): certify the exact successor in the source close
5134924328 fix(activation): reread control state after transient contention
ad1d21c97d fix(recovery): pin the funded destination before closing the source
d4bb0f0103 fix(multi): retain a writer through directory read failures
d93ab98c5d test(multi): fund warm replicas and reconnect checkpoint replays
279f295ac6 test(recovery): verify custody settlement against signed control history
682710b623 feat(multi): carry exact query bases through lossless recovery
9894664f4f test(dst): require hosted minority and warm replica replays
996c69c73e fix(multi): reclaim capacity for terminal workers
89e7fafdb8 fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/lib.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/backup.rs`
  - `rust/crates/db/src/multi/backup/page_capture.rs`
  - `rust/crates/db/src/multi/backup/prepared_replay.rs`
  - `rust/crates/db/src/multi/backup/salvage.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/pipeline.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
  - `rust/crates/node/src/ordered_index/tree.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w3-storage (outside transferred rows)
  - `rust/crates/s3/src/versions/staging_uploads.rs`
  - `rust/crates/storage/src/read_lease.rs`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w7-erase (outside transferred rows)
  - `rust/crates/crypt/src/file.rs`
  - `rust/crates/crypt/src/lib.rs`
  - `rust/crates/crypt/src/local.rs`
  - `rust/crates/crypt/src/tokens.rs`
  - `rust/crates/crypt/src/tokens/page_keys.rs`
  - `rust/crates/storage/src/sealing/delivery.rs`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-consensus-keeper.md`
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`
  - `rust/crates/store/src/lib.rs`
  - `rust/crates/store/src/page_keys.rs`
  - `rust/crates/store/src/token_keys.rs`

Matching additions:

```text
allium/rtdb-multi.allium 137=121 246=1 247=2 249=3 356=4 559=5
dev/doc/rtdb-multi-writer-driven.md 376=6 580=7
rust/crates/db/src/multi.rs 603=8
rust/crates/db/src/multi/ordered_writer.rs 41=9 42=10 44=11 45=12 51=13 52=14 86=15 105=16 107=17 115=18 119=19 122=20 193=21 196=22 201=23 204=24 205=25 212=26 213=27 214=28 216=25 234=29 296=30 297=31 300=32 301=33 336=34 345=35 346=36 358=37 359=38
rust/crates/db/src/multi/pipeline.rs 1769=39 1770=40
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5808=48 5809=49 5848=50 5850=50 5852=51 5894=52 5899=48 5900=53 5919=54 5940=48 5941=55 5942=56
rust/crates/db/src/replay.rs 735=57 757=58 759=59 760=60
rust/crates/journal-logkeeper/src/lib.rs 254=62 255=63
rust/crates/node/src/multi_serving.rs 1914=64 1948=65 1978=66 1979=67 1982=68
rust/crates/server/src/multi/activation/history.rs 133=69
rust/crates/server/src/multi/activation/installation.rs 175=70 176=71 177=72 178=73 185=74 204=75
rust/crates/server/src/multi/activation/operator.rs 839=76
rust/crates/server/src/multi/activation/recovery.rs 465=77 520=78 529=79 777=80 944=81 968=82 969=83 1032=84 1405=85 1440=86 1967=87 1969=88 1976=89 1988=90 2045=91 2063=92 2103=93 2109=94 2110=95 2136=96 2439=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-endgame-main-v3

Tip `9c3089ce596313666c93fa1bbdb8929fc40435b8`, merge base `b6d6af449e277371fc9fa371dbf4deb3e83bf4cb`.

Commits ahead of main, newest first:

```text
9c3089ce59 feat(multi): recover an offline archive under a fresh alias
3170f5a696 feat(multi): reclaim expired imported pagination custody
50481c381c fix(multi): keep commissioning proposer identities stable
178403849f fix(multi): resume pinned funding on the enrolled standby
5b570c2b9b fix(multi): persist exact application funding intent
2f92038caa build(journal): align the Logkeeper client and contracts
dc783e4a07 build(multi): pin qualified Logkeeper writer grants
a3850c0177 feat(flight): bound durable retries for row writes
edee002b31 fix(multi): resolve retained bases through activation outages
d18c3e19df fix(multi): keep exact routes and controller wakeups scoped
7da1137dae test(store): own the mutated replay fixture
08a2b144fa feat(multi): sustain funded writes and gateway sessions through control outages
9f3d4580c4 fix(multi): require immutable application writer rosters
e0ba4dd491 feat(multi): carry cursor custody in hosted archives
74bee4e2c3 feat(multi): preserve portable pagination through lossless cutover
da50745444 refactor(multi): certify funded placement against the application roster
f4d364e374 feat(multi): serve from certified application grants
ee7c72936d test(ordered-index): check the Arrow replay decoder fixture
a0adebfa88 fix(recovery): drain funded reads after terminal certification
d9b238a7cd refactor(placement): shard DynamoDB route and worker reservations
9f99320730 refactor(lineage): derive logical history from signed publications
5ec7065d5c fix(recovery): order funded cutover pause and cancellation
cbad335b94 perf(placement): fetch warm candidates by deployment
0b5ce3ec29 feat(recovery): require terminal proof before reusing a funded application name
8f50ebab30 fix(multi): withdraw funded reads when terminal close is certified
95c20d5cb0 fix(multi): verify funded eligibility before a recovery ballot
1d28dc7408 feat(multi): keep verified application grants live during control outages
c1950970ea feat(multi): order funded writer candidates in application history
c6d0aad2d0 fix(recovery): settle managed sources before sealing disposal
0d082aa238 fix(multi): read signed bases below an unresolved accepted tail
b57b9c8e2c perf(placement): project capacity per worker and failed zone
92f8028648 fix(multi): serve basis reads from the quorum-published prefix
06415dadce feat(recovery): certify the exact successor in the source close
a9cd2f650c fix(activation): reread control state after transient contention
e4eb0a3ddf fix(recovery): pin the funded destination before closing the source
95028b97e5 fix(multi): retain a writer through directory read failures
1d63a25652 test(multi): fund warm replicas and reconnect checkpoint replays
2918129820 test(recovery): verify custody settlement against signed control history
fff2b68030 feat(multi): carry exact query bases through lossless recovery
873c78410c test(dst): require hosted minority and warm replica replays
e841bf1ec1 fix(multi): reclaim capacity for terminal workers
deda647047 fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/lib.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/backup.rs`
  - `rust/crates/db/src/multi/backup/page_capture.rs`
  - `rust/crates/db/src/multi/backup/prepared_replay.rs`
  - `rust/crates/db/src/multi/backup/salvage.rs`
  - `rust/crates/db/src/multi/cold_sql.rs`
  - `rust/crates/db/src/multi/keeper_clock.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/pipeline.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/admin/funding.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
  - `rust/crates/multi/src/session.rs`
- eg-multi-serve
  - `rust/crates/flight-sql/src/service.rs`
  - `rust/crates/flight-sql/src/v1.rs`
  - `rust/crates/flight-sql/src/v1/error.rs`
  - `rust/crates/node/src/multi_serving.rs`
  - `rust/crates/node/src/multi_serving/ranked.rs`
  - `rust/crates/node/src/node.rs`
  - `rust/crates/node/src/ordered_index/tree.rs`
  - `rust/crates/node/src/serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w2-replication (outside transferred rows)
  - `rust/crates/simulation/src/sessions.rs`
- r-w3-storage (outside transferred rows)
  - `rust/crates/s3/src/versions/staging_uploads.rs`
  - `rust/crates/storage/src/read_lease.rs`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
  - `rust/crates/tx/src/transact.rs`
  - `rust/crates/tx/src/transact/pipeline.rs`
  - `rust/crates/tx/src/transact/retry.rs`
  - `rust/crates/tx/src/transact/tests.rs`
- r-w7-erase (outside transferred rows)
  - `rust/crates/crypt/src/file.rs`
  - `rust/crates/crypt/src/file/replicas.rs`
  - `rust/crates/crypt/src/lib.rs`
  - `rust/crates/crypt/src/local.rs`
  - `rust/crates/crypt/src/tokens.rs`
  - `rust/crates/crypt/src/tokens/page_keys.rs`
  - `rust/crates/storage/src/sealing/delivery.rs`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-consensus-keeper.md`
  - `dev/doc/rtdb-multi-plan.md`
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`
  - `rust/crates/store/src/lib.rs`
  - `rust/crates/store/src/page_keys.rs`
  - `rust/crates/store/src/token_keys.rs`

Matching additions:

```text
allium/rtdb-multi.allium 146=122 150=121 265=1 266=2 268=3 375=4 584=5
dev/doc/rtdb-multi-plan.md 1107=123 1109=124 1113=125 1117=126 1120=127
dev/doc/rtdb-multi-writer-driven.md 383=6 587=7
rust/crates/db/src/multi.rs 605=8
rust/crates/db/src/multi/ordered_writer.rs 49=128 50=129 51=130 55=131 58=132 60=9 61=10 63=11 64=133 69=13 70=14 89=134 91=135 120=15 150=16 152=17 160=18 164=19 167=20 195=136 197=29 242=21 245=22 250=23 253=137 254=25 261=26 262=27 263=28 265=25 283=29 345=30 346=31 349=32 350=33 385=34 394=35 395=36 407=37 408=38
rust/crates/db/src/multi/pipeline.rs 1779=39 1780=40
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5821=48 5822=49 5861=50 5863=50 5865=51 5907=52 5912=48 5913=53 5932=54 5953=48 5954=55 5955=56 6049=48 6050=49 6064=138 6065=139 6066=140
rust/crates/db/src/replay.rs 756=57 799=58 801=59 802=60
rust/crates/flight-sql/src/v1.rs 487=61
rust/crates/journal-logkeeper/src/lib.rs 254=62 255=63
rust/crates/multi/src/admin/funding.rs 78=141 79=142 80=143 96=144 97=145 99=146 100=147
rust/crates/multi/src/agent.rs 46=148 63=149 713=150 1317=151
rust/crates/multi/src/agent/funding.rs 13=152
rust/crates/multi/src/agent/warm.rs 179=153
rust/crates/multi/src/application.rs 46=154 93=149 110=149 140=155 141=156 377=157
rust/crates/multi/src/application/disposal.rs 103=149 175=149
rust/crates/multi/src/main.rs 24=158 103=159 321=160
rust/crates/multi/src/process.rs 95=161 165=162 166=163 175=164 212=165
rust/crates/multi/src/session.rs 392=166 403=167 407=168
rust/crates/multi/tests/cell.rs 1934=169 2024=170 2167=171 2186=172 2245=173 2257=174
rust/crates/node/src/multi_serving.rs 809=175 1971=64 2005=65 2040=66 2041=67 2044=68
rust/crates/server/src/multi/activation/alias_archive.rs 38=176 95=177 101=178
rust/crates/server/src/multi/activation/history.rs 209=69
rust/crates/server/src/multi/activation/installation.rs 182=179 224=70 225=71 227=180 229=181 230=73 256=75 303=182 330=183
rust/crates/server/src/multi/activation/operator.rs 839=76
rust/crates/server/src/multi/activation/recovery.rs 470=77 525=78 534=79 782=80 949=81 973=82 974=83 1037=84 1410=85 1445=86 1973=87 1975=88 1982=89 2002=90 2059=91 2077=92 2117=93 2123=94 2124=95 2150=96 2453=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-endgame-rebased

Tip `33b9d292d22ae0a754d508b04e53f2cc42d3680d`, merge base `3cca8b9d6596b7e07a073d16e91bfa27b136bf08`.

Commits ahead of main, newest first:

```text
33b9d292d2 refactor(placement): shard DynamoDB route and worker reservations
ba4152df2b refactor(lineage): derive logical history from signed publications
d8ca4a0a0b fix(recovery): order funded cutover pause and cancellation
7957709c0e perf(placement): fetch warm candidates by deployment
ffbf63148c feat(recovery): require terminal proof before reusing a funded application name
91c59e72f1 fix(multi): withdraw funded reads when terminal close is certified
03fe0aecda fix(multi): verify funded eligibility before a recovery ballot
0352933345 feat(multi): keep verified application grants live during control outages
fbb172c416 feat(multi): order funded writer candidates in application history
7ffdf942d4 fix(recovery): settle managed sources before sealing disposal
cecb7d6cd1 fix(multi): read signed bases below an unresolved accepted tail
d480576013 perf(placement): project capacity per worker and failed zone
e30e9ee1f6 fix(multi): serve basis reads from the quorum-published prefix
6d4664592e feat(recovery): certify the exact successor in the source close
ac833462c2 fix(activation): reread control state after transient contention
104c9289f5 fix(recovery): pin the funded destination before closing the source
b05ef2f81c fix(multi): retain a writer through directory read failures
21eaaf0f9c test(multi): fund warm replicas and reconnect checkpoint replays
096bc5fdd9 test(recovery): verify custody settlement against signed control history
9e843efa94 feat(multi): carry exact query bases through lossless recovery
ef7a9ddeec test(dst): require hosted minority and warm replica replays
b50a9807f1 fix(multi): reclaim capacity for terminal workers
c5ba05f85c fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 231=1 232=2 234=3 538=5
dev/doc/rtdb-multi-writer-driven.md 333=6 526=7
rust/crates/db/src/multi.rs 595=8
rust/crates/db/src/multi/ordered_writer.rs 47=15 54=184 57=185 65=16 67=17 75=18 79=19 82=20 153=21 156=22 161=23 164=24 165=25 172=26 173=27 174=28 176=25 194=29 256=30 258=186 263=32 264=33 308=35 309=36 321=37 322=38
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49 5833=50 5835=50 5837=51 5893=48 5894=55 5895=56
rust/crates/db/src/replay.rs 733=57 755=58 757=59 758=60
rust/crates/server/src/multi/activation/installation.rs 159=70 160=71 161=187 167=188 180=189
rust/crates/server/src/multi/activation/operator.rs 836=76
rust/crates/server/src/multi/activation/recovery.rs 448=77 503=78 512=79 760=80 960=84 1309=85 1344=86 1864=87 1866=88 1872=190 1874=90 1967=93 1973=94 1974=95 2000=96 2303=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-funded-activation

Tip `39608cab3dbc1033d0d8e0ebe698543e2dda90c2`, merge base `3cca8b9d6596b7e07a073d16e91bfa27b136bf08`.

Commits ahead of main, newest first:

```text
39608cab3d feat(recovery): require terminal proof before reusing a funded application name
fbb172c416 feat(multi): order funded writer candidates in application history
7ffdf942d4 fix(recovery): settle managed sources before sealing disposal
cecb7d6cd1 fix(multi): read signed bases below an unresolved accepted tail
d480576013 perf(placement): project capacity per worker and failed zone
e30e9ee1f6 fix(multi): serve basis reads from the quorum-published prefix
6d4664592e feat(recovery): certify the exact successor in the source close
ac833462c2 fix(activation): reread control state after transient contention
104c9289f5 fix(recovery): pin the funded destination before closing the source
b05ef2f81c fix(multi): retain a writer through directory read failures
21eaaf0f9c test(multi): fund warm replicas and reconnect checkpoint replays
096bc5fdd9 test(recovery): verify custody settlement against signed control history
9e843efa94 feat(multi): carry exact query bases through lossless recovery
ef7a9ddeec test(dst): require hosted minority and warm replica replays
b50a9807f1 fix(multi): reclaim capacity for terminal workers
c5ba05f85c fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/serving_authority.rs`
- eg-multi-route
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 224=1 225=2
dev/doc/rtdb-multi-writer-driven.md 333=6 523=7
rust/crates/db/src/multi.rs 595=8
rust/crates/db/src/multi/ordered_writer.rs 43=16 45=17 49=18 53=19 56=20 141=23 144=24 145=25
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49
rust/crates/server/src/multi/activation/installation.rs 159=191 160=192 168=188
rust/crates/server/src/multi/activation/operator.rs 836=76
rust/crates/server/src/multi/activation/recovery.rs 439=77 494=78 503=79 751=80 951=84 1297=85 1332=86 1852=87 1854=88 1860=190 1862=90 1953=93 1959=94 1960=95 1986=96 2289=97
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-funded-db

Tip `4cfcbaf5cb881d737ea582bc679887d84feaf119`, merge base `5864491a16c26174a1eecd0f61bf5f00c8f84002`.

Commits ahead of main, newest first:

```text
4cfcbaf5cb fix(multi): verify funded eligibility before a recovery ballot
00017c5ccb feat(multi): keep verified application grants live during control outages
fa1f806946 feat(multi): order funded writer candidates in application history
fd7c4ec203 fix(multi): read signed bases below an unresolved accepted tail
f382d72c3d perf(placement): project capacity per worker and failed zone
8b3d25dea9 fix(multi): serve basis reads from the quorum-published prefix
41d6dc17cd feat(recovery): certify the exact successor in the source close
54a62235cd fix(activation): reread control state after transient contention
7d44cb3886 fix(recovery): pin the funded destination before closing the source
eb638f37e2 fix(multi): retain a writer through directory read failures
35bdef0464 test(multi): fund warm replicas and reconnect checkpoint replays
0cd3452d59 test(recovery): verify custody settlement against signed control history
2d9f027e42 feat(multi): carry exact query bases through lossless recovery
766fd7dc72 test(dst): require hosted minority and warm replica replays
27c8e0838a fix(multi): reclaim capacity for terminal workers
15ce130abe fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
- eg-multi-route
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 223=1 224=2 226=3
rust/crates/db/src/multi.rs 578=8
rust/crates/db/src/multi/ordered_writer.rs 45=15 52=184 55=185 63=16 65=17 73=18 77=19 80=20 151=21 154=22 159=23 162=24 163=25 170=26 171=27 172=28 174=25 192=29 254=30 256=193 261=32 262=33 306=35 307=36 319=37 320=38
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49 5833=50 5835=50 5837=51 5892=48 5893=55 5894=56
rust/crates/db/src/replay.rs 752=58 754=59 755=60
rust/crates/server/src/multi/activation/recovery.rs 413=77 468=78 712=80 1967=97
```

### multi-funded-delta-pause

Tip `705de80cf82c11a13f13316a616a5a01918b64a8`, merge base `3cca8b9d6596b7e07a073d16e91bfa27b136bf08`.

Commits ahead of main, newest first:

```text
705de80cf8 fix(recovery): order funded cutover pause and cancellation
39608cab3d feat(recovery): require terminal proof before reusing a funded application name
fbb172c416 feat(multi): order funded writer candidates in application history
7ffdf942d4 fix(recovery): settle managed sources before sealing disposal
cecb7d6cd1 fix(multi): read signed bases below an unresolved accepted tail
d480576013 perf(placement): project capacity per worker and failed zone
e30e9ee1f6 fix(multi): serve basis reads from the quorum-published prefix
6d4664592e feat(recovery): certify the exact successor in the source close
ac833462c2 fix(activation): reread control state after transient contention
104c9289f5 fix(recovery): pin the funded destination before closing the source
b05ef2f81c fix(multi): retain a writer through directory read failures
21eaaf0f9c test(multi): fund warm replicas and reconnect checkpoint replays
096bc5fdd9 test(recovery): verify custody settlement against signed control history
9e843efa94 feat(multi): carry exact query bases through lossless recovery
ef7a9ddeec test(dst): require hosted minority and warm replica replays
b50a9807f1 fix(multi): reclaim capacity for terminal workers
c5ba05f85c fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/serving_authority.rs`
- eg-multi-route
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 224=1 225=2 527=5
dev/doc/rtdb-multi-writer-driven.md 333=6 526=7
rust/crates/db/src/multi.rs 595=8
rust/crates/db/src/multi/ordered_writer.rs 43=16 45=17 49=18 53=19 56=20 141=23 144=24 145=25
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49
rust/crates/server/src/multi/activation/installation.rs 159=70 160=71 161=187 167=188 180=189
rust/crates/server/src/multi/activation/operator.rs 836=76
rust/crates/server/src/multi/activation/recovery.rs 448=77 503=78 512=79 760=80 960=84 1309=85 1344=86 1864=87 1866=88 1872=190 1874=90 1965=93 1971=94 1972=95 1998=96 2301=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-funding-recovery

Tip `92ed4911e54e31ab45ba51f2452f7535a1f3077a`, merge base `94a0b93e8ac87514af7509d044c1094a29ad44c6`.

Commits ahead of main, newest first:

```text
92ed4911e5 fix(multi): keep commissioning proposer identities stable
45bd5649f2 fix(multi): resume pinned funding on the enrolled standby
17c16a4bea feat(multi): sustain funded writes and gateway sessions through control outages
3de243eb19 fix(multi): persist exact application funding intent
c922846baa fix(multi): require immutable application writer rosters
0a5eaba1f5 feat(multi): carry cursor custody in hosted archives
935f2a40c0 feat(multi): preserve portable pagination through lossless cutover
2c377051d1 refactor(multi): certify funded placement against the application roster
86a445b262 feat(multi): serve from certified application grants
81d0095ad7 test(ordered-index): check the Arrow replay decoder fixture
ec46b2d313 fix(recovery): drain funded reads after terminal certification
f56c9228ec refactor(placement): shard DynamoDB route and worker reservations
3134e7e1cb refactor(lineage): derive logical history from signed publications
95d14b5323 fix(recovery): order funded cutover pause and cancellation
d7dd7bfc1b perf(placement): fetch warm candidates by deployment
115275208f feat(recovery): require terminal proof before reusing a funded application name
2e29ccd149 fix(multi): withdraw funded reads when terminal close is certified
2e27e284e8 fix(multi): verify funded eligibility before a recovery ballot
c62e227e0d feat(multi): keep verified application grants live during control outages
eb62345fe2 feat(multi): order funded writer candidates in application history
8216861b3f fix(recovery): settle managed sources before sealing disposal
69f53a31c2 fix(multi): read signed bases below an unresolved accepted tail
e5ba06cdef perf(placement): project capacity per worker and failed zone
e33a28a9c3 fix(multi): serve basis reads from the quorum-published prefix
293e70a38c feat(recovery): certify the exact successor in the source close
5134924328 fix(activation): reread control state after transient contention
ad1d21c97d fix(recovery): pin the funded destination before closing the source
d4bb0f0103 fix(multi): retain a writer through directory read failures
d93ab98c5d test(multi): fund warm replicas and reconnect checkpoint replays
279f295ac6 test(recovery): verify custody settlement against signed control history
682710b623 feat(multi): carry exact query bases through lossless recovery
9894664f4f test(dst): require hosted minority and warm replica replays
996c69c73e fix(multi): reclaim capacity for terminal workers
89e7fafdb8 fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/lib.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/backup.rs`
  - `rust/crates/db/src/multi/backup/page_capture.rs`
  - `rust/crates/db/src/multi/backup/prepared_replay.rs`
  - `rust/crates/db/src/multi/backup/salvage.rs`
  - `rust/crates/db/src/multi/keeper_clock.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/pipeline.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/admin/funding.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
  - `rust/crates/multi/src/session.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
  - `rust/crates/node/src/node.rs`
  - `rust/crates/node/src/ordered_index/tree.rs`
  - `rust/crates/node/src/serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w2-replication (outside transferred rows)
  - `rust/crates/simulation/src/sessions.rs`
- r-w3-storage (outside transferred rows)
  - `rust/crates/s3/src/versions/staging_uploads.rs`
  - `rust/crates/storage/src/read_lease.rs`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w7-erase (outside transferred rows)
  - `rust/crates/crypt/src/file.rs`
  - `rust/crates/crypt/src/lib.rs`
  - `rust/crates/crypt/src/local.rs`
  - `rust/crates/crypt/src/tokens.rs`
  - `rust/crates/crypt/src/tokens/page_keys.rs`
  - `rust/crates/storage/src/sealing/delivery.rs`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-consensus-keeper.md`
  - `dev/doc/rtdb-multi-plan.md`
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`
  - `rust/crates/store/src/lib.rs`
  - `rust/crates/store/src/page_keys.rs`
  - `rust/crates/store/src/token_keys.rs`

Matching additions:

```text
allium/rtdb-multi.allium 143=122 147=121 258=1 259=2 261=3 368=4 571=5
dev/doc/rtdb-multi-plan.md 1107=123 1109=124 1113=125 1117=126 1120=127
dev/doc/rtdb-multi-writer-driven.md 376=6 580=7
rust/crates/db/src/multi.rs 605=8
rust/crates/db/src/multi/ordered_writer.rs 49=128 50=129 51=130 55=131 58=132 60=9 61=10 63=11 64=133 69=13 70=14 89=134 91=135 120=15 147=16 149=17 157=18 161=19 164=20 192=136 194=29 239=21 242=22 247=23 250=137 251=25 258=26 259=27 260=28 262=25 280=29 342=30 343=31 346=32 347=33 382=34 391=35 392=36 404=37 405=38
rust/crates/db/src/multi/pipeline.rs 1769=39 1770=40
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5808=48 5809=49 5848=50 5850=50 5852=51 5894=52 5899=48 5900=53 5919=54 5940=48 5941=55 5942=56 6036=48 6037=49 6051=138 6052=139 6053=140
rust/crates/db/src/replay.rs 735=57 757=58 759=59 760=60
rust/crates/journal-logkeeper/src/lib.rs 254=62 255=63
rust/crates/multi/src/admin/funding.rs 78=141 79=142 80=143 96=144 97=145 99=146 100=147
rust/crates/multi/src/agent.rs 46=148 63=149 713=150 1317=151
rust/crates/multi/src/agent/funding.rs 13=152
rust/crates/multi/src/agent/warm.rs 179=153
rust/crates/multi/src/application.rs 44=154 91=149 108=149 138=155 139=156 375=157
rust/crates/multi/src/application/disposal.rs 103=149 175=149
rust/crates/multi/src/main.rs 24=158 100=159 300=160
rust/crates/multi/src/process.rs 95=161 165=162 166=163 175=164 212=165
rust/crates/multi/src/session.rs 392=166 403=167 407=168
rust/crates/multi/tests/cell.rs 1887=170 2009=171 2028=172 2087=173 2099=174
rust/crates/node/src/multi_serving.rs 795=175 1959=64 1993=65 2028=66 2029=67 2032=68
rust/crates/server/src/multi/activation/history.rs 133=69
rust/crates/server/src/multi/activation/installation.rs 182=179 224=70 225=71 227=180 229=181 230=73 256=75
rust/crates/server/src/multi/activation/operator.rs 839=76
rust/crates/server/src/multi/activation/recovery.rs 465=77 520=78 529=79 777=80 944=81 968=82 969=83 1032=84 1405=85 1440=86 1967=87 1969=88 1976=89 1996=90 2053=91 2071=92 2111=93 2117=94 2118=95 2144=96 2447=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-hosted-enrollment

Tip `18c61cc9f557a9109fdfacf88e152e63e53c2002`, merge base `94a0b93e8ac87514af7509d044c1094a29ad44c6`.

Commits ahead of main, newest first:

```text
18c61cc9f5 refactor(multi): certify funded placement against the application roster
ec46b2d313 fix(recovery): drain funded reads after terminal certification
f56c9228ec refactor(placement): shard DynamoDB route and worker reservations
3134e7e1cb refactor(lineage): derive logical history from signed publications
95d14b5323 fix(recovery): order funded cutover pause and cancellation
d7dd7bfc1b perf(placement): fetch warm candidates by deployment
115275208f feat(recovery): require terminal proof before reusing a funded application name
2e29ccd149 fix(multi): withdraw funded reads when terminal close is certified
2e27e284e8 fix(multi): verify funded eligibility before a recovery ballot
c62e227e0d feat(multi): keep verified application grants live during control outages
eb62345fe2 feat(multi): order funded writer candidates in application history
8216861b3f fix(recovery): settle managed sources before sealing disposal
69f53a31c2 fix(multi): read signed bases below an unresolved accepted tail
e5ba06cdef perf(placement): project capacity per worker and failed zone
e33a28a9c3 fix(multi): serve basis reads from the quorum-published prefix
293e70a38c feat(recovery): certify the exact successor in the source close
5134924328 fix(activation): reread control state after transient contention
ad1d21c97d fix(recovery): pin the funded destination before closing the source
d4bb0f0103 fix(multi): retain a writer through directory read failures
d93ab98c5d test(multi): fund warm replicas and reconnect checkpoint replays
279f295ac6 test(recovery): verify custody settlement against signed control history
682710b623 feat(multi): carry exact query bases through lossless recovery
9894664f4f test(dst): require hosted minority and warm replica replays
996c69c73e fix(multi): reclaim capacity for terminal workers
89e7fafdb8 fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 234=1 235=2 237=3 542=5
dev/doc/rtdb-multi-writer-driven.md 376=6 580=7
rust/crates/db/src/multi.rs 595=8
rust/crates/db/src/multi/ordered_writer.rs 47=15 54=184 57=185 65=16 67=17 75=18 79=19 82=20 153=21 156=22 161=23 164=24 165=25 172=26 173=27 174=28 176=25 194=29 256=30 258=186 263=32 264=33 308=35 309=36 321=37 322=38
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49 5833=50 5835=50 5837=51 5893=48 5894=55 5895=56
rust/crates/db/src/replay.rs 733=57 755=58 757=59 758=60
rust/crates/server/src/multi/activation/installation.rs 175=70 176=71 177=72 178=73 185=74 204=75
rust/crates/server/src/multi/activation/operator.rs 836=76
rust/crates/server/src/multi/activation/recovery.rs 465=77 520=78 529=79 777=80 944=81 968=82 969=83 1032=84 1381=85 1416=86 1943=87 1945=88 1952=89 1964=90 2021=91 2039=92 2079=93 2085=94 2086=95 2112=96 2415=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-hosted-funding

Tip `675ebdfcdd029b8a43246b5c80d099ab3a67a043`, merge base `3cca8b9d6596b7e07a073d16e91bfa27b136bf08`.

Commits ahead of main, newest first:

```text
675ebdfcdd feat(multi): serve from certified application grants
9fb2bbd43d test(ordered-index): check the Arrow replay decoder fixture
ba4152df2b refactor(lineage): derive logical history from signed publications
d8ca4a0a0b fix(recovery): order funded cutover pause and cancellation
7957709c0e perf(placement): fetch warm candidates by deployment
ffbf63148c feat(recovery): require terminal proof before reusing a funded application name
91c59e72f1 fix(multi): withdraw funded reads when terminal close is certified
03fe0aecda fix(multi): verify funded eligibility before a recovery ballot
0352933345 feat(multi): keep verified application grants live during control outages
fbb172c416 feat(multi): order funded writer candidates in application history
7ffdf942d4 fix(recovery): settle managed sources before sealing disposal
cecb7d6cd1 fix(multi): read signed bases below an unresolved accepted tail
d480576013 perf(placement): project capacity per worker and failed zone
e30e9ee1f6 fix(multi): serve basis reads from the quorum-published prefix
6d4664592e feat(recovery): certify the exact successor in the source close
ac833462c2 fix(activation): reread control state after transient contention
104c9289f5 fix(recovery): pin the funded destination before closing the source
b05ef2f81c fix(multi): retain a writer through directory read failures
21eaaf0f9c test(multi): fund warm replicas and reconnect checkpoint replays
096bc5fdd9 test(recovery): verify custody settlement against signed control history
9e843efa94 feat(multi): carry exact query bases through lossless recovery
ef7a9ddeec test(dst): require hosted minority and warm replica replays
b50a9807f1 fix(multi): reclaim capacity for terminal workers
c5ba05f85c fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/lib.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/pipeline.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
  - `rust/crates/node/src/ordered_index/tree.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w3-storage (outside transferred rows)
  - `rust/crates/storage/src/read_lease.rs`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w7-erase (outside transferred rows)
  - `rust/crates/storage/src/sealing/delivery.rs`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 226=1 227=2 229=3 336=4 538=5
dev/doc/rtdb-multi-writer-driven.md 333=6 526=7
rust/crates/db/src/multi.rs 596=8
rust/crates/db/src/multi/ordered_writer.rs 41=9 42=10 44=11 45=12 51=13 52=14 86=15 105=16 107=17 115=18 119=19 122=20 193=21 196=22 201=23 204=24 205=25 212=26 213=27 214=28 216=25 234=29 296=30 297=31 300=32 301=33 336=34 345=35 346=36 358=37 359=38
rust/crates/db/src/multi/pipeline.rs 1769=39 1770=40
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49 5833=50 5835=50 5837=51 5879=52 5884=48 5885=53 5904=54 5925=48 5926=55 5927=56
rust/crates/db/src/replay.rs 733=57 755=58 757=59 758=60
rust/crates/journal-logkeeper/src/lib.rs 254=62 255=63
rust/crates/node/src/multi_serving.rs 1914=64 1948=65 1978=66 1979=67 1982=68
rust/crates/server/src/multi/activation/installation.rs 159=70 160=71 161=187 167=188 180=189
rust/crates/server/src/multi/activation/operator.rs 836=76
rust/crates/server/src/multi/activation/recovery.rs 448=77 503=78 512=79 760=80 960=84 1309=85 1344=86 1864=87 1866=88 1872=190 1874=90 1967=93 1973=94 1974=95 2000=96 2303=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-hosted-runtime

Tip `67b72a2a6d087a76603ac7b37bc0d26b0453a0b7`, merge base `94a0b93e8ac87514af7509d044c1094a29ad44c6`.

Commits ahead of main, newest first:

```text
67b72a2a6d feat(multi): sustain funded writes and gateway sessions through control outages
2c377051d1 refactor(multi): certify funded placement against the application roster
86a445b262 feat(multi): serve from certified application grants
81d0095ad7 test(ordered-index): check the Arrow replay decoder fixture
ec46b2d313 fix(recovery): drain funded reads after terminal certification
f56c9228ec refactor(placement): shard DynamoDB route and worker reservations
3134e7e1cb refactor(lineage): derive logical history from signed publications
95d14b5323 fix(recovery): order funded cutover pause and cancellation
d7dd7bfc1b perf(placement): fetch warm candidates by deployment
115275208f feat(recovery): require terminal proof before reusing a funded application name
2e29ccd149 fix(multi): withdraw funded reads when terminal close is certified
2e27e284e8 fix(multi): verify funded eligibility before a recovery ballot
c62e227e0d feat(multi): keep verified application grants live during control outages
eb62345fe2 feat(multi): order funded writer candidates in application history
8216861b3f fix(recovery): settle managed sources before sealing disposal
69f53a31c2 fix(multi): read signed bases below an unresolved accepted tail
e5ba06cdef perf(placement): project capacity per worker and failed zone
e33a28a9c3 fix(multi): serve basis reads from the quorum-published prefix
293e70a38c feat(recovery): certify the exact successor in the source close
5134924328 fix(activation): reread control state after transient contention
ad1d21c97d fix(recovery): pin the funded destination before closing the source
d4bb0f0103 fix(multi): retain a writer through directory read failures
d93ab98c5d test(multi): fund warm replicas and reconnect checkpoint replays
279f295ac6 test(recovery): verify custody settlement against signed control history
682710b623 feat(multi): carry exact query bases through lossless recovery
9894664f4f test(dst): require hosted minority and warm replica replays
996c69c73e fix(multi): reclaim capacity for terminal workers
89e7fafdb8 fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/lib.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/keeper_clock.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/pipeline.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/admin/funding.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
  - `rust/crates/multi/src/session.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
  - `rust/crates/node/src/node.rs`
  - `rust/crates/node/src/ordered_index/tree.rs`
  - `rust/crates/node/src/serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w2-replication (outside transferred rows)
  - `rust/crates/simulation/src/sessions.rs`
- r-w3-storage (outside transferred rows)
  - `rust/crates/storage/src/read_lease.rs`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w7-erase (outside transferred rows)
  - `rust/crates/storage/src/sealing/delivery.rs`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-plan.md`
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 240=1 241=2 243=3 350=4 553=5
dev/doc/rtdb-multi-plan.md 1107=123 1109=124 1113=125 1115=127
dev/doc/rtdb-multi-writer-driven.md 376=6 580=7
rust/crates/db/src/multi.rs 596=8
rust/crates/db/src/multi/ordered_writer.rs 49=128 50=129 51=130 55=131 58=132 60=9 61=10 63=11 64=133 69=13 70=14 89=134 91=135 107=15 134=16 136=17 144=18 148=19 151=20 222=21 225=22 230=23 233=24 234=25 241=26 242=27 243=28 245=25 263=29 325=30 326=31 329=32 330=33 365=34 374=35 375=36 387=37 388=38
rust/crates/db/src/multi/pipeline.rs 1769=39 1770=40
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49 5833=50 5835=50 5837=51 5879=52 5884=48 5885=53 5904=54 5925=48 5926=55 5927=56
rust/crates/db/src/replay.rs 733=57 755=58 757=59 758=60
rust/crates/journal-logkeeper/src/lib.rs 254=62 255=63
rust/crates/multi/src/agent.rs 46=148 63=149 713=150 1317=151
rust/crates/multi/src/agent/funding.rs 13=152
rust/crates/multi/src/agent/warm.rs 172=153
rust/crates/multi/src/application.rs 43=154 90=149 107=149 137=155 138=156 353=157
rust/crates/multi/src/application/disposal.rs 103=149 175=149
rust/crates/multi/src/main.rs 24=158 100=159 300=160
rust/crates/multi/src/process.rs 95=161 165=162 166=163 175=164 212=165
rust/crates/multi/src/session.rs 392=166 403=167 407=168
rust/crates/multi/tests/cell.rs 1882=194 1978=172 2015=173 2027=174
rust/crates/node/src/multi_serving.rs 791=175 1955=64 1989=65 2024=66 2025=67 2028=68
rust/crates/server/src/multi/activation/installation.rs 175=70 176=71 177=72 178=73 185=74 204=75
rust/crates/server/src/multi/activation/operator.rs 836=76
rust/crates/server/src/multi/activation/recovery.rs 465=77 520=78 529=79 777=80 944=81 968=82 969=83 1032=84 1381=85 1416=86 1943=87 1945=88 1952=89 1964=90 2021=91 2039=92 2079=93 2085=94 2086=95 2112=96 2415=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-offline-bases

Tip `e8d1799d476d7b317f109cba64ef623e6c34804d`, merge base `94a0b93e8ac87514af7509d044c1094a29ad44c6`.

Commits ahead of main, newest first:

```text
e8d1799d47 fix(multi): resolve retained bases through activation outages
c922846baa fix(multi): require immutable application writer rosters
0a5eaba1f5 feat(multi): carry cursor custody in hosted archives
935f2a40c0 feat(multi): preserve portable pagination through lossless cutover
2c377051d1 refactor(multi): certify funded placement against the application roster
86a445b262 feat(multi): serve from certified application grants
81d0095ad7 test(ordered-index): check the Arrow replay decoder fixture
ec46b2d313 fix(recovery): drain funded reads after terminal certification
f56c9228ec refactor(placement): shard DynamoDB route and worker reservations
3134e7e1cb refactor(lineage): derive logical history from signed publications
95d14b5323 fix(recovery): order funded cutover pause and cancellation
d7dd7bfc1b perf(placement): fetch warm candidates by deployment
115275208f feat(recovery): require terminal proof before reusing a funded application name
2e29ccd149 fix(multi): withdraw funded reads when terminal close is certified
2e27e284e8 fix(multi): verify funded eligibility before a recovery ballot
c62e227e0d feat(multi): keep verified application grants live during control outages
eb62345fe2 feat(multi): order funded writer candidates in application history
8216861b3f fix(recovery): settle managed sources before sealing disposal
69f53a31c2 fix(multi): read signed bases below an unresolved accepted tail
e5ba06cdef perf(placement): project capacity per worker and failed zone
e33a28a9c3 fix(multi): serve basis reads from the quorum-published prefix
293e70a38c feat(recovery): certify the exact successor in the source close
5134924328 fix(activation): reread control state after transient contention
ad1d21c97d fix(recovery): pin the funded destination before closing the source
d4bb0f0103 fix(multi): retain a writer through directory read failures
d93ab98c5d test(multi): fund warm replicas and reconnect checkpoint replays
279f295ac6 test(recovery): verify custody settlement against signed control history
682710b623 feat(multi): carry exact query bases through lossless recovery
9894664f4f test(dst): require hosted minority and warm replica replays
996c69c73e fix(multi): reclaim capacity for terminal workers
89e7fafdb8 fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/lib.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/backup.rs`
  - `rust/crates/db/src/multi/backup/page_capture.rs`
  - `rust/crates/db/src/multi/backup/prepared_replay.rs`
  - `rust/crates/db/src/multi/backup/salvage.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/pipeline.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
  - `rust/crates/node/src/ordered_index/tree.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w3-storage (outside transferred rows)
  - `rust/crates/s3/src/versions/staging_uploads.rs`
  - `rust/crates/storage/src/read_lease.rs`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w7-erase (outside transferred rows)
  - `rust/crates/crypt/src/file.rs`
  - `rust/crates/crypt/src/lib.rs`
  - `rust/crates/crypt/src/local.rs`
  - `rust/crates/crypt/src/tokens.rs`
  - `rust/crates/crypt/src/tokens/page_keys.rs`
  - `rust/crates/storage/src/sealing/delivery.rs`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-consensus-keeper.md`
  - `dev/doc/rtdb-multi-plan.md`
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`
  - `rust/crates/store/src/lib.rs`
  - `rust/crates/store/src/page_keys.rs`
  - `rust/crates/store/src/token_keys.rs`

Matching additions:

```text
allium/rtdb-multi.allium 138=121 247=1 248=2 250=3 357=4 560=5
dev/doc/rtdb-multi-writer-driven.md 376=6 580=7
rust/crates/db/src/multi.rs 603=8
rust/crates/db/src/multi/ordered_writer.rs 41=9 42=10 44=11 45=12 51=13 52=14 86=15 108=16 110=17 118=18 122=19 125=20 196=21 199=22 204=23 207=24 208=25 215=26 216=27 217=28 219=25 237=29 299=30 300=31 303=32 304=33 339=34 348=35 349=36 361=37 362=38
rust/crates/db/src/multi/pipeline.rs 1769=39 1770=40
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5808=48 5809=49 5848=50 5850=50 5852=51 5894=52 5899=48 5900=53 5919=54 5940=48 5941=55 5942=56
rust/crates/db/src/replay.rs 735=57 757=58 759=59 760=60
rust/crates/journal-logkeeper/src/lib.rs 254=62 255=63
rust/crates/node/src/multi_serving.rs 1914=64 1948=65 1978=66 1979=67 1982=68
rust/crates/server/src/multi/activation/history.rs 209=69
rust/crates/server/src/multi/activation/installation.rs 175=70 176=71 177=72 178=73 185=74 204=75
rust/crates/server/src/multi/activation/operator.rs 839=76
rust/crates/server/src/multi/activation/recovery.rs 469=77 524=78 533=79 781=80 948=81 972=82 973=83 1036=84 1409=85 1444=86 1971=87 1973=88 1980=89 1992=90 2049=91 2067=92 2107=93 2113=94 2114=95 2140=96 2443=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-page-reap

Tip `27e079acec362af6f9640f6ead2036437fd77ac4`, merge base `b6d6af449e277371fc9fa371dbf4deb3e83bf4cb`.

Commits ahead of main, newest first:

```text
27e079acec feat(multi): reclaim expired imported pagination custody
06fc0c5481 build(journal): align the Logkeeper client and contracts
dc783e4a07 build(multi): pin qualified Logkeeper writer grants
a3850c0177 feat(flight): bound durable retries for row writes
edee002b31 fix(multi): resolve retained bases through activation outages
d18c3e19df fix(multi): keep exact routes and controller wakeups scoped
7da1137dae test(store): own the mutated replay fixture
08a2b144fa feat(multi): sustain funded writes and gateway sessions through control outages
9f3d4580c4 fix(multi): require immutable application writer rosters
e0ba4dd491 feat(multi): carry cursor custody in hosted archives
74bee4e2c3 feat(multi): preserve portable pagination through lossless cutover
da50745444 refactor(multi): certify funded placement against the application roster
f4d364e374 feat(multi): serve from certified application grants
ee7c72936d test(ordered-index): check the Arrow replay decoder fixture
a0adebfa88 fix(recovery): drain funded reads after terminal certification
d9b238a7cd refactor(placement): shard DynamoDB route and worker reservations
9f99320730 refactor(lineage): derive logical history from signed publications
5ec7065d5c fix(recovery): order funded cutover pause and cancellation
cbad335b94 perf(placement): fetch warm candidates by deployment
0b5ce3ec29 feat(recovery): require terminal proof before reusing a funded application name
8f50ebab30 fix(multi): withdraw funded reads when terminal close is certified
95c20d5cb0 fix(multi): verify funded eligibility before a recovery ballot
1d28dc7408 feat(multi): keep verified application grants live during control outages
c1950970ea feat(multi): order funded writer candidates in application history
c6d0aad2d0 fix(recovery): settle managed sources before sealing disposal
0d082aa238 fix(multi): read signed bases below an unresolved accepted tail
b57b9c8e2c perf(placement): project capacity per worker and failed zone
92f8028648 fix(multi): serve basis reads from the quorum-published prefix
06415dadce feat(recovery): certify the exact successor in the source close
a9cd2f650c fix(activation): reread control state after transient contention
e4eb0a3ddf fix(recovery): pin the funded destination before closing the source
95028b97e5 fix(multi): retain a writer through directory read failures
1d63a25652 test(multi): fund warm replicas and reconnect checkpoint replays
2918129820 test(recovery): verify custody settlement against signed control history
fff2b68030 feat(multi): carry exact query bases through lossless recovery
873c78410c test(dst): require hosted minority and warm replica replays
e841bf1ec1 fix(multi): reclaim capacity for terminal workers
deda647047 fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/lib.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/backup.rs`
  - `rust/crates/db/src/multi/backup/page_capture.rs`
  - `rust/crates/db/src/multi/backup/prepared_replay.rs`
  - `rust/crates/db/src/multi/backup/salvage.rs`
  - `rust/crates/db/src/multi/cold_sql.rs`
  - `rust/crates/db/src/multi/keeper_clock.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/pipeline.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/admin/funding.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
  - `rust/crates/multi/src/session.rs`
- eg-multi-serve
  - `rust/crates/flight-sql/src/service.rs`
  - `rust/crates/flight-sql/src/v1.rs`
  - `rust/crates/flight-sql/src/v1/error.rs`
  - `rust/crates/node/src/multi_serving.rs`
  - `rust/crates/node/src/multi_serving/ranked.rs`
  - `rust/crates/node/src/node.rs`
  - `rust/crates/node/src/ordered_index/tree.rs`
  - `rust/crates/node/src/serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w2-replication (outside transferred rows)
  - `rust/crates/simulation/src/sessions.rs`
- r-w3-storage (outside transferred rows)
  - `rust/crates/s3/src/versions/staging_uploads.rs`
  - `rust/crates/storage/src/read_lease.rs`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
  - `rust/crates/tx/src/transact.rs`
  - `rust/crates/tx/src/transact/pipeline.rs`
  - `rust/crates/tx/src/transact/retry.rs`
  - `rust/crates/tx/src/transact/tests.rs`
- r-w7-erase (outside transferred rows)
  - `rust/crates/crypt/src/file.rs`
  - `rust/crates/crypt/src/file/replicas.rs`
  - `rust/crates/crypt/src/lib.rs`
  - `rust/crates/crypt/src/local.rs`
  - `rust/crates/crypt/src/tokens.rs`
  - `rust/crates/crypt/src/tokens/page_keys.rs`
  - `rust/crates/storage/src/sealing/delivery.rs`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-consensus-keeper.md`
  - `dev/doc/rtdb-multi-plan.md`
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`
  - `rust/crates/store/src/lib.rs`
  - `rust/crates/store/src/page_keys.rs`
  - `rust/crates/store/src/token_keys.rs`

Matching additions:

```text
allium/rtdb-multi.allium 144=121 259=1 260=2 262=3 369=4 573=5
dev/doc/rtdb-multi-plan.md 1107=123 1109=124 1113=125 1115=127
dev/doc/rtdb-multi-writer-driven.md 376=6 580=7
rust/crates/db/src/multi.rs 603=8
rust/crates/db/src/multi/ordered_writer.rs 49=128 50=129 51=130 55=131 58=132 60=9 61=10 63=11 64=133 69=13 70=14 89=134 91=135 107=15 137=16 139=17 147=18 151=19 154=20 225=21 228=22 233=23 236=24 237=25 244=26 245=27 246=28 248=25 266=29 328=30 329=31 332=32 333=33 368=34 377=35 378=36 390=37 391=38
rust/crates/db/src/multi/pipeline.rs 1779=39 1780=40
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5821=48 5822=49 5861=50 5863=50 5865=51 5907=52 5912=48 5913=53 5932=54 5953=48 5954=55 5955=56
rust/crates/db/src/replay.rs 756=57 799=58 801=59 802=60
rust/crates/flight-sql/src/v1.rs 487=61
rust/crates/journal-logkeeper/src/lib.rs 254=62 255=63
rust/crates/multi/src/agent.rs 46=148 63=149 713=150 1317=151
rust/crates/multi/src/agent/funding.rs 13=152
rust/crates/multi/src/agent/warm.rs 172=153
rust/crates/multi/src/application.rs 44=154 91=149 108=149 138=155 139=156 354=157
rust/crates/multi/src/application/disposal.rs 103=149 175=149
rust/crates/multi/src/main.rs 24=158 100=159 300=160
rust/crates/multi/src/process.rs 95=161 165=162 166=163 175=164 212=165
rust/crates/multi/src/session.rs 392=166 403=167 407=168
rust/crates/multi/tests/cell.rs 1882=194 1999=172 2036=173 2048=174
rust/crates/node/src/multi_serving.rs 805=175 1967=64 2001=65 2036=66 2037=67 2040=68
rust/crates/server/src/multi/activation/history.rs 209=69
rust/crates/server/src/multi/activation/installation.rs 175=70 176=71 177=72 178=73 185=74 204=75
rust/crates/server/src/multi/activation/operator.rs 839=76
rust/crates/server/src/multi/activation/recovery.rs 469=77 524=78 533=79 781=80 948=81 972=82 973=83 1036=84 1409=85 1444=86 1971=87 1973=88 1980=89 1992=90 2049=91 2067=92 2107=93 2113=94 2114=95 2140=96 2443=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-placement-point-lookups

Tip `6f8751e44251b8bbf48a812e2efd830c8716b400`, merge base `3cca8b9d6596b7e07a073d16e91bfa27b136bf08`.

Commits ahead of main, newest first:

```text
6f8751e442 perf(placement): fetch warm candidates by deployment
91c59e72f1 fix(multi): withdraw funded reads when terminal close is certified
03fe0aecda fix(multi): verify funded eligibility before a recovery ballot
0352933345 feat(multi): keep verified application grants live during control outages
fbb172c416 feat(multi): order funded writer candidates in application history
7ffdf942d4 fix(recovery): settle managed sources before sealing disposal
cecb7d6cd1 fix(multi): read signed bases below an unresolved accepted tail
d480576013 perf(placement): project capacity per worker and failed zone
e30e9ee1f6 fix(multi): serve basis reads from the quorum-published prefix
6d4664592e feat(recovery): certify the exact successor in the source close
ac833462c2 fix(activation): reread control state after transient contention
104c9289f5 fix(recovery): pin the funded destination before closing the source
b05ef2f81c fix(multi): retain a writer through directory read failures
21eaaf0f9c test(multi): fund warm replicas and reconnect checkpoint replays
096bc5fdd9 test(recovery): verify custody settlement against signed control history
9e843efa94 feat(multi): carry exact query bases through lossless recovery
ef7a9ddeec test(dst): require hosted minority and warm replica replays
b50a9807f1 fix(multi): reclaim capacity for terminal workers
c5ba05f85c fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
- eg-multi-route
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 224=1 225=2 227=3
dev/doc/rtdb-multi-writer-driven.md 333=6 523=7
rust/crates/db/src/multi.rs 595=8
rust/crates/db/src/multi/ordered_writer.rs 47=15 54=184 57=185 65=16 67=17 75=18 79=19 82=20 153=21 156=22 161=23 164=24 165=25 172=26 173=27 174=28 176=25 194=29 256=30 258=186 263=32 264=33 308=35 309=36 321=37 322=38
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49 5833=50 5835=50 5837=51 5893=48 5894=55 5895=56
rust/crates/db/src/replay.rs 733=57 755=58 757=59 758=60
rust/crates/server/src/multi/activation/recovery.rs 413=77 468=78 712=80 1688=93 1694=94 1695=95 1721=96 2024=97
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-portable-pages

Tip `bd87a74ff8cb4a93b988bed9a55172e980f44432`, merge base `94a0b93e8ac87514af7509d044c1094a29ad44c6`.

Commits ahead of main, newest first:

```text
bd87a74ff8 feat(multi): carry cursor custody in hosted archives
2a9a25c448 feat(multi): preserve portable pagination through lossless cutover
f56c9228ec refactor(placement): shard DynamoDB route and worker reservations
3134e7e1cb refactor(lineage): derive logical history from signed publications
95d14b5323 fix(recovery): order funded cutover pause and cancellation
d7dd7bfc1b perf(placement): fetch warm candidates by deployment
115275208f feat(recovery): require terminal proof before reusing a funded application name
2e29ccd149 fix(multi): withdraw funded reads when terminal close is certified
2e27e284e8 fix(multi): verify funded eligibility before a recovery ballot
c62e227e0d feat(multi): keep verified application grants live during control outages
eb62345fe2 feat(multi): order funded writer candidates in application history
8216861b3f fix(recovery): settle managed sources before sealing disposal
69f53a31c2 fix(multi): read signed bases below an unresolved accepted tail
e5ba06cdef perf(placement): project capacity per worker and failed zone
e33a28a9c3 fix(multi): serve basis reads from the quorum-published prefix
293e70a38c feat(recovery): certify the exact successor in the source close
5134924328 fix(activation): reread control state after transient contention
ad1d21c97d fix(recovery): pin the funded destination before closing the source
d4bb0f0103 fix(multi): retain a writer through directory read failures
d93ab98c5d test(multi): fund warm replicas and reconnect checkpoint replays
279f295ac6 test(recovery): verify custody settlement against signed control history
682710b623 feat(multi): carry exact query bases through lossless recovery
9894664f4f test(dst): require hosted minority and warm replica replays
996c69c73e fix(multi): reclaim capacity for terminal workers
89e7fafdb8 fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/backup.rs`
  - `rust/crates/db/src/multi/backup/page_capture.rs`
  - `rust/crates/db/src/multi/backup/prepared_replay.rs`
  - `rust/crates/db/src/multi/backup/salvage.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w3-storage (outside transferred rows)
  - `rust/crates/s3/src/versions/staging_uploads.rs`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w7-erase (outside transferred rows)
  - `rust/crates/crypt/src/file.rs`
  - `rust/crates/crypt/src/lib.rs`
  - `rust/crates/crypt/src/local.rs`
  - `rust/crates/crypt/src/tokens.rs`
  - `rust/crates/crypt/src/tokens/page_keys.rs`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-consensus-keeper.md`
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`
  - `rust/crates/store/src/lib.rs`
  - `rust/crates/store/src/page_keys.rs`
  - `rust/crates/store/src/token_keys.rs`

Matching additions:

```text
allium/rtdb-multi.allium 242=1 243=2 245=3 549=5
dev/doc/rtdb-multi-writer-driven.md 376=6 578=7
rust/crates/db/src/multi.rs 602=8
rust/crates/db/src/multi/ordered_writer.rs 47=15 54=184 57=185 65=16 67=17 75=18 79=19 82=20 153=21 156=22 161=23 164=24 165=25 172=26 173=27 174=28 176=25 194=29 256=30 258=186 263=32 264=33 308=35 309=36 321=37 322=38
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5808=48 5809=49 5848=50 5850=50 5852=51 5908=48 5909=55 5910=56
rust/crates/db/src/replay.rs 735=57 757=58 759=59 760=60
rust/crates/server/src/multi/activation/history.rs 133=69
rust/crates/server/src/multi/activation/installation.rs 159=70 160=71 161=187 167=188 180=189
rust/crates/server/src/multi/activation/operator.rs 839=76
rust/crates/server/src/multi/activation/recovery.rs 448=77 503=78 512=79 760=80 960=84 1333=85 1368=86 1888=87 1890=88 1896=190 1898=90 1991=93 1997=94 1998=95 2024=96 2327=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-recover-alias

Tip `937bf14c3016c80a51ba82d29eed8c4fe91c607f`, merge base `b6d6af449e277371fc9fa371dbf4deb3e83bf4cb`.

Commits ahead of main, newest first:

```text
937bf14c30 feat(multi): recover an offline archive under a fresh alias
2f92038caa build(journal): align the Logkeeper client and contracts
dc783e4a07 build(multi): pin qualified Logkeeper writer grants
a3850c0177 feat(flight): bound durable retries for row writes
edee002b31 fix(multi): resolve retained bases through activation outages
d18c3e19df fix(multi): keep exact routes and controller wakeups scoped
7da1137dae test(store): own the mutated replay fixture
08a2b144fa feat(multi): sustain funded writes and gateway sessions through control outages
9f3d4580c4 fix(multi): require immutable application writer rosters
e0ba4dd491 feat(multi): carry cursor custody in hosted archives
74bee4e2c3 feat(multi): preserve portable pagination through lossless cutover
da50745444 refactor(multi): certify funded placement against the application roster
f4d364e374 feat(multi): serve from certified application grants
ee7c72936d test(ordered-index): check the Arrow replay decoder fixture
a0adebfa88 fix(recovery): drain funded reads after terminal certification
d9b238a7cd refactor(placement): shard DynamoDB route and worker reservations
9f99320730 refactor(lineage): derive logical history from signed publications
5ec7065d5c fix(recovery): order funded cutover pause and cancellation
cbad335b94 perf(placement): fetch warm candidates by deployment
0b5ce3ec29 feat(recovery): require terminal proof before reusing a funded application name
8f50ebab30 fix(multi): withdraw funded reads when terminal close is certified
95c20d5cb0 fix(multi): verify funded eligibility before a recovery ballot
1d28dc7408 feat(multi): keep verified application grants live during control outages
c1950970ea feat(multi): order funded writer candidates in application history
c6d0aad2d0 fix(recovery): settle managed sources before sealing disposal
0d082aa238 fix(multi): read signed bases below an unresolved accepted tail
b57b9c8e2c perf(placement): project capacity per worker and failed zone
92f8028648 fix(multi): serve basis reads from the quorum-published prefix
06415dadce feat(recovery): certify the exact successor in the source close
a9cd2f650c fix(activation): reread control state after transient contention
e4eb0a3ddf fix(recovery): pin the funded destination before closing the source
95028b97e5 fix(multi): retain a writer through directory read failures
1d63a25652 test(multi): fund warm replicas and reconnect checkpoint replays
2918129820 test(recovery): verify custody settlement against signed control history
fff2b68030 feat(multi): carry exact query bases through lossless recovery
873c78410c test(dst): require hosted minority and warm replica replays
e841bf1ec1 fix(multi): reclaim capacity for terminal workers
deda647047 fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/lib.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/backup.rs`
  - `rust/crates/db/src/multi/backup/page_capture.rs`
  - `rust/crates/db/src/multi/backup/prepared_replay.rs`
  - `rust/crates/db/src/multi/backup/salvage.rs`
  - `rust/crates/db/src/multi/cold_sql.rs`
  - `rust/crates/db/src/multi/keeper_clock.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/pipeline.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/admin/funding.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
  - `rust/crates/multi/src/session.rs`
- eg-multi-serve
  - `rust/crates/flight-sql/src/service.rs`
  - `rust/crates/flight-sql/src/v1.rs`
  - `rust/crates/flight-sql/src/v1/error.rs`
  - `rust/crates/node/src/multi_serving.rs`
  - `rust/crates/node/src/node.rs`
  - `rust/crates/node/src/ordered_index/tree.rs`
  - `rust/crates/node/src/serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w2-replication (outside transferred rows)
  - `rust/crates/simulation/src/sessions.rs`
- r-w3-storage (outside transferred rows)
  - `rust/crates/s3/src/versions/staging_uploads.rs`
  - `rust/crates/storage/src/read_lease.rs`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
  - `rust/crates/tx/src/transact.rs`
  - `rust/crates/tx/src/transact/pipeline.rs`
  - `rust/crates/tx/src/transact/retry.rs`
  - `rust/crates/tx/src/transact/tests.rs`
- r-w7-erase (outside transferred rows)
  - `rust/crates/crypt/src/file.rs`
  - `rust/crates/crypt/src/lib.rs`
  - `rust/crates/crypt/src/local.rs`
  - `rust/crates/crypt/src/tokens.rs`
  - `rust/crates/crypt/src/tokens/page_keys.rs`
  - `rust/crates/storage/src/sealing/delivery.rs`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-consensus-keeper.md`
  - `dev/doc/rtdb-multi-plan.md`
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`
  - `rust/crates/store/src/lib.rs`
  - `rust/crates/store/src/page_keys.rs`
  - `rust/crates/store/src/token_keys.rs`

Matching additions:

```text
allium/rtdb-multi.allium 142=121 257=1 258=2 260=3 367=4 576=5
dev/doc/rtdb-multi-plan.md 1107=123 1109=124 1113=125 1115=127
dev/doc/rtdb-multi-writer-driven.md 383=6 587=7
rust/crates/db/src/multi.rs 603=8
rust/crates/db/src/multi/ordered_writer.rs 49=128 50=129 51=130 55=131 58=132 60=9 61=10 63=11 64=133 69=13 70=14 89=134 91=135 107=15 137=16 139=17 147=18 151=19 154=20 225=21 228=22 233=23 236=24 237=25 244=26 245=27 246=28 248=25 266=29 328=30 329=31 332=32 333=33 368=34 377=35 378=36 390=37 391=38
rust/crates/db/src/multi/pipeline.rs 1779=39 1780=40
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5808=48 5809=49 5848=50 5850=50 5852=51 5894=52 5899=48 5900=53 5919=54 5940=48 5941=55 5942=56
rust/crates/db/src/replay.rs 754=57 797=58 799=59 800=60
rust/crates/flight-sql/src/v1.rs 487=61
rust/crates/journal-logkeeper/src/lib.rs 254=62 255=63
rust/crates/multi/src/agent.rs 46=148 63=149 713=150 1317=151
rust/crates/multi/src/agent/funding.rs 13=152
rust/crates/multi/src/agent/warm.rs 172=153
rust/crates/multi/src/application.rs 46=154 93=149 110=149 140=155 141=156 356=157
rust/crates/multi/src/application/disposal.rs 103=149 175=149
rust/crates/multi/src/main.rs 24=158 103=159 321=160
rust/crates/multi/src/process.rs 95=161 165=162 166=163 175=164 212=165
rust/crates/multi/src/session.rs 392=166 403=167 407=168
rust/crates/multi/tests/cell.rs 1934=169 2019=194 2136=172 2173=173 2185=174
rust/crates/node/src/multi_serving.rs 803=175 1965=64 1999=65 2034=66 2035=67 2038=68
rust/crates/server/src/multi/activation/alias_archive.rs 38=176 95=177 101=178
rust/crates/server/src/multi/activation/history.rs 209=69
rust/crates/server/src/multi/activation/installation.rs 175=70 176=71 177=72 178=73 185=74 204=75 251=182 278=183
rust/crates/server/src/multi/activation/operator.rs 839=76
rust/crates/server/src/multi/activation/recovery.rs 470=77 525=78 534=79 782=80 949=81 973=82 974=83 1037=84 1410=85 1445=86 1973=87 1975=88 1982=89 1994=90 2051=91 2069=92 2109=93 2115=94 2116=95 2142=96 2445=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-sharded-placement

Tip `bfcc4ede4c3e67129972a63def7810f3c2bbcedd`, merge base `3cca8b9d6596b7e07a073d16e91bfa27b136bf08`.

Commits ahead of main, newest first:

```text
bfcc4ede4c refactor(placement): shard DynamoDB route and worker reservations
d8ca4a0a0b fix(recovery): order funded cutover pause and cancellation
7957709c0e perf(placement): fetch warm candidates by deployment
ffbf63148c feat(recovery): require terminal proof before reusing a funded application name
91c59e72f1 fix(multi): withdraw funded reads when terminal close is certified
03fe0aecda fix(multi): verify funded eligibility before a recovery ballot
0352933345 feat(multi): keep verified application grants live during control outages
fbb172c416 feat(multi): order funded writer candidates in application history
7ffdf942d4 fix(recovery): settle managed sources before sealing disposal
cecb7d6cd1 fix(multi): read signed bases below an unresolved accepted tail
d480576013 perf(placement): project capacity per worker and failed zone
e30e9ee1f6 fix(multi): serve basis reads from the quorum-published prefix
6d4664592e feat(recovery): certify the exact successor in the source close
ac833462c2 fix(activation): reread control state after transient contention
104c9289f5 fix(recovery): pin the funded destination before closing the source
b05ef2f81c fix(multi): retain a writer through directory read failures
21eaaf0f9c test(multi): fund warm replicas and reconnect checkpoint replays
096bc5fdd9 test(recovery): verify custody settlement against signed control history
9e843efa94 feat(multi): carry exact query bases through lossless recovery
ef7a9ddeec test(dst): require hosted minority and warm replica replays
b50a9807f1 fix(multi): reclaim capacity for terminal workers
c5ba05f85c fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 230=1 231=2 233=3 537=5
dev/doc/rtdb-multi-writer-driven.md 333=6 526=7
rust/crates/db/src/multi.rs 595=8
rust/crates/db/src/multi/ordered_writer.rs 47=15 54=184 57=185 65=16 67=17 75=18 79=19 82=20 153=21 156=22 161=23 164=24 165=25 172=26 173=27 174=28 176=25 194=29 256=30 258=186 263=32 264=33 308=35 309=36 321=37 322=38
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49 5833=50 5835=50 5837=51 5893=48 5894=55 5895=56
rust/crates/db/src/replay.rs 733=57 755=58 757=59 758=60
rust/crates/server/src/multi/activation/installation.rs 159=70 160=71 161=187 167=188 180=189
rust/crates/server/src/multi/activation/operator.rs 836=76
rust/crates/server/src/multi/activation/recovery.rs 448=77 503=78 512=79 760=80 960=84 1309=85 1344=86 1864=87 1866=88 1872=190 1874=90 1965=93 1971=94 1972=95 1998=96 2301=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-stable-history

Tip `d55b10bd0b1934311b0237391632b9669edec04c`, merge base `3cca8b9d6596b7e07a073d16e91bfa27b136bf08`.

Commits ahead of main, newest first:

```text
d55b10bd0b refactor(lineage): derive logical history from signed publications
39608cab3d feat(recovery): require terminal proof before reusing a funded application name
fbb172c416 feat(multi): order funded writer candidates in application history
7ffdf942d4 fix(recovery): settle managed sources before sealing disposal
cecb7d6cd1 fix(multi): read signed bases below an unresolved accepted tail
d480576013 perf(placement): project capacity per worker and failed zone
e30e9ee1f6 fix(multi): serve basis reads from the quorum-published prefix
6d4664592e feat(recovery): certify the exact successor in the source close
ac833462c2 fix(activation): reread control state after transient contention
104c9289f5 fix(recovery): pin the funded destination before closing the source
b05ef2f81c fix(multi): retain a writer through directory read failures
21eaaf0f9c test(multi): fund warm replicas and reconnect checkpoint replays
096bc5fdd9 test(recovery): verify custody settlement against signed control history
9e843efa94 feat(multi): carry exact query bases through lossless recovery
ef7a9ddeec test(dst): require hosted minority and warm replica replays
b50a9807f1 fix(multi): reclaim capacity for terminal workers
c5ba05f85c fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 225=1 226=2
dev/doc/rtdb-multi-writer-driven.md 333=6 523=7
rust/crates/db/src/multi.rs 595=8
rust/crates/db/src/multi/ordered_writer.rs 43=16 45=17 49=18 53=19 56=20 141=23 144=24 145=25
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49
rust/crates/server/src/multi/activation/installation.rs 159=191 160=192 168=188
rust/crates/server/src/multi/activation/operator.rs 836=76
rust/crates/server/src/multi/activation/recovery.rs 439=77 494=78 503=79 751=80 951=84 1297=85 1332=86 1852=87 1854=88 1860=190 1862=90 1955=93 1961=94 1962=95 1988=96 2291=97
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

### multi-terminal-read-drain

Tip `9242b47c34f3cfbb3aecb846e1c3f36237065e23`, merge base `3cca8b9d6596b7e07a073d16e91bfa27b136bf08`.

Commits ahead of main, newest first:

```text
9242b47c34 fix(recovery): drain funded reads after terminal certification
33b9d292d2 refactor(placement): shard DynamoDB route and worker reservations
ba4152df2b refactor(lineage): derive logical history from signed publications
d8ca4a0a0b fix(recovery): order funded cutover pause and cancellation
7957709c0e perf(placement): fetch warm candidates by deployment
ffbf63148c feat(recovery): require terminal proof before reusing a funded application name
91c59e72f1 fix(multi): withdraw funded reads when terminal close is certified
03fe0aecda fix(multi): verify funded eligibility before a recovery ballot
0352933345 feat(multi): keep verified application grants live during control outages
fbb172c416 feat(multi): order funded writer candidates in application history
7ffdf942d4 fix(recovery): settle managed sources before sealing disposal
cecb7d6cd1 fix(multi): read signed bases below an unresolved accepted tail
d480576013 perf(placement): project capacity per worker and failed zone
e30e9ee1f6 fix(multi): serve basis reads from the quorum-published prefix
6d4664592e feat(recovery): certify the exact successor in the source close
ac833462c2 fix(activation): reread control state after transient contention
104c9289f5 fix(recovery): pin the funded destination before closing the source
b05ef2f81c fix(multi): retain a writer through directory read failures
21eaaf0f9c test(multi): fund warm replicas and reconnect checkpoint replays
096bc5fdd9 test(recovery): verify custody settlement against signed control history
9e843efa94 feat(multi): carry exact query bases through lossless recovery
ef7a9ddeec test(dst): require hosted minority and warm replica replays
b50a9807f1 fix(multi): reclaim capacity for terminal workers
c5ba05f85c fix(journal): verify the terminal close proof
```

Changed files outside the residual lane:

- eg-multi-holder
  - `rust/crates/db/src/journal.rs`
  - `rust/crates/db/src/multi.rs`
  - `rust/crates/db/src/multi/ordered_writer.rs`
  - `rust/crates/db/src/multi/retirement.rs`
  - `rust/crates/db/src/multi/tests.rs`
  - `rust/crates/db/src/replay.rs`
  - `rust/crates/db/src/serving_authority.rs`
  - `rust/crates/lineage/src/lib.rs`
- eg-multi-route
  - `rust/crates/multi/src/admin.rs`
  - `rust/crates/multi/src/flight_gateway.rs`
  - `rust/crates/multi/src/protected_placement.rs`
- eg-multi-serve
  - `rust/crates/node/src/multi_serving.rs`
- eg-w2-sim
  - `rust/crates/multi/tests/cell/checkpoint_oracle.rs`
- lk-w9 (outside transferred rows)
  - `rust/crates/journal-logkeeper/Cargo.toml`
  - `rust/crates/journal-logkeeper/src/history.rs`
  - `rust/crates/journal-logkeeper/src/lib.rs`
  - `rust/crates/journal-logkeeper/src/tests/history.rs`
- outside wave scope (outside transferred rows)
  - `.github/workflows/native-dst.yml`
- r-w0-infra (outside transferred rows)
  - `rust/Cargo.lock`
  - `rust/Cargo.toml`
- r-w4-temporal (outside transferred rows)
  - `dev/doc/rtdb-v1.allium`
- r-w9-retire-docs (outside transferred rows)
  - `dev/doc/rtdb-multi-writer-driven.md`
  - `rust/crates/directory/src/dynamo.rs`
  - `rust/crates/directory/src/dynamo/capacity.rs`
  - `rust/crates/directory/src/dynamo/capacity/sharded.rs`
  - `rust/crates/directory/src/lib.rs`
  - `rust/crates/directory/src/network.rs`
  - `rust/crates/directory/src/placement_capacity.rs`

Matching additions:

```text
allium/rtdb-multi.allium 231=1 232=2 234=3 539=5
dev/doc/rtdb-multi-writer-driven.md 333=6 528=7
rust/crates/db/src/multi.rs 595=8
rust/crates/db/src/multi/ordered_writer.rs 47=15 54=184 57=185 65=16 67=17 75=18 79=19 82=20 153=21 156=22 161=23 164=24 165=25 172=26 173=27 174=28 176=25 194=29 256=30 258=186 263=32 264=33 308=35 309=36 321=37 322=38
rust/crates/db/src/multi/retirement.rs 57=41
rust/crates/db/src/multi/tests.rs 241=42 266=43 276=44 280=45 281=46 292=45 293=47 5793=48 5794=49 5833=50 5835=50 5837=51 5893=48 5894=55 5895=56
rust/crates/db/src/replay.rs 733=57 755=58 757=59 758=60
rust/crates/server/src/multi/activation/installation.rs 159=70 160=71 161=187 167=188 180=189
rust/crates/server/src/multi/activation/operator.rs 836=76
rust/crates/server/src/multi/activation/recovery.rs 465=77 520=78 529=79 777=80 944=81 968=82 969=83 1032=84 1381=85 1416=86 1943=87 1945=88 1951=190 1953=90 2004=91 2022=92 2062=93 2068=94 2069=95 2095=96 2398=97
rust/crates/server/src/multi/activation/recovery/delta.rs 101=98 110=99 262=100 288=101 396=102 445=103 448=104 449=105 452=106 454=107
rust/crates/server/src/multi/activation/recovery/delta/tests.rs 46=108 48=109 51=110 53=111 75=112 84=113 85=114 86=115 87=116 93=117
rust/crates/server/src/multi/activation/retirement.rs 385=118 387=119 428=120
```

## Matching source lines

```text
0001         -- An incumbent can order an exact funded pair of grant proposers.
0002         -- When a funded incumbent's grant expires, it keeps its proposer identity while an enrolled standby acquires the next writer generation.
0003         -- An application-funded residence can renew or acquire its grant while placement and activation are unavailable.
0004         -- An ordered writer can reconcile the certified prefix and resume under its current grant.
0005         -- A funded pause disables application grant renewal, acquisition and writes until the ordered resume or terminal close.
0006 It waits out the outstanding grants and settles the accepted tail so the final check counts every admitted append.
0007 An epoch-fenced lossless cut waits for grant drain before settling the accepted tail under a new recovery ballot.
0008         if self.stream.ordered_writer_grants {
0009         let observed = self.journal.grant_admission_cut(self.stream).await.map_err(journal_error)?;
0010         let grants = observed.proof.verified_grant_history(self.journal.anchor())
0011         if grants.is_closed() { self.funding.observe_close(); }
0012         if !self.funding.admits(grants.tip(), self.journal.grant_actor()) { return Err(no_writer()); }
0013     fn admits(&self, grant: Option<WriterGrant>, actor: [u8; 32]) -> bool {
0014         !self.is_closed() && grant.is_some_and(|grant| grant.pause.is_none() && grant.roster
0015         if !self.stream.ordered_writer_grants || self.startup_only || self.handoff_fence.is_some()
0016     /// Commits the exact funded candidates under the incumbent's live writer grant.
0017         if !self.stream.ordered_writer_grants {
0018         let cut = self.owned_grant_cut(lease.epoch).await?;
0019         let result = self.stream.change_writer_grant(&cut, operation, GrantChange::SetRoster(roster))
0020             GrantOutcome::Applied(grant) if grant.roster == Some(roster) => Ok(()),
0021                     || !self.matches_writer_funding(grant, actor)
0022                     || self.cannot_consume_release(grant, actor)
0023                 if let Some(grant) = grant.filter(|grant| grant.holder == Some(actor))
0024                     if grant.roster.is_some() {
0025                         return Ok(self.defer_grant_retry());
0026                     let grant = history.verified_writer_grant(self.stream.id).await.map_err(journal_error)?;
0027                     if !self.matches_writer_funding(grant, actor) || self.cannot_consume_release(grant, actor)
0028                         || grant.is_some_and(|grant| !grant.holds(actor) && grant.expires.is_some_and(|until| self.lower() <= until))
0029             return Ok(self.defer_grant_retry());
0030     fn matches_writer_funding(&self, grant: Option<WriterGrant>, actor: [u8; 32]) -> bool {
0031         self.stream.writer_funding.as_ref().is_none_or(|funding| funding.admits(grant, actor))
0032     fn cannot_consume_release(&self, grant: Option<WriterGrant>, actor: [u8; 32]) -> bool {
0033         grant.and_then(|grant| grant.release).is_some_and(|release| {
0034     pub(super) async fn owned_grant_cut(&mut self, epoch: Epoch) -> Result<OrderedWriterCut> {
0035                     && (known.generation != epoch || !known.holds(history.grant_actor())
0036                         || !self.matches_writer_funding(Some(known), history.grant_actor()))
0037         if cut.grant().generation != epoch || !cut.grant().holds(history.grant_actor())
0038             || !self.matches_writer_funding(Some(cut.grant()), history.grant_actor())
0039         let head = if self.stream.ordered_writer_grants {
0040             let cut = self.owned_grant_cut(lease.epoch).await?.historical();
0041         let state = if journal.verified_writer_grant(stream).await.map_err(journal_error)?.is_some() {
0042     let mut writer = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
0043     let mut replica = cluster.node_on(DATABASE, stream, 2, faults.clone()).with_ordered_writer_grants();
0044 async fn assert_basis_reads_replay_published_prefix(ordered_writer_grants: bool) {
0045     if ordered_writer_grants {
0046         writer = writer.with_ordered_writer_grants();
0047         replica = replica.with_ordered_writer_grants();
0048     let mut primary = cluster.signed_node(&keepers, stream, 1).with_ordered_writer_grants();
0049     let mut standby = cluster.signed_node(&keepers, stream, 2).with_ordered_writer_grants();
0050         .with_ordered_writer_grants().with_serving_authority(activation.clone());
0051         .with_ordered_writer_grants().with_serving_authority(activation);
0052 async fn funded_writer_recovers_a_lost_reply_under_its_current_grant() {
0053     let standby = cluster.signed_node(&keepers, stream, 2).with_ordered_writer_grants();
0054     let next = pipeline.transact(put(2, 2, "same writer grant")).await.unwrap();
0055     let candidate = cluster.signed_node(&keepers, stream, 2).with_ordered_writer_grants();
0056     let replacement = cluster.signed_node(&keepers, stream, 3).with_ordered_writer_grants();
0057         if grants.is_closed() && let Some(funding) = &stream.writer_funding {
0058         if grant.holder.is_none() {
0059             self.released = (grant.generation.0 != 0).then_some(grant.generation);
0060         } else if let Some(expires) = grant.expires {
0061             || call.session.caller.principal.workload_grant().is_some()
0062     pub async fn grant_admission_cut(&self, stream: StreamId) -> Result<HistoricalPublishedCut> {
0063         self.writer.grant_admission_cut(stream).await.map(Into::into)
0064     async fn funded_public_serving_uses_application_grants_during_control_outages() {
0065                 .with_ordered_writer_grants().with_serving_authority(Arc::new(Activation(activation_offline.clone())))
0066         let cut = administrator.stabilize_writer_grant(genesis.stream_id()).await.unwrap();
0067         assert!(matches!(administrator.change_writer_grant(&cut, 20, GrantChange::Pause { order: 1 }).await.unwrap(), GrantOutcome::Applied(_)));
0068         assert!(matches!(administrator.change_writer_grant(&cut, 21, GrantChange::Resume { order: 2, pause: 20 }).await.unwrap(), GrantOutcome::Applied(_)));
0069                 || state.grants_closed || state.recovery.is_some() || state.retirement.is_some()
0070         let grant = application.verified_writer_grant(selected.stream).await.map_err(journal_error)?
0071             .filter(|grant| grant.pause.is_none() && grant.holder.is_some()
0072                 && placement.is_none_or(|placement| observed.funded_placement == Some(placement) || grant.holder == Some(placement.primary.proposer))
0073                 && grant.roster.is_some_and(|roster| roster.authority() == funding_authority && expected.is_none_or(|expected| expected == roster)))
0074                 || state.grants_closed || state.prepared_move.is_some()
0075             next.funding_order = next.funding_order.max(grant.admission_order);
0076         recovery::Status::Pending { grants_closed: true, source_fence_required: true, .. } => true,
0077         if !self.grants_closed || !pending.source_close.is_required() || !pending.standby_reserved {
0078                 && (!pending.source_close.is_required() || self.grants_closed
0079                     self.funding_authority.is_some() && self.grants_closed && cut.valid()
0080             || !state.grants_closed || !state.recovery.is_some_and(|pending| pending.source_close.is_required())
0081             let expiry = self.grant_expiry_after_closure(name).await;
0082             self.wait_for_grant_expiry(name, observed_at, expiry).await?;
0083         } else if self.observe_grant_expiry(name, observed_at, expiry).await?.is_none() {
0084         let Some((state, bytes)) = record.filter(|(state, _)| state.grants_closed) else {
0085             if !state.grants_closed || state.custody_cell() != Some(source_cell)
0086             if !state.grants_closed || pending.source_close.destination() != fenced.closed_for {
0087         let cut = worker.stabilize_writer_grant(stream).await.unwrap();
0088         assert!(matches!(worker.change_writer_grant(&cut, 1, acquire).await, Ok(GrantOutcome::Applied(_))));
0089             member: Uuid::new_v4(), residence: Uuid::new_v4(), proposer: journal.grant_actor(),
0090         assert!(matches!(worker.change_writer_grant(&cut, 2, GrantChange::SetRoster(roster)).await, Ok(GrantOutcome::Applied(_))));
0091         restarted.wait_recovery_grants_drained(NAME, operation).await.unwrap();
0092             authority_mut.record_grant_expiry = false;
0093         assert!(matches!(writer.change_grant(&cut, 1, acquire).await, Ok(GrantOutcome::Applied(_))));
0094         assert_eq!(observer.verified_writer_grant(stream).await.unwrap().unwrap().generation, epoch);
0095         writer.resume_grant(stream, epoch).await.unwrap();
0096         assert_eq!(observer.verified_writer_grant(stream).await.unwrap().unwrap().holder, None);
0097         legacy.recovery_grant_drain = None;
0098         if self.grants_closed { return Err(conflict()); }
0099         prepared.admission = Some(SourceAdmission::Checking { attempt: pause.attempt, grant_expiry: None, is_drained: false });
0100             prepared.admission = Some(SourceAdmission::Checking { attempt, grant_expiry: None, is_drained: false });
0101                 |grant| grant.admission_order == pause.order.get() && grant.pause == Some(pause.attempt.as_u128())).await?;
0102             |grant| grant.admission_order == order.get() && grant.pause.is_none()).await?;
0103     if source.verified_writer_grant(stream).await.map_err(journal_error)?.is_some_and(&accepts) {
0104     let cut = source.stabilize_writer_grant(stream).await.map_err(journal_error)?;
0105     if accepts(cut.grant()) {
0106     let outcome = source.change_writer_grant(&cut, operation, command).await.map_err(journal_error)?;
0107         && source.verified_writer_grant(stream).await.map_err(journal_error)?.is_some_and(accepts)
0108     let cut = worker.stabilize_writer_grant(stream).await.unwrap();
0109     assert!(matches!(worker.change_writer_grant(&cut, 1, acquire).await, Ok(GrantOutcome::Applied(_))));
0110     let roster = WriterRoster::new(worker.grant_actor(), standby.grant_actor(), [7; 32], admin.funding_authority()).unwrap();
0111     assert!(matches!(worker.change_writer_grant(&cut, 2, GrantChange::SetRoster(roster)).await, Ok(GrantOutcome::Applied(_))));
0112             assert_eq!(admin.verified_writer_grant(stream).await.unwrap().unwrap().pause, Some(attempt.as_u128()));
0113         let restored = admin.stabilize_writer_grant(stream).await.unwrap();
0114         assert_eq!(restored.grant().admission_order, pause_order + 1);
0115         assert_eq!(restored.grant().pause, None);
0116         let delayed = admin.change_writer_grant(&restored, attempt.as_u128(), GrantChange::Pause { order: pause_order }).await.unwrap();
0117         assert_eq!(admin.verified_writer_grant(stream).await.unwrap().unwrap().pause, None);
0118             let cut = journal.stabilize_writer_grant(stream).await.unwrap();
0119             assert!(matches!(journal.change_writer_grant(&cut, 1, renew).await, Ok(GrantOutcome::Applied(_))));
0120         assert!(journal.verified_writer_grant(stream).await.unwrap().is_none_or(|grant| grant.holder.is_none()));
0121         -- Only its funding administrator can replace the roster after the incumbent's grant has expired.
0122         -- A pinned standby retains its allocated residence through commissioning and can order the recorded roster after the incumbent grant expires.
0123 **Application-owned writer grants**
0124 Enable `--application-grants` on workers with protected placement and a warm replay allocation.
0125 Commissioning binds the exact worker residences and their capacity reservation to the certified application grant.
0126 The enrolled standby can order the initial roster after the original writer grant expires.
0127 Once armed, either residence can acquire or renew the grant from the application quorum while Directory and Activation are unavailable.
0128         let grant = self.admitted_grant().await?;
0129         if !grant.holds(self.journal.grant_actor()) { return Err(no_writer()); }
0130         Ok(grant.generation.0)
0131         self.admitted_grant().await.map(drop)
0132     async fn admitted_grant(&self) -> Result<WriterGrant> {
0133         grants.tip().filter(|grant| self.funding.admits(Some(*grant), self.journal.grant_actor())).ok_or_else(no_writer)
0134         if !self.stream.ordered_writer_grants { return None; }
0135         Some(OrderedWriterIdentity { actor: journal.grant_actor(), principal: journal.funding_authority() })
0136         if self.commissioning_proposer.is_some_and(|proposer| proposer != history.grant_actor()) {
0137                     if grant.roster.is_some() || self.commissioning_proposer.is_some() {
0138     let grant = standby.stream.history.as_ref().unwrap().verified_writer_grant(stream).await.unwrap().unwrap();
0139     assert_eq!(grant.roster, Some(roster));
0140     assert_eq!(grant.holder, Some(second));
0141                 if let Ok(Some(grant)) = application.verified_writer_grant(selected.stream).await {
0142                     if grant.roster == Some(roster) { return Ok::<(), Anomaly>(()); }
0143                     if grant.roster.is_some() { return Err(not_held()); }
0144             if recovering && let Ok(Some(grant)) = application.verified_writer_grant(selected.stream).await
0145                 && grant.roster == Some(roster)
0146                 let active = if first && grant.holder == Some(placement.primary.proposer) { Some(&primary) }
0147                     else if second && grant.holder == Some(placement.standby.proposer) { Some(&standby) } else { None };
0148     pub application_grants: bool,
0149             application_grants: false,
0150                 if agent.options.application_grants && let Ok(Ok(Some(record))) = &observed
0151         if self.options.application_grants && self.directory.committed_placement(&current.id, current.slot_generation).await?
0152         if !self.options.application_grants || self.lease.lost().is_cancelled() { return Err(not_held()); }
0153         if self.options.application_grants
0154     application_grants: bool,
0155     pub(crate) fn with_application_grants(mut self, enabled: bool) -> Self {
0156         self.application_grants = enabled;
0157         let managed = self.application_grants || self.journal.verified_writer_grant(stream).await.map_err(journal_unavailable)?.is_some();
0158        rtdb-multi node --directory DIR --storage-root PATH --cache PATH --config FILE [--control ADDR] [--advertise-host HOST] [--zone ZONE] [--writer-assignment FILE] [--engine-version VERSION] [--park-after SECONDS] [--resident-idle-after SECONDS] [--min-residency SECONDS] [--max-active N] [--placement-capacity-plan FILE | --placement-capacity FILE] [--warm-replica-bytes BYTES] [--application-grants] [--activations-per-second N] [--isolation] [--no-local-compaction] [--memory-limit BYTES] --cell-secret FILE\n\
0159                 "no-local-compaction", "memory-limit", "cell-secret", "application-grants",
0160             agent.application_grants = arguments.present("application-grants");
0161     ).await?.with_application_grants(settings.agent.application_grants);
0162     if settings.agent.application_grants && settings.agent.warm_replica_bytes.is_none() {
0163         return Err(Anomaly::incorrect("rtdb.multi/application-grants", "Application grants require dynamically funded warm replicas"));
0164     let application_grants = settings.agent.application_grants;
0165     if application_grants {
0166         let Some(grants) = &self.grants else {
0167             && let Some(deployment) = grants.parameters.get("database").or_else(|| grants.parameters.get("user"))
0168             parameters.insert(rtdb_pgwire::CAPABILITY_PARAMETER.into(), grants.secret.mint(deployment, user, grants.read_only, CAPABILITY_TTL));
0169     let capabilities = Arc::new(CellSecret::from_file(&environment.cell_secret).unwrap());
0170         if funding_fault.is_some() { command.arg("--application-grants"); }
0171             let initial = observer.verified_writer_grant(selected.stream).await.unwrap().unwrap();
0172         let before = observer.verified_writer_grant(stream).await.unwrap().unwrap();
0173         }).await.expect("the funded standby did not acquire the writer grant");
0174         let after = observer.verified_writer_grant(stream).await.unwrap().unwrap();
0175             return Err(Anomaly::new(AnomalyCategory::Unavailable, crate::NOT_HELD, "This node does not hold the current application writer grant"));
0176                 None => state.grants_closed && state.floor.is_none() && state.funding_authority.is_none()
0177             if archive.published.is_some() || !state.grants_closed || state.floor.is_some() || state.retirement.is_some() {
0178             next.grants_closed = false;
0179         !state.grants_closed && state.prepared_move.is_none() && state.recovery.is_none()
0180                     || grant.holder == Some(placement.primary.proposer)
0181                         && grant.holder == Some(placement.standby.proposer))
0182             } else if state.grants_closed {
0183             initial.grants_closed = true;
0184         let grant = cut.proof.verified_grant_history(history.anchor())
0185         if !self.matches_writer_funding(grant, history.grant_actor())
0186             !funding.is_closed() && grant.is_some_and(|grant| grant.pause.is_none() && grant.roster
0187                 && grant.roster.is_some_and(|roster| roster.authority() == funding_authority))
0188             if selected_now.stream != selected.stream || state.grants_closed || state.prepared_move.is_some()
0189                     next.funding_order = grant.admission_order;
0190         let roster = WriterRoster::new(worker.grant_actor(), standby.grant_actor(), [7; 32], admin_identity).unwrap();
0191         let funded = application.verified_writer_grant(selected.stream).await.map_err(journal_error)?
0192             .and_then(|grant| grant.roster).is_some_and(|roster| roster.authority() == funding_authority);
0193             grant.is_some_and(|grant| grant.pause.is_none() && grant.roster
0194         if directory_outage.is_some() { command.arg("--application-grants"); }
```
