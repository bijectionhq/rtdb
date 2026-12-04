# Bounded writer: the design in one picture

The endgame storage engine for RTDB Multi and default mode, as built by the EG-W3 cutover.
The contract with exact signatures is [bounded-writer-cutover.md](bounded-writer-cutover.md).

The writer does only serial work: admit, assign time, resolve, append.
Flush cuts turn the log tail into immutable files and a paged Merkle catalog.
Opening a database reads one catalog root plus a log tail of at most `U` bytes, so neither memory nor wake time grows with database size.

Red-bordered nodes are the write path, blue nodes live on object storage, and amber nodes are log records.
Dashed edges are asynchronous or periodic.

```mermaid
flowchart LR
  %% ---------- clients and routing ----------
  C([Clients<br/>pgwire / Flight SQL]) --> R[Router<br/>route item + hint table]
  R -->|writes| ADM
  R -->|reads at a cut| RD

  %% ---------- writer: serial work only ----------
  subgraph H["Writer: one writer per database (writer epoch fenced by the log epoch)"]
    direction LR
    ADM{"admit_bytes<br/>unpublished + batch ≤ U<br/>max_l0 &lt; l0_files_per_table"}
    ADM -->|"refuse Overloaded<br/>no effect"| X([Busy: UnpublishedBytes /<br/>CompactionBacklog])
    ADM -->|Admission reserves bytes| T[Assign time t]
    T --> K["read_keys(request)<br/>Point · Range · Count · Receipt · BatchTime"]
    K --> P["prefetch → ReadSet<br/>live → L0 → one Current file per level"]
    P --> RS{"TransactState::resolve<br/>(sync, deterministic)"}
    RS -->|"NeedReads(keys)"| P
    RS -->|"Decided(StagedWrite)"| AP[Append Batch]
    LIVE[("LiveIndex<br/>rows above flushed<br/>batch_times · last_writes")]
    META[("FoldMeta<br/>custody · store-writer · holds<br/>typed budgets")]
    HEAD["HeadState<br/>snapshot + catalog + meta"]
    LIVE --- HEAD
    META --- HEAD
    CAT[("BoundedCatalog<br/>top page + PageCache<br/>TableCat: live, life, flushed,<br/>last_write, last_erase")]
    CAT --- HEAD
  end

  %% ---------- the log ----------
  subgraph LOG["Log: Logkeeper virtual log (3 voters, seal-and-extend)"]
    direction TB
    B1[["Batch @p"]]
    PUB[["Publish{tail=(flushed,hi], outputs} per table"]]
    ANN[["RootPublish{through=hi, root, σ_cat, t_through}"]]
    REM[["Removed{names}"]]
  end
  AP --> B1
  B1 -->|"read-back: apply"| LIVE
  B1 -->|"apply metadata effects"| META
  B1 -->|"batch touch: last_write"| CAT

  %% ---------- flush cut ----------
  subgraph FC["Flush cut (policy: bytes ≥ U/2, age, park, fork)"]
    direction TB
    FZ["freeze(hi)"] --> L0W["write L0 files = rows of (flushed, hi]<br/>+ rtdb$batches rows"]
    L0W --> PD["write changed catalog pages only"]
  end
  LIVE -.->|policy| FZ
  L0W -->|"one per table"| PUB
  PD --> ANN
  PUB -->|"Applied: absorb(hi)"| LIVE
  PUB -->|"decide / step"| CAT
  ANN -->|"image_complete:<br/>last_write ≤ flushed ≤ through"| CAT
  ANN -.->|"trim through previous RootPublish (K=2)"| LOG

  %% ---------- object storage ----------
  subgraph OS["Object storage: create-only, fresh names"]
    direction TB
    F0[("L0 trie files<br/>pages + iid_filter")]
    FN[("L1+ Current / Historical files")]
    PG[("Catalog pages<br/>Merkle tree, σ_cat = top digest")]
    ST[("rtdb$batches · rtdb$receipts")]
  end
  L0W --> F0
  L0W --> ST
  PD --> PG
  P -.->|"point / range scan"| F0
  P -.-> FN
  P -.-> ST

  %% ---------- workers ----------
  subgraph W["Workers (any node)"]
    direction TB
    CP["Compaction job<br/>L0 → L1 → …"]
    GC["GC: reachability + grants"]
  end
  CAT -.->|"available jobs"| CP
  CP -->|reads| F0
  CP -->|writes| FN
  CP -->|"submit"| PUB
  GC -->|"delete after grant"| OS
  GC --> REM
  REM -->|"life := life minus names"| CAT

  %% ---------- readers ----------
  subgraph RD["Readers (any node)"]
    direction TB
    HQ["Head: live index + current catalog"]
    OQ["Old cut c: catalog pages + time cap t_c<br/>+ log slices (through, c]"]
    PL["π_L label filter at scan time<br/>projected basis from rtdb$batches"]
    CF["Change feed: files below trim floor,<br/>log above it"]
  end
  HEAD --> HQ
  PG -.-> OQ
  FN -.-> OQ
  ST -.-> PL
  LOG -.-> CF

  %% ---------- open / wake / park ----------
  subgraph LC["Lifecycle"]
    direction TB
    OPEN["open_from_root / wake:<br/>newest RootPublish ≤ head<br/>→ install(root) → replay ≤ U bytes"]
    PARK["park: flush until image_complete<br/>→ second RootPublish → trim"]
  end
  ANN -.-> OPEN
  PG -.-> OPEN
  OPEN --> HEAD
  PARK --> FZ

  classDef write stroke:#c1121f,stroke-width:2px
  classDef store fill:#0b4f8a,color:#fff,stroke:#0b4f8a
  classDef log fill:#8a6d00,color:#fff,stroke:#8a6d00
  class ADM,T,K,P,RS,AP write
  class F0,FN,PG,ST store
  class B1,PUB,ANN,REM log
```

## What bounds writer memory

| Writer state | Bound |
| --- | --- |
| Live index and replay tail | `U` unpublished bytes |
| Prefetched read set | reserved from `U` at admission |
| In-flight pipeline | batch size × pipeline depth |
| Catalog top page and leaf cache | the database's share of node `cache_bytes` |
| Level-0 files per table | `l0_files_per_table` |
| Batch times, receipts | none in memory: `rtdb$batches`, `rtdb$receipts` |

## What the cutover deletes

| Deleted | Replaced by |
| --- | --- |
| `BranchIndex` and in-database branches | the live index plus files; forks move to EG-W4 |
| `RunPack::build`, `LOG_CHECKPOINT_RECORDS` | flush cuts |
| `hydrate_cold_sql` and the cold SQL writer | open from the root plus the tail |
| `branch_snapshot`, `SnapshotCache` | scans at a cut |
| `BlockBoundary`, `BlockUploaded`, `TriesAdded` | `Publish`, `RootPublish`, `Removed` |
