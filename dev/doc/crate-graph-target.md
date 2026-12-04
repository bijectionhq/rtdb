# Target crate graph

This is the endgame shape the crate-graph migration moves toward.
The measured current state, the ranked fixes and the module-level mapping are in [crate-graph.md](crate-graph.md).
The kernel bands are IDEAL §13's eight modules; the query, serve, process and test bands surround them.

## Rules

1. A crate depends only on lower bands; `tools/crate-graph/` enforces this with a shrinking allowlist of today's inversions.
2. The pure crates (base, value, columnar, format, fold, plan, expr, query) carry no tokio, I/O or clock; effects enter through traits declared low and implemented by leaves.
3. Concrete backends (S3, GCS, Azure, filesystem, Kafka, Postgres) are leaves named only by the process crates.
4. Only `rtdb-node` and `rtdb-edge` wire parts together, and nothing depends on them; the keeper process belongs to Logkeeper.
5. Each crate has one role and a §12 name.
6. Test helpers live in testkit crates reached through dev-dependencies, never behind a production feature.
7. Each crate exposes one façade from `lib.rs`; the rest is `pub(crate)`.

## Graph

Solid arrows point from a crate to what it depends on.
Dotted arrows are leaves plugged in by the process crate, and the wire link to the keeper.
Transitive edges are omitted.

```mermaid
flowchart TB
  subgraph P["Processes · wiring only"]
    NODE["rtdb-node (bin)"]
    EDGEBIN["rtdb-edge (bin)"]
    KEEPER["keeper (Logkeeper repo)"]:::ext
  end

  subgraph W["Protocols"]
    PG["rtdb-pgwire"]
    FL["rtdb-flight"]
    AD["rtdb-adapter"]
    FFI["rtdb-ffi"]
  end
  SES["rtdb-session<br/>connections · tx model · auth"]

  subgraph K["Kernel · IDEAL §13"]
    direction TB
    EDGE["8 · edge<br/>routing · SNI splice · certs"]
    CELL["7 · cell<br/>names · routes · members · timers · lifecycle"]
    ERA["6 · erasure<br/>ledger · footprint · patch · puncture · audit"]
    WR["5 · writer<br/>admit · sequence · append · flush · compact · GC"]
    FOLD["4 · fold · pure<br/>catalog · read law · locators · rank · admit"]
    KEYS["3 · keys<br/>lineage keys · keyrings · K_S · GGM · successors"]
    STORE["2 · store<br/>objects · CAS registers · key home · KMS port"]
    LOG["1 · log<br/>segments · fence · seal · head · Checkpoint"]
  end

  subgraph Q["Query · pure"]
    QRY["rtdb-query<br/>executor + extension trait"]
    EXPR["rtdb-expr"]
    SQL["rtdb-sql"]
    XTQL["rtdb-xtql"]
    PLAN["rtdb-plan"]
    subgraph IDX["Side-index plug-ins"]
      SRCH["rtdb-search"]
      VEC["rtdb-vector"]
      SPA["rtdb-spatial"]
    end
  end

  subgraph F["Foundation · pure"]
    FMT["rtdb-format<br/>files · pages · roots · trie · L8 gate"]
    COL["rtdb-columnar"]
    VAL["rtdb-value"]
    BASE["rtdb-base<br/>ids · iid · Cut · errors · witness time"]
    OBS["rtdb-observe (traits)"]
  end

  subgraph L["Leaves · named only by processes"]
    S3["store-s3"]; GCS["store-gcs"]; AZ["store-azure"]; FS["store-fs"]
    KMSA["kms-aws"]; KMSF["kms-file"]
    KAF["source-kafka"]; PGS["source-postgres"]
    PROM["observe-prometheus"]
  end

  subgraph T["Test only"]
    TK["rtdb-testkit"]; SIM["rtdb-simulation"]; CONF["rtdb-conformance"]; E2E["rtdb-e2e"]
  end

  NODE --> PG & FL & AD & SES & CELL
  NODE -. plugs in .-> S3 & GCS & AZ & FS & KMSA & KMSF & KAF & PGS & PROM & SRCH & VEC & SPA
  EDGEBIN --> EDGE
  LOG <-. wire protocol .-> KEEPER

  PG & FL & AD & FFI --> SES
  SES --> CELL & SQL & XTQL & QRY

  EDGE --> CELL
  CELL --> ERA
  ERA --> WR
  WR --> FOLD
  FOLD --> KEYS
  KEYS --> STORE
  STORE --> LOG
  WR --> LOG & STORE
  FOLD --> FMT

  QRY --> FOLD & EXPR & PLAN
  SQL & XTQL --> PLAN
  EXPR --> COL & VAL
  SRCH & VEC & SPA -- implement ext trait --> QRY

  FMT --> COL & BASE
  PLAN --> VAL
  COL --> BASE
  VAL --> BASE
  LOG --> BASE

  S3 & GCS & AZ & FS -- ObjectStore --> STORE
  KMSA & KMSF -- Kms --> STORE
  KAF & PGS -- ExternalSource --> WR
  PROM -- Observer --> OBS

  TK -- fakes --> STORE & LOG
  SIM & CONF & E2E --> NODE & TK

  classDef ext fill:#eee,stroke:#999,stroke-dasharray:4 3;
  classDef pure fill:#eef7ee,stroke:#4a4;
  classDef kernel fill:#eef2fb,stroke:#46a;
  classDef leaf fill:#fbf3e6,stroke:#c84;
  class FOLD,QRY,EXPR,SQL,XTQL,PLAN,FMT,COL,VAL,BASE,OBS pure;
  class EDGE,CELL,ERA,WR,KEYS,STORE,LOG kernel;
  class S3,GCS,AZ,FS,KMSA,KMSF,KAF,PGS,PROM leaf;
```

## Edges that carry the design

- The writer never depends on SQL or query: the session plans DML into resolved changes, and admission reads through fold's read interface.
- Query depends on fold and never on the writer; the writer exposes its live state to readers through the same fold interface.
- Store knows nothing of erasure or reclamation: ledger state lives in fold and ledger acts in erasure.
- Keys sits above store and below fold, so fold knows which key seals a unit without holding key material.
- Search, vector and spatial implement query's extension trait and are registered by `rtdb-node`.
- Protocols reach the kernel only through the session, and the session resolves names through the cell.

## Sequencing

- Wave 1, under way: the equivalence moves of [crate-graph.md](crate-graph.md) §6 fixes 1 and 3–7 and 9, plus the upward-edge ratchet.
- Wave 2, after the joint M4 pass is green: the Multi split into cell, edge and process, Kafka Connect out of the log backend, `rtdb-db` dissolved into writer, erasure and log, and the §13 crate names.
- After M4: fixes 10–12, which are design changes — the store and format cut, where admission compiles SQL, and whether store may know page formats — then the session out of `node` and the side indexes as plug-ins.
