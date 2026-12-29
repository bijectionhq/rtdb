import Lake
open Lake DSL

package rtdb where
  leanOptions := #[⟨`warningAsError, true⟩]
  -- Every checkout of a machine shares its builds. The oleans are linked into
  -- .lake/build, where the audits read them.
  enableArtifactCache := true
  restoreAllArtifacts := true

require datum from git "https://github.com/bijectionhq/datum.git" @
  "a58cd60a9528a352156ae52ee5a255d1a18782de" / "verification/lean"

require logkeeper from git "https://github.com/bijectionhq/logkeeper" @
  "cae11d0a9ddf388de114b97bb4601950370e0915" / "verification/lean"

@[default_target]
lean_lib RTDB

lean_lib RTDB.Writer where
  globs := #[
    .one `RTDB.Writer.Controls,
    .one `RTDB.Writer.Handoff,
    .one `RTDB.Writer.Outcome,
    .one `RTDB.Writer.Policy,
  ]

lean_lib RTDB.Serve where
  globs := #[.one `RTDB.Serve.Lease, .one `RTDB.Serve.Placement]

lean_lib RTDB.Liveness where
  globs := #[.one `RTDB.Liveness.Default]

lean_lib RTDB.Core where
  globs := #[
    .one `RTDB.Core.History,
    .one `RTDB.Core.ChangePosting,
    .one `RTDB.Core.Fold,
    .one `RTDB.Core.Control,
    .one `RTDB.Core.Resolve,
    .one `RTDB.Core.Values,
    .one `RTDB.Core.Controls,
    .one `RTDB.Core.PinSettlement,
  ]

lean_lib RTDB.Recovery where
  globs := #[
    .one `RTDB.Recovery.CheckpointReadback,
    .one `RTDB.Recovery.Controls,
    .one `RTDB.Recovery.Cover,
    .one `RTDB.Recovery.Framing,
    .one `RTDB.Recovery.Image,
    .one `RTDB.Recovery.Install,
    .one `RTDB.Recovery.ProtoRecord,
    .one `RTDB.Recovery.ReclaimedReceipts,
    .one `RTDB.Recovery.Select,
    .one `RTDB.Recovery.StoredRecords,
    .one `RTDB.Recovery.Successor,
    .one `RTDB.Recovery.Tail,
    .one `RTDB.Recovery.Trace,
    .one `RTDB.Recovery.TraceLegacy,
  ]

lean_exe «rtdb-tracecheck» where
  root := `RTDB.Recovery.TraceMain

lean_lib RTDB.Erase

lean_lib RTDB.Query where
  globs := #[.one `RTDB.Query.All]

lean_exe «rtdb-oracle» where
  srcDir := "oracle"
  root := `Main

lean_lib RTDB.Repr where

  globs := #[.one `RTDB.Repr.All]
