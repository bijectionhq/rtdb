import Lake
open Lake DSL

package rtdb where
  leanOptions := #[⟨`warningAsError, true⟩]

@[default_target]
lean_lib RTDB

lean_lib RTDB.Core where
  globs := #[
    .one `RTDB.Core.History,
    .one `RTDB.Core.Fold,
    .one `RTDB.Core.Control,
    .one `RTDB.Core.Resolve,
    .one `RTDB.Core.Values,
    .one `RTDB.Core.Controls,
  ]
