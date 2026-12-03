import RTDB.Reclaim.NativeCertificate

open RTDB.Reclaim (Digest)
open RTDB.Reclaim.NativeCertificate (decodeCaptures verify)

private def sha256 (bytes : ByteArray) : IO Digest :=
  IO.FS.withTempFile fun handle path => do
    handle.write bytes
    handle.flush
    let child ← IO.Process.spawn {
      cmd := "openssl"
      args := #["dgst", "-sha256", "-binary", path.toString]
      stdin := .null
      stdout := .piped
      stderr := .inherit
    }
    let answer ← child.stdout.readBinToEnd
    let status ← child.wait
    if width : answer.size = 32 then
      if status = 0 then pure ⟨answer.data, width⟩
      else throw (IO.userError s!"openssl SHA-256 exited with code {status}")
    else
      throw (IO.userError s!"invalid SHA-256 output ({answer.size} bytes, status {status})")

def main (paths : List String) : IO UInt32 := do
  if paths.isEmpty then
    IO.eprintln "usage: lake env lean --run ../../rust/crates/reclaim/qualification/CertificateMain.lean TRACE.jsonl [TRACE.jsonl ...]"
    return 2
  let captures ← paths.mapM (fun (path : String) => IO.FS.readFile path)
  let outcome ← match decodeCaptures captures with
    | .error problem => pure (.error problem)
    | .ok [] => pure (.error "no certificate, read, or quorum observations")
    | .ok observations => do
      let verified ← verify observations sha256
      pure (verified.map fun answers => (observations.length, answers))
  match outcome with
  | .error problem =>
      IO.eprintln problem
      pure 1
  | .ok (observations, answers) =>
      IO.println s!"Checked {observations} observations (certified answers {answers})"
      pure 0
