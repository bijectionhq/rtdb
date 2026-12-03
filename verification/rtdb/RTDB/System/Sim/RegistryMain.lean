import RTDB.System.Sim.Registry

open RTDB.System.Sim

def main (args : List String) : IO Unit := do
  match args with
  | [] => IO.print registryMarkdown
  | ["targets", phase] =>
    let readiness ← match phase with
      | "phase1a-red" => pure Readiness.red
      | "phase1a" => pure Readiness.legacy
      | "phase1b" => pure Readiness.next
      | _ => throw (IO.userError s!"unknown campaign phase {phase}")
    IO.print (planningTargets ⟨readiness, []⟩)
  | _ => throw (IO.userError "expected either no arguments or targets and a campaign phase")
