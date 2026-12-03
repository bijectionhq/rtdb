import RTDB.System.Sim.Closure

set_option autoImplicit false

namespace RTDB.System.Sim

structure FaultTarget where
  kind : String
  name : String
  deriving DecidableEq, Repr

structure FaultInstance where
  id : Nat
  cls : FaultClass
  target : FaultTarget
  deriving DecidableEq, Repr

inductive FaultEvent where
  | phase (marker : Nat) (phase : Phase)
  | armed (fault : FaultInstance)
  | fired (fault : FaultInstance)
  | healed (fault : FaultInstance)

private inductive FaultState where
  | armed (marker : Nat)
  | fired (marker : Nat) (phase : Phase)
  | healed

private structure Tracking where
  fault : FaultInstance
  state : FaultState

private structure Scan where
  phase : Option (Nat × Phase)
  instances : List Tracking
  fired : List Cell
  pairs : List FaultPair

structure FaultCoverage where
  fired : List Cell
  pairs : List FaultPair
  deriving DecidableEq, Repr

private def Scan.record (scan : Scan) (fault : FaultInstance) (state : FaultState) : Scan :=
  { scan with instances := ⟨fault, state⟩ ::
      scan.instances.filter (fun entry => entry.fault.id != fault.id) }

private def Scan.step (scan : Scan) : FaultEvent → Option Scan
  | .phase marker phase =>
      some { scan with phase := some (marker, phase) }
  | .armed fault => do
      let (marker, _) ← scan.phase
      if scan.instances.any (fun entry => entry.fault.id == fault.id) then
        none
      else
        some (scan.record fault (.armed marker))
  | .fired fault => do
      let entry ← scan.instances.find? (fun entry => entry.fault == fault)
      let .armed armedMarker := entry.state | none
      let (marker, phase) ← scan.phase
      guard (marker == armedMarker)
      let nowFired := scan.record fault (.fired marker phase)
      let newPairs := scan.instances.filterMap fun other =>
        match other.state with
        | .fired otherMarker otherPhase =>
          if otherMarker == marker && otherPhase == phase &&
              other.fault.cls != fault.cls then
            some ⟨phase, other.fault.cls, fault.cls⟩
          else none
        | _ => none
      some { nowFired with
        fired := (fault.cls, phase) :: scan.fired
        pairs := newPairs ++ scan.pairs }
  | .healed fault => do
      let entry ← scan.instances.find? (fun entry => entry.fault == fault)
      let .fired _ _ := entry.state | none
      some (scan.record fault .healed)

def faultCoverage (events : List FaultEvent) : Option FaultCoverage := do
  let scan ← events.foldlM Scan.step ⟨none, [], [], []⟩
  let pending := scan.instances.any fun entry =>
    match entry.state with
    | .fired _ _ => true
    | _ => false
  if pending then
    none
  else
    some ⟨scan.fired, scan.pairs⟩

private def netFault : FaultInstance := ⟨1, .net, ⟨"link", "node-0/keeper-1"⟩⟩
private def routeFault : FaultInstance := ⟨2, .route, ⟨"store", "route-0"⟩⟩

theorem unhealed_fault_rejected :
    faultCoverage [.phase 1 .takeover, .armed netFault, .fired netFault] = none := by decide

example :
    faultCoverage [.phase 1 .takeover, .armed netFault, .armed routeFault, .fired netFault,
        .fired routeFault, .healed netFault, .healed routeFault] =
      some ⟨[(.route, .takeover), (.net, .takeover)], [⟨.takeover, .net, .route⟩]⟩ := by decide

example :
    faultCoverage [.phase 1 .takeover, .armed netFault, .phase 2 .takeover,
        .fired netFault, .healed netFault] = none := by decide

example :
    faultCoverage [.phase 1 .takeover, .armed netFault, .fired netFault, .phase 2 .takeover,
        .armed routeFault, .fired routeFault, .healed netFault, .healed routeFault] =
      some ⟨[(.route, .takeover), (.net, .takeover)], []⟩ := by decide

end RTDB.System.Sim
