import RTDB.Repr.Catalog

namespace RTDB.Repr.Exec

open RTDB.Repr.Catalog

structure Observation where
  position : Pos
  outcome : Outcome
  live : List Name
  removed : List (Name × Pos)
  flushed : Pos
  floor : Pos
  retired : Option Pos
  deriving DecidableEq, Repr

def observe (state : TableCat) (position : Pos) (outcome : Outcome) : Observation :=
  { position
    outcome
    live := state.liveNames.mergeSort
    removed := (state.life.filterMap fun entry => entry.removed.map fun cut => (entry.file.name, cut))
      |>.mergeSort (fun left right => left.1 ≤ right.1)
    flushed := state.flushed
    floor := state.floor
    retired := state.retired }

def run (start : TableCat) : List (Pos × Record) → TableCat × List Observation
  | [] => (start, [])
  | (position, record) :: rest =>
    let (next, outcome) := step start position record
    let (finish, tail) := run next rest
    (finish, observe next position outcome :: tail)

theorem run_finishes_at_catalog_fold (start : TableCat) (history : List (Pos × Record)) :
    (run start history).1 = foldCatalog start history := by
  induction history generalizing start with
  | nil => rfl
  | cons entry rest ih =>
    rcases entry with ⟨position, record⟩
    simp [run, foldCatalog, ih, List.foldl_cons]

private def file (name first last : Nat) : File := ⟨name, name, name + 100, first, last, true⟩

private def compaction (base : Pos) (inputs : List Name) (outputs : List File) : Publication :=
  ⟨base, inputs, none, outputs, none, none⟩

def catalogScenario (seed : Nat) : List (Pos × Record) :=
  let first := 1 + seed * 8
  let second := first + 1
  let compacted := first + 2
  let merged := first + 3
  let flush : Publication :=
    ⟨0, [], some ⟨0, 3⟩, [file first 1 1, file second 2 3], none, none⟩
  let output := file compacted 1 1
  let merge := compaction 4 [first] [output]
  let conflictingRetry := compaction 4 [first] [{ output with descriptor := output.descriptor + 1 }]
  let eraseRewrite := { compaction 5 [second, compacted] [file merged 3 3] with absorbsErase := some 8 }
  let prune := { compaction 13 [merged] [] with dropMarkersBelow := some (if seed % 2 = 0 then 3 else 4) }
  [ (4, .publication flush), (5, .publication merge), (6, .publication merge),
    (7, .publication conflictingRetry),
    (8, .noteErase), (9, .publication (compaction 4 [second] [file merged 2 3])),
    (10, .publication { eraseRewrite with absorbsErase := some 7 }),
    (11, .publication eraseRewrite), (12, .noteFloor 3),
    (13, .publication { compaction 11 [] [file (first + 4) 1 1] with tail := some ⟨1, 3⟩ }),
    (14, .publication prune), (15, .publication prune), (16, .retireTable),
    (17, .publication eraseRewrite), (18, .retireTable) ]

private def outcomeText : Outcome → String
  | .applied => "applied"
  | .alreadyApplied => "alreadyApplied"
  | .refused cause => match cause with
    | .tableRetired => "tableRetired"
    | .empty => "empty"
    | .inputNotLive name => s!"inputNotLive={name}"
    | .outputNotFresh name => s!"outputNotFresh={name}"
    | .tailMismatch => "tailMismatch"
    | .baseNotBeforePublication => "baseNotBeforePublication"
    | .erasedSincePlan position => s!"erasedSincePlan={position}"
    | .invalidErasureWitness position => s!"invalidErasureWitness={position}"
    | .markerAboveFloor => "markerAboveFloor"
    | .incompleteBelow name => s!"incompleteBelow={name}"

private def renderObservation (seed : Nat) (obs : Observation) : String :=
  let names := String.intercalate "," (obs.live.map toString)
  let lifetimes := String.intercalate "," (obs.removed.map fun (name, cut) => s!"{name}@{cut}")
  let retired := obs.retired.elim "-" toString
  String.intercalate "\t" [toString seed, toString obs.position, outcomeText obs.outcome, names,
    lifetimes, toString obs.flushed, toString obs.floor, retired]

def catalogFixture (seeds : Nat := 8) : String :=
  (String.intercalate "\n" <| (List.range seeds).flatMap fun seed =>
    ((run {} (catalogScenario seed)).2).map (renderObservation seed)) ++ "\n"

def emitFixture (defaultSeeds : Nat) (render : Nat → String) (args : List String) : IO UInt32 := do
  let seeds := match args with
    | [] => some defaultSeeds
    | ["--seeds", count] => count.toNat?
    | _ => none
  match seeds with
  | some (seeds + 1) =>
    IO.print (render (seeds + 1))
    pure 0
  | _ =>
    IO.eprintln "Expected --seeds with a positive count"
    pure 2

#print axioms run_finishes_at_catalog_fold

end RTDB.Repr.Exec
