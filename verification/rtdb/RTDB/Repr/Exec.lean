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

theorem observe_sound (state : TableCat) (position : Pos) (outcome : Outcome) :
    let observation := observe state position outcome
    observation.position = position ∧ observation.outcome = outcome ∧
      observation.live.Perm state.liveNames ∧
      (∀ name cut, (name, cut) ∈ observation.removed ↔
        ∃ life ∈ state.life, life.file.name = name ∧ life.removed = some cut) ∧
      observation.flushed = state.flushed ∧ observation.floor = state.floor ∧
      observation.retired = state.retired := by
  refine ⟨rfl, rfl, List.mergeSort_perm _ _, ?_, rfl, rfl, rfl⟩
  intro name cut
  simp only [observe, List.mem_mergeSort, List.mem_filterMap]
  constructor
  · rintro ⟨life, member, selected⟩
    cases removed : life.removed with
    | none => simp [removed] at selected
    | some through =>
      have fields : life.file.name = name ∧ through = cut := by
        simpa [removed] using selected
      exact ⟨life, member, fields.1, removed.trans (congrArg some fields.2)⟩
  · rintro ⟨life, member, named, removed⟩
    exact ⟨life, member, by simp [named, removed]⟩

def run (start : TableCat) : List (Pos × Record) → TableCat × List Observation
  | [] => (start, [])
  | (position, record) :: rest =>
    let (next, outcome) := step start position record
    let (finish, tail) := run next rest
    (finish, observe next position outcome :: tail)

theorem run_fn_sound (start : TableCat) (history : List (Pos × Record)) :
    let result := run start history
    result.1 = foldCatalog start history ∧
      result.2.map Observation.position = history.map Prod.fst := by
  induction history generalizing start with
  | nil => exact ⟨rfl, rfl⟩
  | cons entry rest ih =>
    rcases entry with ⟨position, record⟩
    obtain ⟨finish, trace⟩ := ih (step start position record).1
    constructor
    · simpa [run, foldCatalog] using finish
    · simpa [run, observe] using congrArg (List.cons position) trace

private def file (name first last : Nat) : File := ⟨name, name, name + 100, first, last, true⟩

private theorem file_sound (name first last : Nat) :
    let result := file name first last
    result.name = name ∧ result.first = first ∧ result.last = last ∧ result.hasRows = true ∧
      result.digest = name ∧ result.descriptor = result.digest + 100 :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

private def compaction (base : Pos) (inputs : List Name) (outputs : List File) : Publication :=
  ⟨base, inputs, none, outputs, none, none⟩

private theorem compaction_sound (base : Pos) (inputs : List Name) (outputs : List File) :
    let result := compaction base inputs outputs
    result.base = base ∧ result.inputs = inputs ∧ result.outputs = outputs ∧ result.tail = none ∧
      result.dropMarkersBelow = none ∧ result.absorbsErase = none :=
  ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩

private def eraseRewrite (seed : Nat) : Publication :=
  let first := 1 + seed * 8
  { compaction 5 [first + 1, first + 2] [file (first + 3) 3 3] with absorbsErase := some 8 }

private theorem eraseRewrite_sound (seed : Nat) :
    let rewrite := eraseRewrite seed
    rewrite.base = 5 ∧ rewrite.absorbsErase = some 8 ∧
      rewrite.inputs.length = 2 ∧ rewrite.inputs.Nodup ∧
      ∃ output, rewrite.outputs = [output] ∧ output.name ∉ rewrite.inputs ∧
        output.first = 3 ∧ output.last = 3 := by
  refine ⟨rfl, rfl, rfl, ?_, file (1 + seed * 8 + 3) 3 3, rfl, ?_, rfl, rfl⟩
  · simp [eraseRewrite, compaction]
  · simp [eraseRewrite, compaction, file]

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
  let rewrite := eraseRewrite seed
  let prune := { compaction 13 [merged] [] with dropMarkersBelow := some (if seed % 2 = 0 then 3 else 4) }
  [ (4, .publication flush), (5, .publication merge), (6, .publication merge),
    (7, .publication conflictingRetry),
    (8, .noteErase), (9, .publication (compaction 4 [second] [file merged 2 3])),
    (10, .publication { rewrite with absorbsErase := some 7 }),
    (11, .publication rewrite), (12, .noteFloor 3),
    (13, .publication { compaction 11 [] [file (first + 4) 1 1] with tail := some ⟨1, 3⟩ }),
    (14, .publication prune), (15, .publication prune) ]

theorem catalogScenario_sound (seed : Nat) :
    (catalogScenario seed).map Prod.fst = List.range' 4 12 := rfl

def catalogObservations (seed : Nat) : List Observation :=
  let prior := run {} (catalogScenario seed)
  let installed := retire prior.1 16
  let late := step installed 17 (.publication (eraseRewrite seed))
  prior.2 ++ [observe installed 16 .applied, observe late.1 17 late.2, observe (retire late.1 18) 18 .applied]

theorem catalogObservations_sound (seed : Nat) :
    (catalogObservations seed).map Observation.position = List.range' 4 15 := by
  have observed := (run_fn_sound {} (catalogScenario seed)).2
  rw [catalogScenario_sound] at observed
  simp only [catalogObservations, List.map_append, observed] <;> rfl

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
    | .taintedInput name position => s!"taintedInput={name},{position}"
    | .markerAboveFloor => "markerAboveFloor"
    | .incompleteBelow name => s!"incompleteBelow={name}"
    | .removedLive name => s!"removedLive={name}"
    | .floorBeyondCut requested position => s!"floorBeyondCut={requested},{position}"

private theorem outcomeText_sound (outcome : Outcome) :
    (outcomeText outcome).toList.head? = some 'a' ↔
      outcome = .applied ∨ outcome = .alreadyApplied := by
  cases outcome with
  | applied | alreadyApplied => decide
  | refused cause =>
    have text (value : String) : toString value = value := rfl
    cases cause <;> first
      | decide
      | simp [outcomeText, String.toList_append, text]

private def renderObservation (seed : Nat) (obs : Observation) : String :=
  let names := String.intercalate "," (obs.live.map toString)
  let lifetimes := String.intercalate "," (obs.removed.map fun (name, cut) => s!"{name}@{cut}")
  let retired := obs.retired.elim "-" toString
  String.intercalate "\t" [toString seed, toString obs.position, outcomeText obs.outcome, names,
    lifetimes, toString obs.flushed, toString obs.floor, retired]

private theorem renderObservation_sound (seed : Nat) (obs : Observation) :
    ∃ payload : List String, payload.length = 6 ∧ payload.head? = some (outcomeText obs.outcome) ∧
      renderObservation seed obs = String.intercalate "\t" (toString seed :: toString obs.position :: payload) := by
  let payload : List String := [outcomeText obs.outcome, String.intercalate "," (obs.live.map toString),
    String.intercalate "," (obs.removed.map fun (name, cut) => s!"{name}@{cut}"),
    toString obs.flushed, toString obs.floor, obs.retired.elim "-" toString]
  refine ⟨payload, rfl, rfl, ?_⟩
  simp only [renderObservation, payload]

def catalogFixture (seeds : Nat := 8) : String :=
  (String.intercalate "\n" <| (List.range seeds).flatMap fun seed =>
    (catalogObservations seed).map (renderObservation seed)) ++ "\n"

theorem catalogFixture_sound (seeds : Nat) :
    ∃ lines : List String, lines.length = seeds * 15 ∧
      (∀ line ∈ lines, ∃ seed < seeds, ∃ observed ∈ catalogObservations seed,
        line = renderObservation seed observed) ∧
      catalogFixture seeds = String.intercalate "\n" lines ++ "\n" := by
  let lines := (List.range seeds).flatMap fun seed =>
    (catalogObservations seed).map (renderObservation seed)
  have traceSize (seed : Nat) : (catalogObservations seed).length = 15 := by
    have trace := congrArg List.length (catalogObservations_sound seed)
    simpa only [List.length_map, List.length_range'] using trace
  have count (indices : List Nat) :
      (indices.flatMap fun seed => (catalogObservations seed).map
        (renderObservation seed)).length = indices.length * 15 := by
    induction indices with
    | nil => rfl
    | cons seed rest ih =>
      simp [List.flatMap_cons, traceSize, ih, Nat.succ_mul, Nat.add_comm]
  refine ⟨lines, ?_, ?_, rfl⟩
  · simpa only [lines, List.length_range] using count (List.range seeds)
  · intro line member
    obtain ⟨seed, inside, row⟩ := List.mem_flatMap.mp member
    obtain ⟨observed, onTrace, rfl⟩ := List.mem_map.mp row
    exact ⟨seed, List.mem_range.mp inside, observed, onTrace, rfl⟩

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

#print axioms observe_sound
#print axioms run_fn_sound
#print axioms catalogFixture_sound

end RTDB.Repr.Exec
