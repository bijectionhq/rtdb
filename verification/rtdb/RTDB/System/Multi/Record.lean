import RTDB.System.Multi.Logkeeper

set_option autoImplicit false

namespace RTDB.System.Multi.Record

open RTDB.Core.Resolve

/- One table's material projection. C is the catalog owner's instruction.
   A control can affect both redaction and material state, but it never
   carries a transaction. Noop includes a Beacon with no owner section. -/
inductive Control (C : Type) where
  | noop
  | material (command : C)
  | floor (effective : Core.Time)
  | erase (unit : Core.Digest) (command : C)
  | restore (after through : Nat)
  deriving DecidableEq

inductive Body (A C : Type) where
  | tx (tx : Retained.Tx A)
  | control (c : Control C)
  deriving DecidableEq

/-- Faithful opening of the authenticated owner sections, including the
    request commitment, receipt, units and original sample. Core.Batch
    contains the ordered application ops, excluding internal housekeeping.
    An unsupported section combination or failed opening returns none. -/
structure Codec (V A C : Type) where
  decode : Nat → Core.Framed V → Option (Body A C)

/-- Historical only. The resolver returns its selected operations along
    with the decision. An answer alone need not determine those operations. -/
structure Input (V A : Type) where
  turn : Retained.Turn A
  selected : List (Core.Op V)
  /-- Global guard position, including intervening controls. -/
  globalThrough : Nat

structure Producer (V A : Type) where
  birth : Nat × Core.Time
  input : Nat → Option (Input V A)

inductive Item (V A C : Type) where
  | tx (tx : Retained.Tx A) (ops : List (Core.Op V))
  | control (version : Nat) (c : Control C)
  deriving DecidableEq

variable {V A C : Type}

def Producer.orders (p : Producer V A) : Retained.Orders A :=
  fun v => (p.input v).map Input.turn

def Item.events : Item V A C → List (Retained.Event A)
  | .tx tx _ => [.tx tx]
  | .control _ (.floor t) => [.floor t]
  | .control _ (.erase unit _) => [.erase unit]
  | .control _ (.restore cap last) => [.restore cap last]
  | .control _ .noop | .control _ (.material _) => []

def Item.version : Item V A C → Nat
  | .tx tx _ => tx.pos
  | .control v _ => v

def Item.command : Item V A C → Option C
  | .control _ (.material c) | .control _ (.erase _ c) => some c
  | .tx .. | .control _ .noop | .control _ (.floor _) | .control _ (.restore ..) => none

def application (d : Retained.Decision A) (ops : List (Core.Op V)) : Bool :=
  match d with
  | .applied _ => true
  | .refused _ | .sourcesRetired => ops.isEmpty

/-- An empty *keyed* application still records a decision. A recorded
    refusal cannot install an application arm. A control consumes the
    physical slot without manufacturing a turn. -/
def Codec.interpret (codec : Codec V A C) (v : Nat) (f : Core.Framed V) :
    Option (Item V A C) :=
  match codec.decode v f, f.stored.entry with
  | some (.tx tx), .batch b =>
    if tx.pos = v ∧ tx.time = b.t ∧ b.key.isSome ∧ application tx.decision b.ops then
      some (.tx tx b.ops)
    else none
  | some (.control c), .batch b =>
    if b.key.isNone && b.ops.isEmpty && b.intake.isNone then some (.control v c) else none
  | some (.control c), _ => some (.control v c)
  | _, _ => none

def Codec.read (codec : Codec V A C) (basis : StreamBasis) (f : Core.Framed V) :=
  (basis.version f.pos).bind fun v => codec.interpret v f

def Codec.events (codec : Codec V A C) (v : Nat) (f : Core.Framed V) :=
  (codec.interpret v f).map Item.events

variable {codec : Codec V A C} {basis : StreamBasis} {f : Core.Framed V}
  {rs : List (Item V A C)} {p : Producer V A} {s : Retained.State A}
  {tx : Retained.Tx A} {ops : List (Core.Op V)}

theorem transaction (read : codec.read basis f = some (.tx tx ops)) :
    basis.version f.pos = some tx.pos ∧ codec.decode tx.pos f = some (.tx tx) ∧
    ∃ b, f.stored.entry = .batch b ∧ tx.time = b.t ∧ b.key.isSome = true ∧
      application tx.decision b.ops = true ∧ ops = b.ops := by
  cases h : basis.version f.pos with
  | none => simp [Codec.read, h] at read
  | some v =>
    rw [Codec.read, h] at read
    change codec.interpret v f = some (.tx tx ops) at read
    cases d : codec.decode v f with
    | none => cases e : f.stored.entry <;> simp only [Codec.interpret, d, e] at read <;> try contradiction
    | some body =>
      cases body with
      | control c =>
        cases e : f.stored.entry <;> simp only [Codec.interpret, d, e] at read <;> try contradiction
        all_goals split at read <;> contradiction
      | tx t =>
        cases e : f.stored.entry <;> simp only [Codec.interpret, d, e] at read
        all_goals try contradiction
        rename_i b
        split at read
        · rename_i checks
          cases read
          obtain ⟨pos, time, keyed, arm⟩ := checks
          subst v
          refine ⟨rfl, ?_, b, ?_, time, keyed, arm, rfl⟩ <;> first | rfl | assumption
        · contradiction

private theorem projected {r : Item V A C} (read : codec.read basis f = some r) :
    streamEvents basis codec.events f = some r.events := by
  cases h : basis.version f.pos with
  | none => simp [Codec.read, h] at read
  | some v =>
    have ok : codec.interpret v f = some r := by simpa [Codec.read, h] using read
    unfold streamEvents
    rw [h]
    have emitted : codec.events v f = some r.events := by simp [Codec.events, ok]
    simp only [Option.bind_some, emitted]
    cases r with
    | control _ c => cases c <;> rfl
    | tx t writes =>
      have pos := (transaction read).1
      rw [h] at pos
      have same := Option.some.inj pos
      subst v
      change (if decide (t.pos = t.pos) && true then some [Retained.Event.tx t] else none) = _
      simp [Item.events]

theorem decoded {frames : List (Core.Framed V)}
    (read : frames.mapM (codec.read basis) = some rs) :
    frames.mapM (streamEvents basis codec.events) = some (rs.map Item.events) := by
  induction frames generalizing rs with
  | nil => simp at read; subst rs; rfl
  | cons f frames ih =>
    cases head : codec.read basis f with
    | none => simp [List.mapM_cons, head] at read
    | some r =>
      cases tail : frames.mapM (codec.read basis) with
      | none => simp [List.mapM_cons, head, tail] at read
      | some rest =>
        simp [List.mapM_cons, head, tail] at read
        subst rs
        simp [List.mapM_cons, projected head, ih tail]

/-- The transaction head is distinct from the physical cursor. In
    particular a plain Beacon or flush cut leaves this pair unchanged.
    Generation, route result and demanded reads belong to the producer.
    judge consults the folded rows and floor at this exact point. -/
def Agrees (producer : Producer V A) (prior : Retained.State A) : Item V A C → Prop
  | .control .. => True
  | .tx t effects =>
    match producer.input t.pos with
    | none => False
    | some i =>
      (i.turn.predecessor.pos, i.turn.predecessor.time) = prior.lastTx.getD producer.birth ∧
      i.globalThrough + 1 = t.pos ∧ Retained.judge prior i.turn = .append t ∧ i.selected = effects

def Valid (producer : Producer V A) (prior : Retained.State A) : List (Item V A C) → Prop
  | [] => True
  | r :: rest => Agrees producer prior r ∧
      Valid producer (r.events.foldl Retained.step prior) rest

theorem valid_append (producer : Producer V A) (prior : Retained.State A)
    (xs ys : List (Item V A C)) :
    Valid producer prior (xs ++ ys) ↔ Valid producer prior xs ∧
      Valid producer ((xs.map Item.events).flatten.foldl Retained.step prior) ys := by
  induction xs generalizing prior with
  | nil => simp [Valid]
  | cons r xs ih => simp only [List.cons_append, Valid, ih, and_assoc, List.map_cons,
      List.flatten_cons, List.foldl_append]

theorem Valid.serialized (valid : Valid p s rs) :
    Retained.Serialized p.orders s (rs.map Item.events).flatten := by
  induction rs generalizing s with
  | nil => trivial
  | cons r rs ih =>
    rw [Valid] at valid
    rw [List.map_cons, List.flatten_cons, Retained.serialized_append]
    refine ⟨?_, ih valid.2⟩
    cases r with
    | control _ c => cases c <;> simp [Item.events, Retained.Serialized]
    | tx t effects =>
      have agree := valid.1
      cases h : p.input t.pos with
      | none => simp [Agrees, h] at agree
      | some i =>
        simp only [Agrees, h] at agree
        simp [Item.events, Retained.Serialized, Producer.orders, h, agree.2.2.1]

/-- A second original cannot hide behind receipt deduplication. -/
theorem distinct {other : Retained.Tx A} {more : List (Core.Op V)}
    {middle : List (Item V A C)}
    (valid : Valid p s (.tx tx ops :: (middle ++ .tx other more :: rs))) :
    other.request.slot ≠ tx.request.slot := by
  have ordered := serialized_ordered valid.serialized
  simp only [List.map_append, List.map_cons, List.flatten_append, List.flatten_cons,
    Item.events, List.cons_append, List.nil_append] at ordered
  exact ordered_distinct _ _ _ _ _ ordered

def operationsAt (k : Retained.Slot) : Item V A C → Option (List (Core.Op V))
  | .control .. => none
  | .tx t effects => if t.request.slot = k then some effects else none

def writesAt (k : Retained.Slot) (items : List (Item V A C)) :=
  (items.filterMap (operationsAt k)).flatten

private theorem count (k : Retained.Slot) (items : List (Item V A C)) :
    (items.filterMap (operationsAt k)).length =
      (Retained.decisionsAt k (items.map Item.events).flatten).length := by
  induction items with
  | nil => rfl
  | cons r items ih =>
    unfold Retained.decisionsAt at ih ⊢
    cases r with
    | control _ c => cases c <;> simp [operationsAt, Item.events, ih]
    | tx t effects =>
      by_cases same : t.request.slot = k <;> simp [operationsAt, Item.events, same, ih]

/-- The full ordered contribution, counting even empty applications.
    The input is the list actually read, with no writes-from-answer oracle. -/
theorem Valid.writes (valid : Valid p s rs) (member : Item.tx tx ops ∈ rs) :
    writesAt tx.request.slot rs = ops := by
  have bound := ordered_decisions (serialized_ordered valid.serialized) tx.request.slot
  rw [← count] at bound
  have found : ops ∈ rs.filterMap (operationsAt tx.request.slot) :=
    List.mem_filterMap.mpr ⟨_, member, by simp [operationsAt]⟩
  unfold writesAt
  cases ds : rs.filterMap (operationsAt tx.request.slot) with
  | nil => simp [ds] at found
  | cons first rest =>
    cases rest with
    | nil =>
      simp [ds] at found
      subst first
      simp
    | cons next more =>
      rw [ds, List.length_cons, List.length_cons] at bound
      omega

/-- Invert the producer evidence at an arbitrary split, including the
    actual operations, anchored read and historical clock sample. -/
theorem original {xs ys : List (Item V A C)}
    (valid : Valid p s (xs ++ .tx tx ops :: ys)) :
    let prior := (xs.map Item.events).flatten.foldl Retained.step s
    ∃ i, p.input tx.pos = some i ∧
      (i.turn.predecessor.pos, i.turn.predecessor.time) = prior.lastTx.getD p.birth ∧
      i.globalThrough + 1 = tx.pos ∧ Retained.judge prior i.turn = .append tx ∧ i.turn.sample = tx.admittedAt ∧
      Retained.freshAt prior tx.request.slot tx.admittedAt i.turn.window ∧
      i.selected = ops ∧ writesAt tx.request.slot (xs ++ .tx tx ops :: ys) = i.selected := by
  intro prior
  have tail := ((valid_append _ _ _ _).mp valid).2
  rw [Valid] at tail
  have agree := tail.1
  cases h : p.input tx.pos with
  | none => simp [Agrees, h] at agree
  | some i =>
    simp only [Agrees, h] at agree
    obtain ⟨pred, guardPos, made, selected⟩ := agree
    obtain ⟨_, _, _, _, _, _, _, sample, fresh⟩ := Retained.judge_append _ _ _ made
    exact ⟨i, rfl, pred, guardPos, made, sample, fresh, selected,
      (valid.writes (List.mem_append.mpr (.inr (List.mem_cons_self ..)))).trans selected.symm⟩

/-- Missing, joined, unrecorded and answered attempts cannot account
    for a transaction, even if the request and proposed grant match. -/
theorem no_original (absent : ∀ i, p.input tx.pos = some i →
    ∀ t, Retained.judge s i.turn ≠ .append t) :
    ¬ Agrees p s (Item.tx (C := C) tx ops) := by
  intro valid
  cases h : p.input tx.pos with
  | none => simp [Agrees, h] at valid
  | some i =>
    simp only [Agrees, h] at valid
    exact absent i h tx valid.2.2.1

theorem same_arm {other : Retained.Tx A} {more : List (Core.Op V)}
    (left : Agrees p s (Item.tx (C := C) tx ops))
    (right : Agrees p s (Item.tx (C := C) other more)) (grant : tx.pos = other.pos) :
    tx = other ∧ ops = more := by
  cases h : p.input other.pos with
  | none => simp [Agrees, grant, h] at left
  | some i =>
    simp only [Agrees, grant, h] at left right
    exact ⟨Retained.Verdict.append.inj (left.2.2.1.symm.trans right.2.2.1),
      left.2.2.2.symm.trans right.2.2.2⟩

section Examples

private def request : Retained.Request :=
  ⟨⟨none, none, none, false, [1], none⟩, [2], none, none, none, [], none, none⟩

private def put (n : Nat) : Core.Op Nat :=
  .put ⟨"public", "docs"⟩ (Vector.replicate 16 1) ⟨0, 1⟩ n

private def answer (sample : Core.Time) : Retained.Tx Nat :=
  ⟨request, 45, 120, .applied 1, [], sample⟩

private def writer (sample : Core.Time) (n through : Nat) : Producer Nat Nat :=
  let pred : Retained.Predecessor := ⟨1, 42, 100⟩
  let turn : Retained.Turn Nat :=
    ⟨request, pred, some ⟨pred, request.slot, [1]⟩, [1], [], sample, 3600, 1000, 45, 120,
      some (.applied 1), []⟩
  ⟨(42, 100), fun v => if v = 45 then some ⟨turn, [put n], through⟩ else none⟩

private def history (sample : Core.Time) (n : Nat) : List (Item Nat Nat Nat) :=
  [.control 43 (.floor 100), .control 44 .noop, .tx (answer sample) [put n]]

private def retry (sample : Core.Time) (n : Nat) :=
  Retained.observe (Retained.project ((history sample n).map Item.events).flatten)
    (.retry request) 1000 true true

/-- Two original inputs can lead to the same retained answer. Neither
    can supply the other history's operations or sample at replay. -/
theorem equal_answers :
    Valid (writer 90 1 44) (Retained.project []) (history 90 1) ∧
    Valid (writer 100 2 44) (Retained.project []) (history 100 2) ∧
    retry 90 1 = .original 45 (.applied 1) ∧ retry 90 1 = retry 100 2 ∧
    writesAt request.slot (history 90 1) ≠ writesAt request.slot (history 100 2) ∧
    ¬ Valid (writer 90 1 44) (Retained.project []) (history 100 1) ∧
    ¬ Valid (writer 90 1 44) (Retained.project []) (history 90 2) ∧
    ¬ Valid (writer 90 1 42) (Retained.project []) (history 90 1) := by
  refine ⟨⟨trivial, trivial, ⟨rfl, rfl, rfl, rfl⟩, trivial⟩,
    ⟨trivial, trivial, ⟨rfl, rfl, rfl, rfl⟩, trivial⟩, rfl, rfl, ?_, ?_, ?_, ?_⟩
  · decide
  · intro stale
    have wrong := stale.2.2.1.2.2.1
    change Retained.Verdict.append (answer 90) = .append (answer 100) at wrong
    exact (by decide : answer 90 ≠ answer 100) (Retained.Verdict.append.inj wrong)
  · intro stale
    exact (by decide : [put 1] ≠ [put 2]) stale.2.2.1.2.2.2
  · intro stale
    exact (by decide : 42 + 1 ≠ (45 : Nat)) stale.2.2.1.2.1

private def frame (ops : List (Core.Op Nat)) : Core.Framed Nat :=
  ⟨5, ⟨Vector.replicate 32 4, none⟩,
    ⟨.batch ⟨120, ops, some ⟨"owner", "ticket"⟩, none⟩, Vector.replicate 32 5⟩⟩

private def readAs (body : Body Nat Nat) (ops : List (Core.Op Nat)) :=
  Codec.read (V := Nat) ⟨fun _ _ => some body⟩ ⟨40, by decide⟩ (frame ops)

theorem refusals_and_controls :
    let retired := { answer 90 with decision := Retained.Decision.sourcesRetired }
    let refused := { answer 90 with decision := Retained.Decision.refused 9 }
    readAs (.tx retired) [] = some (.tx retired []) ∧
    readAs (.tx refused) [] = some (.tx refused []) ∧
    readAs (.tx retired) [put 1] = none ∧ readAs (.tx refused) [put 1] = none ∧
    readAs (.tx (answer 90)) [] = some (.tx (answer 90) []) ∧
    readAs (.tx { answer 90 with pos := 5 }) [] = none ∧
    readAs (.tx { answer 90 with time := 119 }) [] = none ∧
    readAs (.control .noop) [] = none ∧
    readAs (.control (.material 7)) [put 1] = none := by
  decide

end Examples

#print axioms transaction
#print axioms decoded
#print axioms Valid.serialized
#print axioms original

end RTDB.System.Multi.Record
