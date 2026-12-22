import RTDB.System.Multi.HistoryA
import RTDB.System.Multi.Logkeeper
import RTDB.Writer.AdapterWindow
import RTDB.Writer.Sequencer

set_option autoImplicit false

namespace RTDB.System.Multi.Record

open RTDB.Core.Resolve

/- One table's material projection. C is the catalog owner's instruction.
   A control can affect both redaction and material state, but it never
   carries a transaction. Noop includes a Beacon with no owner section.
   An erase closes every unit that its record names, as `FamilyErase` does. -/
inductive Control (C : Type) where
  | noop
  | material (command : C)
  | floor (effective : Core.Time)
  | erase (units : List Core.Digest) (command : C)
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

section Interpretation

variable {V A C : Type}

def Producer.orders (p : Producer V A) : Retained.Orders A :=
  fun v => (p.input v).map Input.turn

def Item.events : Item V A C → List (Retained.Event A)
  | .tx t _ => [.tx t]
  | .control _ (.floor t) => [.floor t]
  | .control _ (.erase units _) => units.map .erase
  | .control _ (.restore cap last) => [.restore cap last]
  | .control _ .noop | .control _ (.material _) => []

def Item.version : Item V A C → Nat
  | .tx t _ => t.pos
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

private theorem redact_twice (s : Retained.State A) (f g : Retained.Tx A → Bool) :
    Retained.redact (Retained.redact s f) g = Retained.redact s (fun tx => f tx || g tx) := by
  unfold Retained.redact
  congr 1
  funext k
  show ((s.rows k).map _).map _ = (s.rows k).map _
  cases s.rows k with
  | none => rfl
  | some row =>
    obtain ⟨pos, time, body⟩ := row
    cases body with
    | none => rfl
    | some tx => cases one : f tx <;> cases two : g tx <;> simp [Option.filter, one, two]

/-- **An erase redacts the receipts of all its units**, and no other receipt. -/
theorem erased_units (s : Retained.State A) (version : Nat) (units : List Core.Digest)
    (command : C) :
    (Item.events (.control version (.erase units command) : Item V A C)).foldl Retained.step s =
      Retained.redact s (fun tx => units.any tx.units.contains) := by
  show (units.map Retained.Event.erase).foldl Retained.step s = _
  induction units generalizing s with
  | nil =>
    show s = Retained.redact s (fun _ => false)
    obtain ⟨floor, rows, last⟩ := s
    unfold Retained.redact
    congr 1
    funext k
    show rows k = (rows k).map _
    cases rows k with
    | none => rfl
    | some row =>
      obtain ⟨pos, time, body⟩ := row
      cases body <;> first | rfl | simp [Option.filter]
  | cons unit rest ih =>
    exact (ih (Retained.redact s fun tx => tx.units.contains unit)).trans (redact_twice s _ _)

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
        all_goals first | cases read | (split at read <;> cases read)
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
    simp only [Option.bind_eq_bind, Option.bind_some, emitted]
    cases r with
    | control _ c =>
      cases c with
      | erase units _ =>
        exact ite_eq_left (List.all_eq_true.mpr fun e member => by
          have listed : e ∈ units.map (Retained.Event.erase (A := A)) := member
          obtain ⟨_, _, same⟩ := List.mem_map.mp listed
          subst same
          rfl)
      | _ => rfl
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

/-- One aligned, keyed adapter write with a single primary arm and no erasure units.
The physical prefix includes controls, whereas the read round names the last transaction.
The two partial encoders name evidence only. Neither chooses the arm.
Missing encoding or a failed grant leaves this projection undefined.
Only judge can turn a candidate into a new transaction. -/
def Input.keyedWrites (basis : StreamBasis) (through : Nat) (prior : Retained.Predecessor)
    (q : Retained.Request) (reads : Option Retained.Prefetch) (required : List Nat)
    (pending : List Retained.Slot) (sample observed : Core.Time) (historyWindow retention : Nat)
    (window : Writer.AdapterWindow.Window) (writes : List (Core.Op V))
    (sealFn : Nat → Core.Time → Retained.Request → List (Core.Op V) → Option A)
    (refusal : Writer.AdapterWindow.Side → Option A) : Option (Input V A) := do
  let frontier := through + basis.offset
  let .ok [g] := Writer.Sequencer.grant frontier basis
    ⟨through + 1, some prior.time⟩ .owner [.observed observed false] | none
  let .ok time := g.time | none
  let candidate := fun (d : Retained.Decision A) (ops : List (Core.Op V)) =>
    Input.mk ⟨q, prior, reads, required, pending, sample, historyWindow, retention,
      g.version, time, some d, []⟩ ops frontier
  match Writer.AdapterWindow.outside (some window) time with
  | some side => return candidate (.refused (← refusal side)) []
  | none => return candidate (.applied (← sealFn g.version time q writes)) writes

/-- Project the journal contribution, without treating an answer or join as a write. -/
def Input.append? (i : Input V A) (prior : Retained.State A) : Option (Retained.Tx A) :=
  match Retained.judge prior i.turn with
  | .append t => some t
  | _ => none

theorem Input.agrees_of_append {i : Input V A}
    (issued : p.input tx.pos = some i)
    (previous : (i.turn.predecessor.pos, i.turn.predecessor.time) = s.lastTx.getD p.birth)
    (next : i.globalThrough + 1 = i.turn.grant)
    (made : i.append? s = some tx) :
    Agrees p s (Item.tx (C := C) tx i.selected) := by
  have judged : Retained.judge s i.turn = .append tx := by
    unfold Input.append? at made
    cases h : Retained.judge s i.turn <;> rw [h] at made <;> cases made
    rfl
  obtain ⟨_, _, _, position, _⟩ := Retained.judge_append _ _ _ judged
  rw [Agrees, issued]
  exact ⟨previous, next.trans position, judged, rfl⟩

/-- The guarded run of `Agrees` over items, each item stepping the retained
    state by its events (`Logkeeper.Fold.guarded`). -/
def Valid (producer : Producer V A) (prior : Retained.State A) (items : List (Item V A C)) : Prop :=
  Logkeeper.Fold.guarded (Agrees producer) (fun prior r => r.events.foldl Retained.step prior) prior items

/-- `Logkeeper.Fold.guarded_append`, with the item fold read as the fold of
    the flattened events; Bijection cites it by this name. -/
theorem valid_append (producer : Producer V A) (prior : Retained.State A)
    (xs ys : List (Item V A C)) :
    Valid producer prior (xs ++ ys) ↔ Valid producer prior xs ∧
      Valid producer ((xs.map Item.events).flatten.foldl Retained.step prior) ys := by
  rw [show (xs.map Item.events).flatten.foldl Retained.step prior =
      xs.foldl (fun prior r => r.events.foldl Retained.step prior) prior by
    rw [List.foldl_flatten, List.foldl_map]]
  exact Logkeeper.Fold.guarded_append _ _ prior xs ys

/-- An erase asks nothing of the state that it meets. -/
private theorem erases_serialized (orders : Retained.Orders A) (s : Retained.State A)
    (units : List Core.Digest) : Retained.Serialized orders s (units.map .erase) := by
  induction units generalizing s with
  | nil => trivial
  | cons unit rest ih => exact And.intro trivial (ih (Retained.step s (.erase unit)))

theorem Valid.serialized (valid : Valid p s rs) :
    Retained.Serialized p.orders s (rs.map Item.events).flatten := by
  induction rs generalizing s with
  | nil => trivial
  | cons r rs ih =>
    rw [Valid] at valid
    rw [List.map_cons, List.flatten_cons, Retained.serialized_append]
    refine ⟨?_, ih valid.2⟩
    cases r with
    | control _ c =>
      cases c with
      | erase units _ => exact erases_serialized p.orders s units
      | _ => simp [Item.events, Retained.Serialized, Logkeeper.Fold.guarded, Retained.serializedOk]
    | tx t effects =>
      have agree := valid.1
      cases h : p.input t.pos with
      | none => simp [Agrees, h] at agree
      | some i =>
        simp only [Agrees, h] at agree
        simp [Item.events, Retained.Serialized, Logkeeper.Fold.guarded, Retained.serializedOk, Producer.orders, h,
          agree.2.2.1]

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

private theorem erases_silent (k : Retained.Slot) (units : List Core.Digest) :
    Retained.decisionsAt k (units.map (Retained.Event.erase (A := A))) = [] := by
  induction units with
  | nil => rfl
  | cons _ _ ih => exact ih

private theorem count (k : Retained.Slot) (items : List (Item V A C)) :
    (items.filterMap (operationsAt k)).length =
      (Retained.decisionsAt k (items.map Item.events).flatten).length := by
  induction items with
  | nil => rfl
  | cons r items ih =>
    unfold Retained.decisionsAt at ih ⊢
    rw [List.map_cons, List.flatten_cons, List.filterMap_append, List.length_append, ← ih]
    cases r with
    | control _ c =>
      cases c with
      | erase units _ =>
        have silent := congrArg List.length (erases_silent (A := A) k units)
        exact (Nat.zero_add _).symm.trans
          (congrArg (fun n => n + (items.filterMap (operationsAt k)).length) silent.symm)
      | _ => exact (Nat.zero_add _).symm
    | tx t effects =>
      by_cases same : t.request.slot = k
      · simp [operationsAt, Item.events, same, Nat.add_comm]
      · simp [operationsAt, Item.events, same]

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

/-- Use the occurrence returned by decodedPacket before dropping controls.
The packet can start after any physical prefix. Its first turn may read
a predecessor older than the guard, even when its local index is zero. -/
theorem Valid.packet_coordinates {frames : List (Core.Framed V)} {after j : Nat}
    (valid : Valid p s rs) (parsed : frames.mapM (codec.read basis) = some rs)
    (member : frames[j]? = some f) (position : f.pos = after + j + 1)
    (read : codec.read basis f = some (.tx tx ops)) :
    let prior := ((rs.take j).map Item.events).flatten.foldl Retained.step s
    rs[j]? = some (.tx tx ops) ∧ basis.position tx.pos = some f.pos ∧
    tx.pos = f.pos + basis.offset ∧ f.pos - (after + 1) = j ∧
    ∃ i, p.input tx.pos = some i ∧ i.globalThrough = after + j + basis.offset ∧
      (i.turn.predecessor.pos, i.turn.predecessor.time) = prior.lastTx.getD p.birth ∧
      Retained.judge prior i.turn = .append tx ∧ i.selected = ops := by
  intro prior
  have indexed := congrArg (fun rows : List (Option (Item V A C)) => rows[j]?)
    (mapped_order (codec.read basis) parsed)
  simp only [List.getElem?_map, member, Option.map_some, read] at indexed
  have located : rs[j]? = some (.tx tx ops) := by
    cases h : rs[j]? <;> simp [h] at indexed ⊢
    exact indexed.symm
  obtain ⟨bound, entry⟩ := List.getElem?_eq_some_iff.mp located
  have parts := List.take_append_drop j rs
  rw [List.drop_eq_getElem_cons bound, entry] at parts
  rw [← parts] at valid
  obtain ⟨i, issued, pred, guardPos, made, _, _, chosen, _⟩ := original valid
  have mapped := (transaction read).1
  have version : tx.pos = f.pos + basis.offset := by
    unfold StreamBasis.version at mapped
    split at mapped
    · exact (Option.some.inj mapped).symm
    · contradiction
  have hoff : f.pos - (after + 1) = j := by
    rw [position, Nat.add_right_comm]
    exact Nat.add_sub_cancel_left (after + 1) j
  have hglob : i.globalThrough = after + j + basis.offset := by
    rw [position] at version
    have h1 : i.globalThrough + 1 = after + j + basis.offset + 1 := by
      rw [guardPos, version, Nat.add_right_comm]
    exact Nat.add_right_cancel h1
  exact ⟨located, (basis.position_iff _ _).mpr mapped, version, hoff,
    i, issued, hglob, pred, made, chosen⟩

/-- The first page identifies the frame. The later page can start elsewhere,
including after trim. Recover the replay ordinal before projecting controls,
then use the replay's own valid fold to recover the issuer and read cut. -/
theorem Valid.overlap_coordinates
    {first last : Log.View (Option (Core.Framed V))}
    (a : Log.Page first) (b : Log.Page last)
    (lo : a.after < f.pos) (hi : f.pos ≤ a.through)
    (start : b.after < f.pos) (stop : f.pos ≤ b.through)
    (same : first.history.take f.pos = last.history.take f.pos)
    (selected : a.records[f.pos - a.after - 1]? = some (some f))
    {frames : List (Core.Framed V)} (present : b.records = frames.map some)
    (valid : Valid p s rs) (parsed : frames.mapM (codec.read basis) = some rs)
    (read : codec.read basis f = some (.tx tx ops)) :
    let j := f.pos - b.after - 1
    let prior := ((rs.take j).map Item.events).flatten.foldl Retained.step s
    rs[j]? = some (.tx tx ops) ∧ basis.position tx.pos = some f.pos ∧
    tx.pos = f.pos + basis.offset ∧
    ∃ i, p.input tx.pos = some i ∧ i.globalThrough + 1 = tx.pos ∧
      (i.turn.predecessor.pos, i.turn.predecessor.time) = prior.lastTx.getD p.birth ∧
      Retained.judge prior i.turn = .append tx ∧ i.selected = ops := by
  intro j prior
  have hit := (a.overlap_of_prefix b lo hi start stop same).symm.trans selected
  rw [present, List.getElem?_map] at hit
  have member : frames[j]? = some f := by
    change (frames[j]?).map some = some (some f) at hit
    cases h : frames[j]? <;> simp [h] at hit ⊢
    exact hit
  have position : f.pos = b.after + j + 1 := by
    unfold j
    rw [Nat.add_right_comm, Nat.sub_sub]
    exact (Nat.add_sub_of_le start).symm
  obtain ⟨located, mapped, version, _, i, issued, guardPos, pred, made, chosen⟩ :=
    valid.packet_coordinates parsed member position read
  refine ⟨located, mapped, version, i, issued, ?_, pred, made, chosen⟩
  rw [guardPos, version, position, Nat.add_right_comm]

/-- Interrupting immediately before the original leaves no occurrence
    under its slot. Even an empty arm changes this list from [] to [[]]. -/
theorem Valid.arm_cut {xs ys : List (Item V A C)}
    (valid : Valid p s (xs ++ .tx tx ops :: ys)) :
    xs.filterMap (operationsAt tx.request.slot) = [] ∧
    (xs ++ .tx tx ops :: ys).filterMap (operationsAt tx.request.slot) = [ops] := by
  have bound := ordered_decisions (serialized_ordered valid.serialized) tx.request.slot
  rw [← count] at bound
  have head : (Item.tx tx ops :: ys).filterMap (operationsAt tx.request.slot) =
      ops :: ys.filterMap (operationsAt tx.request.slot) := by simp [operationsAt]
  rw [List.filterMap_append, head, List.length_append, List.length_cons] at bound
  have before : (xs.filterMap (operationsAt tx.request.slot)).length = 0 := by omega
  have after : (ys.filterMap (operationsAt tx.request.slot)).length = 0 := by omega
  have left : xs.filterMap (operationsAt tx.request.slot) = [] := by simpa using before
  have right : ys.filterMap (operationsAt tx.request.slot) = [] := by simpa using after
  exact ⟨left, by rw [List.filterMap_append, head, left, right]; rfl⟩

/-- The receipt, every declared dependency and the entire ordered arm
    belong to one read round and one original. In particular any charge
    and application ordinals in the arm have the same issuer. -/
theorem Valid.joint_opening {xs ys : List (Item V A C)}
    (valid : Valid p s (xs ++ .tx tx ops :: ys))
    (read : codec.read basis f = some (.tx tx ops)) :
    ∃ i r b, p.input tx.pos = some i ∧ i.turn.request = tx.request ∧
      i.turn.reads = some r ∧ r.cut = i.turn.predecessor ∧ r.slot = tx.request.slot ∧
      (∀ key ∈ i.turn.required, key ∈ r.dependencies) ∧
      (r.cut.pos, r.cut.time) =
        ((xs.map Item.events).flatten.foldl Retained.step s).lastTx.getD p.birth ∧
      i.globalThrough + 1 = tx.pos ∧ basis.version f.pos = some tx.pos ∧
      f.stored.entry = .batch b ∧ b.ops = i.selected ∧
      xs.filterMap (operationsAt r.slot) = [] ∧
      (xs ++ .tx tx ops :: ys).filterMap (operationsAt r.slot) = [b.ops] ∧
      (∀ answer, tx.decision = .refused answer → b.ops = []) := by
  obtain ⟨i, input, previous, through, made, _, _, selected, _⟩ := original valid
  obtain ⟨r, reads, cut, slot, complete, _⟩ := Retained.ordered_read _ _ _ made
  obtain ⟨_, _, request, _⟩ := Retained.judge_append _ _ _ made
  obtain ⟨version, _, b, entry, _, _, arm, operations⟩ := transaction read
  have whole := selected.trans operations
  refine ⟨i, r, b, input, request, reads, cut, slot, complete, ?_, through, version,
    entry, whole.symm, ?_, ?_, ?_⟩
  · rw [cut, previous]
  · rw [slot]
    exact valid.arm_cut.1
  · rw [slot, valid.arm_cut.2, operations]
  · intro answer refused
    simpa [application, refused] using arm

/-- The selected operation at each ordinal, including an absent ordinal,
comes from the same turn as the opened issuer, tag and version.
The split is by recorded items, before dropping control events. -/
theorem original_operations {xs ys : List (Item V A C)}
    (valid : Valid p s (xs ++ .tx tx ops :: ys))
    (read : codec.read basis f = some (.tx tx ops)) :
    ∃ i b, p.input tx.pos = some i ∧ i.turn.request = tx.request ∧
      basis.version f.pos = some tx.pos ∧ f.stored.entry = .batch b ∧
      ∀ n : Nat, b.ops[n]? = i.selected[n]? := by
  obtain ⟨i, _, b, input, request, _, _, _, _, _, _, version, entry, whole, _⟩ :=
    valid.joint_opening read
  exact ⟨i, b, input, request, version, entry, fun n => by rw [whole]⟩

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

end Interpretation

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

namespace ExampleA

open HistoryA

noncomputable section

/- Concrete RTDB alphabet for the imported line. Values 10 and 11
   represent the two writes. The other three grants are keyed empty
   applications, so that each multi-member packet is a writer group. -/
def req (ticket : UInt8) : Retained.Request :=
  ⟨⟨none, none, some (digest 55), false, [ticket], none⟩,
    [1, ticket], none, none, none, [], none, none⟩

def effect (n : Nat) : Core.Op Nat :=
  .put ⟨"1", "1"⟩ (Vector.replicate 16 (UInt8.ofNat n)) ⟨0, 1⟩ n

def entry (p : Nat) (e : Core.Entry Nat) : Core.Framed Nat :=
  ⟨p, ⟨digest (p - 1), none⟩, ⟨e, digest p⟩⟩

def batch (p : Nat) (t : Core.Time) (key : String) (effects : List (Core.Op Nat)) :=
  entry p (.batch ⟨t, effects, some ⟨"55", key⟩, none⟩)

def row : Nat → Option (Core.Framed Nat)
  | 1 => some (entry 1 (.claim ⟨1, .writer⟩))
  | 2 => some (batch 2 100 "2" [effect 10])
  | 3 => some (batch 3 120 "3" [])
  | 4 => some (batch 4 160 "4" [])
  | 5 => some (batch 5 200 "5" [effect 11])
  | 6 => some (batch 6 220 "6" [])
  | _ => none

def issued (k : UInt8) (v : Nat) (t sample : Core.Time) : Retained.Tx Nat :=
  ⟨req k, v, t, .applied v, [], sample⟩

/-- The symbolic codec checks the exact opened frame at its own
    coordinate. No query of a previous frame or producer is involved. -/
def codec (C : Type) : Codec Nat Nat C where
  decode _ f :=
    match f.pos with
    | 1 => if f = entry 1 (.claim ⟨1, .writer⟩) then some (.control .noop) else none
    | 2 => if f = batch 2 100 "2" [effect 10] then some (.tx (issued 2 42 100 90)) else none
    | 3 => if f = batch 3 120 "3" [] then some (.tx (issued 3 43 120 90)) else none
    | 4 => if f = batch 4 160 "4" [] then some (.tx (issued 4 44 160 150)) else none
    | 5 => if f = batch 5 200 "5" [effect 11] then some (.tx (issued 5 45 200 190)) else none
    | 6 => if f = batch 6 220 "6" [] then some (.tx (issued 6 46 220 190)) else none
    | _ => none

def intake (k : UInt8) (v through prior : Nat) (time sample assigned : Core.Time)
    (effects : List (Core.Op Nat)) : Input Nat Nat :=
  let pred : Retained.Predecessor := ⟨1, prior, time⟩
  let keys := [1, through]
  ⟨⟨req k, pred, some ⟨pred, (req k).slot, keys⟩, keys, [], sample, 3600, 1000, v, assigned,
    some (.applied v), []⟩, effects, through⟩

/-- The first control advances the stream but leaves the row cut at birth.
The example's success answer is the granted version, and refusal names the side. -/
def firstInput (window : Writer.AdapterWindow.Window) : Option (Input Nat Nat) :=
  let prior : Retained.Predecessor := ⟨1, basis.offset, 0⟩
  let reads := [1, basis.offset + 1]
  Input.keyedWrites basis 1 prior (req 2) (some ⟨prior, (req 2).slot, reads⟩) reads
    [] 90 100 3600 1000 window [effect 10] (fun v _ _ _ => some v)
    (fun side => some (match side with | .early => 1 | .late => 2))

theorem first_window :
    (firstInput (.notBefore 90)).bind (fun i => i.append? (Retained.project [])) =
      some (issued 2 42 100 90) ∧
    (firstInput (.between 90 100)).map (fun i => (i.append? (Retained.project []), i.selected)) =
      some (some ⟨req 2, 42, 100, .refused 2, [], 90⟩, []) :=
  ⟨rfl, rfl⟩

def producer : Producer Nat Nat where
  birth := (40, 0)
  input := fun
    | 42 => firstInput (.notBefore 90)
    | 43 => some (intake 3 43 42 42 100 90 120 [])
    | 44 => some (intake 4 44 43 43 120 150 160 [])
    | 45 => some (intake 5 45 44 44 160 190 200 [effect 11])
    | 46 => some (intake 6 46 45 45 200 190 220 [])
    | _ => none

def front (C : Type) : List (Item Nat Nat C) :=
  [.control 41 .noop, .tx (issued 2 42 100 90) [effect 10], .tx (issued 3 43 120 90) []]

def back (C : Type) : List (Item Nat Nat C) :=
  [.tx (issued 4 44 160 150) [], .tx (issued 5 45 200 190) [effect 11], .tx (issued 6 46 220 190) []]

def beforeFrames :=
  [entry 1 (.claim ⟨1, .writer⟩), batch 2 100 "2" [effect 10], batch 3 120 "3" []]

def afterFrames :=
  [batch 4 160 "4" [], batch 5 200 "5" [effect 11], batch 6 220 "6" []]

theorem early :
    pageFrames basis openFrame («prefix» row).after («prefix» row).records = some beforeFrames := by
  rfl

theorem late :
    pageFrames basis openFrame (suffix row).after (suffix row).records = some afterFrames := by
  rfl

theorem read_front (C : Type) :
    beforeFrames.mapM ((codec C).read basis) = some (front C) := by
  rfl

theorem read_back (C : Type) :
    afterFrames.mapM ((codec C).read basis) = some (back C) := by
  rfl

theorem first (C : Type) : Valid producer (Retained.project []) (front C) :=
  ⟨trivial, ⟨rfl, rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl, rfl⟩, trivial⟩

theorem second (C : Type) :
    Valid producer (Retained.project ((front C).map Item.events).flatten) (back C) :=
  ⟨⟨rfl, rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl, rfl⟩, trivial⟩

theorem interpreted (C : Type) :
    JournalPrefix (line row) basis openFrame (codec C).events producer.orders 15 6
      (((front C).map Item.events).flatten ++ ((back C).map Item.events).flatten) ∧
    writesAt (req 2).slot (front C ++ back C) = [effect 10] ∧
    writesAt (req 5).slot (front C ++ back C) = [effect 11] := by
  have prior : JournalPrefix (line row) basis openFrame (codec C).events producer.orders 0 3
      ((front C).map Item.events).flatten :=
    .extend (i := 0) (j := 0) (xs := []) (groups := (front C).map Item.events) («prefix» row) .empty (Nat.le_refl _) early
      (decoded (rs := front C) (read_front C)) (first C).serialized
  have full := (valid_append producer (Retained.project []) (front C) (back C)).mpr
    ⟨first C, second C⟩
  refine ⟨.extend (i := 0) (j := 15) (xs := ((front C).map Item.events).flatten)
      (suffix row) prior (Nat.zero_le _) late (decoded (read_back C)) (second C).serialized,
    full.writes (tx := issued 2 42 100 90) ?_, full.writes (tx := issued 5 45 200 190) ?_⟩
  · exact List.mem_append.mpr (.inl (List.mem_cons_of_mem _ (List.mem_cons_self ..)))
  · exact List.mem_append.mpr (.inr (List.mem_cons_of_mem _ (List.mem_cons_self ..)))

/-- A separate branch after the first keyed application.
The empty unkeyed batch has its own symbolic name and no owner event. -/
private def silent : Core.Framed Nat :=
  ⟨3, ⟨digest 2, none⟩, ⟨.batch ⟨110, [], none, none⟩, digest 6⟩⟩

/-- At the writer boundary, count opened records for the guard and fold
owner events for the read round. No append or quorum is presumed. -/
private def nextProposal (extra : List (Option (Core.Framed Nat))) :
    Option (Nat × Core.Time × Nat × Option (Retained.Tx Nat)) := do
  let frames ← pageFrames basis openFrame 0 ([row 1, row 2] ++ extra)
  let reader : Codec Nat Nat Nat := ⟨fun v f =>
    if f = silent then some (.control .noop) else (codec Nat).decode v f⟩
  let items ← frames.mapM (reader.read basis)
  let state := Retained.project (items.map Item.events).flatten
  let (pos, time) ← state.lastTx
  let prior : Retained.Predecessor := ⟨1, pos, time⟩
  let reads := [1, pos]
  let i ← Input.keyedWrites (V := Nat) basis frames.length prior (req 3)
    (some ⟨prior, (req 3).slot, reads⟩) reads [] 90 120 3600 1000 (.notBefore 90) []
    (fun v _ _ _ => some v) (fun _ => none)
  return (pos, time, i.globalThrough, i.append? state)

/-- An intervening control changes the grant without changing the last
transaction. The keyed empty batch at the same slot already occupies
the request and cannot yield another append. -/
theorem control_gap :
    nextProposal [] = some (42, 100, 42, some (issued 3 43 120 90)) ∧
    nextProposal [some silent] = some (42, 100, 43, some (issued 3 44 120 90)) ∧
    nextProposal [row 3] = some (43, 120, 43, none) :=
  ⟨rfl, rfl, rfl⟩

theorem substitutions (C : Type) :
    (codec C).read basis (batch 5 200 "2" [effect 11]) = none ∧
    (codec C).read basis (batch 5 200 "5" [effect 10]) = none ∧
    ¬ Valid producer (Retained.project []) (back C) := by
  refine ⟨rfl, rfl, ?_⟩
  intro valid
  exact (by decide : (43, (120 : Core.Time)) ≠ ((40 : Nat), 0)) valid.1.1

end
end ExampleA

section Reserve

variable {V C : Type}

/-- The fixed, nonexpiring Int64 field projection. The opening is the
    result of the protected read, including absence and refusal. There is
    no second mutation that could read the state after the conditional put. -/
private def stockPort : ProgramPort (Except ProgramRefusal (Option Int64)) Int64 where
  holds _ predicate := .error (.assertionUnavailable predicate)
  counter opening _ := opening
  counterValue _ _ next := next
  apply opening _ := opening

/-- Project the actual selected put to the after-value and its encoded
    row. The after-value is a proof projection, not a wire receipt field. -/
def selectReserve (cell : CounterCell) (encode : Int64 → V)
    (opening : Except ProgramRefusal (Option Int64)) :
    Except ProgramRefusal (Option Int64 × List (Core.Op V)) :=
  match runProgram stockPort opening
      (.assertElse (.boundedAdd cell ⟨-1, 1, Int64.maxValue⟩) .empty .empty) with
  | .error cause => .error cause
  | .ok [] => .ok (none, [])
  | .ok [.put table iid span value] => .ok (some value, [.put table iid span (encode value)])
  | .ok _ => .error (.counterUnavailable cell)

def reserveOps (cell : CounterCell) (encode : Int64 → V) (stock : Int64) : List (Core.Op V) :=
  ((Retained.reserve stock).map fun next =>
    Core.Op.put cell.table cell.iid cell.valid (encode next)).toList

theorem select_opening (cell : CounterCell) (encode : Int64 → V) (current : Option Int64) :
    selectReserve cell encode (.ok current) =
      .ok (Retained.reserve (current.getD 0), reserveOps cell encode (current.getD 0)) := by
  unfold selectReserve reserveOps
  rw [run_single_add_condition _ _ _ ⟨-1, 1, Int64.maxValue⟩ (by decide)]
  simp only [stockPort, Except.map, Retained.reserve]
  cases BoundedAdd.apply ⟨-1, 1, Int64.maxValue⟩ (current.getD 0) <;> rfl

theorem select_refusal (cell : CounterCell) (encode : Int64 → V) (cause : ProgramRefusal) :
    selectReserve cell encode (.error cause) = .error cause := by
  unfold selectReserve
  rw [run_single_add_condition _ _ _ ⟨-1, 1, Int64.maxValue⟩ (by decide)]
  rfl

/-- Only the final round may feed selection. The definition and row are
    distinct ReadKeys (adapter_resolve/predecessor.rs read_keys). Their
    ordinals are fixed across this run. The opening at the order point
    must faithfully project that cell when the protected read succeeds.
    This is the representation premise, independent of the program result.
    The live request, authority check, fixed schema and units, and absence
    of restores or erasures affecting this stock are source obligations. -/
structure ReserveInputs (p : Producer V (Option Int64)) (root : Retained.State (Option Int64))
    (initial : Int64) (cell : CounterCell) (encode : Int64 → V)
    (rs : List (Item V (Option Int64) C)) where
  catalog : Nat
  point : Nat
  /-- Projection of the native ReadKey dictionary. Only the definitions
      scan and row points are in scope. Other keys project to none. -/
  keyAt : Nat → Option (Unit ⊕ (Core.TableRef × Core.Iid))
  definitions : keyAt catalog = some (.inl ())
  address : keyAt point = some (.inr (cell.table, cell.iid))
  read : Retained.Request → Retained.Predecessor → Core.Time → Nat →
    Except ProgramRefusal (Option Int64)
  /-- Native projection obligation at each original input. The dictionary
      and protected read must come from the producer. Record.Valid alone
      can establish neither their provenance nor SQL footprint coverage. -/
  inputs : ∀ xs tx ops ys i, rs = xs ++ .tx tx ops :: ys → p.input tx.pos = some i →
    catalog ∈ i.turn.required ∧ point ∈ i.turn.required ∧
    (∀ key value, keyAt key = some (.inr (cell.table, cell.iid)) →
      read i.turn.request i.turn.predecessor i.turn.assigned key = .ok value →
      value.getD 0 = ((Retained.stockMachine root initial).run (xs.map Item.events).flatten).2) ∧
    ∀ r, i.turn.reads = some r → catalog ∈ r.dependencies → point ∈ r.dependencies →
      match selectReserve cell encode (read i.turn.request r.cut i.turn.assigned point) with
      | .error _ => i.turn.result = none
      | .ok (answer, writes) => i.turn.result = some (.applied answer) ∧ i.selected = writes

variable {p : Producer V (Option Int64)} {root : Retained.State (Option Int64)}
  {initial : Int64} {cell : CounterCell} {encode : Int64 → V}
  {rs xs ys : List (Item V (Option Int64) C)} {tx : Retained.Tx (Option Int64)}
  {ops : List (Core.Op V)}

/-- A producer with an empty demand list, a single aliased key or a
    stale read round cannot witness these two dependencies at this slot. -/
theorem Valid.reserve_footprint (valid : Valid p root (xs ++ .tx tx ops :: ys))
    (route : ReserveInputs p root initial cell encode (xs ++ .tx tx ops :: ys)) :
    route.catalog ≠ route.point ∧ ∃ i r, p.input tx.pos = some i ∧ i.turn.reads = some r ∧
      r.cut = i.turn.predecessor ∧ r.slot = tx.request.slot ∧
      route.catalog ∈ r.dependencies ∧ route.point ∈ r.dependencies ∧
      (r.cut.pos, r.cut.time) =
        ((xs.map Item.events).flatten.foldl Retained.step root).lastTx.getD p.birth ∧
      i.globalThrough + 1 = tx.pos := by
  obtain ⟨i, input, previous, through, made, _⟩ := original valid
  obtain ⟨definition, row, _⟩ := route.inputs xs tx ops ys i rfl input
  obtain ⟨r, reads, cut, slot, complete, _⟩ := Retained.ordered_read _ _ _ made
  refine ⟨?_, i, r, input, reads, cut, slot, complete _ definition, complete _ row, ?_, through⟩
  · intro sameKey
    have wrong := route.definitions
    rw [sameKey, route.address] at wrong
    cases wrong
  · rw [cut, previous]

/-- Invert the retained judge and revalidate the opening before computing
    either projection. Controls need not emit events or advance lastTx. -/
theorem Valid.reserve_step (valid : Valid p root (xs ++ .tx tx ops :: ys))
    (route : ReserveInputs p root initial cell encode (xs ++ .tx tx ops :: ys)) :
    let stock := ((Retained.stockMachine root initial).run (xs.map Item.events).flatten).2
    tx.decision = Retained.reserveDecision stock ∧ ops = reserveOps cell encode stock := by
  intro stock
  obtain ⟨i, input, _, _, made, _, _, selected, _⟩ := original valid
  obtain ⟨definition, row, faithful, produce⟩ := route.inputs xs tx ops ys i rfl input
  obtain ⟨round, reads, cut, _, complete, _⟩ := Retained.ordered_read _ _ _ made
  have ran := produce round reads (complete route.catalog definition) (complete route.point row)
  rw [cut] at ran
  obtain ⟨_, _, _, _, _, decision, _⟩ := Retained.judge_append _ _ _ made
  cases opened : route.read i.turn.request i.turn.predecessor i.turn.assigned route.point with
  | error cause => simp [opened, select_refusal, decision] at ran
  | ok value =>
    have current : value.getD 0 = stock := faithful route.point value route.address opened
    rw [opened, select_opening, current] at ran
    exact ⟨Option.some.inj (decision.symm.trans ran.1), selected.symm.trans ran.2⟩

/-- Events without a transaction lie before the first transaction. -/
private theorem behind_tx {es flat before after : List (Retained.Event (Option Int64))}
    (quiet : ∀ t, Retained.Event.tx t ∉ es) (split : es ++ flat = before ++ .tx tx :: after) :
    ∃ more, es ++ more = before ∧ flat = more ++ .tx tx :: after := by
  induction es generalizing before with
  | nil => exact ⟨before, rfl, split⟩
  | cons e es ih =>
    cases before with
    | nil =>
      rw [List.cons_append, List.nil_append] at split
      rw [(List.cons.inj split).1] at quiet
      exact absurd (List.mem_cons_self ..) (quiet tx)
    | cons first tail =>
      rw [List.cons_append, List.cons_append] at split
      obtain ⟨same, rest⟩ := List.cons.inj split
      obtain ⟨more, front, back⟩ := ih (fun t member => quiet t (List.mem_cons_of_mem e member)) rest
      refine ⟨more, ?_, back⟩
      rw [List.cons_append, front, same]

/-- Recover an item split from an event split without identifying the
    event index with a physical slot. In particular a noop emits nothing. -/
private theorem locate_tx {before after : List (Retained.Event (Option Int64))}
    (split : (rs.map Item.events).flatten = before ++ .tx tx :: after) :
    ∃ left writes right, rs = left ++ .tx tx writes :: right ∧
      (left.map Item.events).flatten = before := by
  induction rs generalizing before with
  | nil => simp at split
  | cons item rest ih =>
    simp only [List.map_cons, List.flatten_cons] at split
    have skip (empty : item.events = []) :
        ∃ left writes right, item :: rest = left ++ .tx tx writes :: right ∧
          (left.map Item.events).flatten = before := by
      rw [empty, List.nil_append] at split
      obtain ⟨l, w, r, eq, pre⟩ := ih split
      exact ⟨item :: l, w, r, congrArg (List.cons item) eq, by simp only [List.map_cons, List.flatten_cons, empty, List.nil_append, pre]⟩
    have one (e : Retained.Event (Option Int64)) (single : item.events = [e])
        (head : e = .tx tx → ∃ w, item = .tx tx w) :
        ∃ left writes right, item :: rest = left ++ .tx tx writes :: right ∧
          (left.map Item.events).flatten = before := by
      rw [single, List.cons_append, List.nil_append] at split
      cases before with
      | nil =>
        obtain ⟨w, eq⟩ := head (List.cons.inj split).1
        exact ⟨[], w, rest, congrArg (fun x => x :: rest) eq, rfl⟩
      | cons first tail =>
        obtain ⟨eq, more⟩ := List.cons.inj split
        obtain ⟨l, w, r, found, pre⟩ := ih more
        exact ⟨item :: l, w, r, congrArg (List.cons item) found, by simp only [List.map_cons, List.flatten_cons, single, List.cons_append, List.nil_append, pre, eq]⟩
    cases item with
    | tx t writes =>
      apply one (.tx t) rfl
      intro eq
      cases eq
      exact ⟨writes, rfl⟩
    | control v c =>
      cases c with
      | noop | material => exact skip rfl
      | floor t => exact one (.floor t) rfl (by intro eq; cases eq)
      | erase units command =>
        have parts : units.map Retained.Event.erase ++ (rest.map Item.events).flatten =
            before ++ .tx tx :: after := split
        obtain ⟨more, front, back⟩ := behind_tx (fun t member => by
          obtain ⟨_, _, other⟩ := List.mem_map.mp member
          cases other) parts
        obtain ⟨l, w, r, found, pre⟩ := ih back
        refine ⟨.control v (.erase units command) :: l, w, r, congrArg (List.cons _) found, ?_⟩
        show units.map Retained.Event.erase ++ (l.map Item.events).flatten = before
        rw [pre]
        exact front
      | restore a b => exact one (.restore a b) rfl (by intro eq; cases eq)

theorem Valid.reserve_history (valid : Valid p root rs)
    (route : ReserveInputs p root initial cell encode rs) :
    Retained.ReserveHistory p.orders root initial (rs.map Item.events).flatten := by
  refine ⟨valid.serialized, ?_⟩
  intro before t after turn split order
  obtain ⟨left, writes, right, found, pre⟩ := locate_tx split
  subst rs
  obtain ⟨i, input, _, _, made, _⟩ := original valid
  have same : i.turn = turn := by simpa [Producer.orders, input] using order
  obtain ⟨_, _, _, _, _, decision, _⟩ := Retained.judge_append _ _ _ made
  have chosen := (valid.reserve_step route).1
  rw [← same, decision, chosen, pre]

/-- A pending opening from a previous generation, position or timestamp
    cannot be used directly, even if the answer happens to be unchanged. -/
theorem stale_round {s : Retained.State (Option Int64)} {t : Retained.Turn (Option Int64)}
    {r : Retained.Prefetch} (reads : t.reads = some r) (changed : r.cut ≠ t.predecessor) :
    Retained.judge s t ≠ .append tx := by
  intro made
  obtain ⟨actual, used, cut, _⟩ := Retained.ordered_read _ _ _ made
  exact changed ((congrArg Retained.Prefetch.cut (Option.some.inj (reads.symm.trans used))).trans cut)

/-- Re-execution across arbitrarily many puts to other rows. The
    single-put frame law belongs to the store. It must include visibility
    and authority, so a catalog change or an expiry cannot use this rule. -/
theorem unrelated_puts {S : Type} (port : ProgramPort S V) (cell : CounterCell)
    (encode : Int64 → V) (start : S) (writes : List (Core.Op V))
    (frame : ∀ (s : S) table iid span value, (table, iid) ≠ (cell.table, cell.iid) →
      port.counter (port.apply s (.put table iid span value)) cell = port.counter s cell)
    (away : ∀ op ∈ writes, ∃ table iid span value,
      op = .put table iid span value ∧ (table, iid) ≠ (cell.table, cell.iid)) :
    selectReserve cell encode (port.counter (writes.foldl port.apply start) cell) =
      selectReserve cell encode (port.counter start cell) := by
  induction writes generalizing start with
  | nil => rfl
  | cons op rest ih =>
    obtain ⟨table, iid, span, value, rfl, different⟩ := away op (List.mem_cons_self ..)
    rw [List.foldl_cons, ih _ (fun x hx => away x (List.mem_cons_of_mem _ hx)),
      frame _ _ _ _ _ different]

theorem stale_selection_changes (cell : CounterCell) (encode : Int64 → V) :
    selectReserve cell encode (.ok (some 2)) =
      .ok (some 1, [.put cell.table cell.iid cell.valid (encode 1)]) ∧
    selectReserve cell encode (.ok (some 1)) = .ok (none, []) ∧
    selectReserve cell encode (.error (.counterUnavailable cell)) =
      .error (.counterUnavailable cell) := by
  rw [select_opening, select_opening, select_refusal]
  exact ⟨rfl, rfl, rfl⟩

/-- The generic producer can pair a retained empty answer with a put.
    Only the real empty arm has reserve provenance at the floor. -/
theorem empty_arm_control :
    let cell : CounterCell := ⟨⟨"public", "stock"⟩, Vector.replicate 16 1, ⟨0, 1000⟩⟩
    let pred : Retained.Predecessor := ⟨1, 42, 100⟩
    let turn : Retained.Turn (Option Int64) :=
      ⟨request, pred, some ⟨pred, request.slot, [1, 2]⟩, [1, 2], [], 100, 3600, 1000, 45, 120,
        some (.applied none), []⟩
    let record : Retained.Tx (Option Int64) := ⟨request, 45, 120, .applied none, [], 100⟩
    let producer : List (Core.Op Int64) → Producer Int64 (Option Int64) :=
      fun writes => ⟨(42, 100), fun v => if v = 45 then some ⟨turn, writes, 44⟩ else none⟩
    let items : List (Core.Op Int64) → List (Item Int64 (Option Int64) Nat) :=
      fun writes => [.tx record writes]
    let forged : List (Core.Op Int64) := [.put cell.table cell.iid cell.valid 0]
    let start : Retained.State (Option Int64) := Retained.project []
    Valid (producer []) start (items []) ∧ Nonempty (ReserveInputs (producer []) start 1 cell id (items [])) ∧
    Valid (producer forged) start (items forged) ∧
    ¬ Nonempty (ReserveInputs (producer forged) start 1 cell id (items forged)) := by
  intro cell pred turn record producer items forged start
  have valid (writes : List (Core.Op Int64)) : Valid (producer writes) start (items writes) :=
    ⟨⟨rfl, rfl, rfl, rfl⟩, trivial⟩
  refine ⟨valid [], ?_, valid forged, ?_⟩
  · refine ⟨⟨1, 2, (fun k => if k = 1 then some (.inl ()) else
        if k = 2 then some (.inr (cell.table, cell.iid)) else none),
        rfl, rfl, fun _ _ _ _ => .ok (some 1), ?_⟩⟩
    intro left t effects right i split found
    cases left with
    | cons =>
      have size := congrArg List.length split
      simp only [items, List.length_cons, List.length_nil, List.length_append] at size
      omega
    | nil =>
      change [Item.tx record []] = Item.tx t effects :: right at split
      cases split
      change some (Input.mk turn [] 44) = some i at found
      cases found
      refine ⟨List.mem_cons_self .., List.mem_cons_of_mem _ (List.mem_cons_self ..), ?_, ?_⟩
      · intro key value _ opened
        cases opened
        rfl
      · intro r _ _ _
        rw [select_opening]
        exact ⟨rfl, rfl⟩
  · rintro ⟨route⟩
    have wrong := (Valid.reserve_step (xs := []) (ys := []) (tx := record)
      (ops := forged) (valid forged) route).2
    change forged = [] at wrong
    simp [forged] at wrong

/-- Only the first original in a reserve-only epoch writes. Count preceding
    transactions in the event projection, not physical positions or live receipts.
    In particular a later empty application still has an original slot. -/
theorem Valid.reserve_acquisition (valid : Valid p root rs)
    (route : ReserveInputs p root 2 cell encode rs)
    {before after : List (Retained.Event (Option Int64))}
    (split : (rs.map Item.events).flatten = before ++ .tx tx :: after) :
    ((∀ t, Retained.Event.tx t ∉ before) →
      tx.decision = .applied (some 1) ∧
      writesAt tx.request.slot rs = [.put cell.table cell.iid cell.valid (encode 1)]) ∧
    (∀ t, Retained.Event.tx t ∈ before →
      tx.decision = .applied none ∧ writesAt tx.request.slot rs = []) := by
  have opening := Retained.last_unit_prefix (valid.reserve_history route) split
  obtain ⟨left, writes, right, found, pre⟩ := locate_tx split
  subst rs
  obtain ⟨answer, selected⟩ := valid.reserve_step route
  have originalWrites := valid.writes (tx := tx) (ops := writes) (by simp)
  rw [pre] at answer selected
  constructor
  · intro first
    rw [opening.1 first] at answer selected
    exact ⟨answer, originalWrites.trans selected⟩
  · intro t earlier
    rw [opening.2 t earlier] at answer selected
    exact ⟨answer, originalWrites.trans selected⟩

/-- The two original turns used by last_unit_orders, with the actual
    selected lists. The protected point opens at two successive heads.
    Neither a guessed turn result nor a Serialized hypothesis is needed. -/
theorem reserve_race (cell : CounterCell) (reverse : Bool) :
    let winner : UInt8 := if reverse then 4 else 3
    let other : UInt8 := if reverse then 3 else 4
    ∃ (producer : Producer Int64 (Option Int64)) (items : List (Item Int64 (Option Int64) Nat)),
      producer.orders = Retained.raceOrders winner other none ∧
      (items.map Item.events).flatten = Retained.raceEvents winner other none ∧
      Valid producer (Retained.project []) items ∧
      Nonempty (ReserveInputs producer (Retained.project []) 2 cell id items) ∧
      writesAt (Retained.raceRequest winner).slot items =
        [.put cell.table cell.iid cell.valid 1] ∧
      writesAt (Retained.raceRequest other).slot items = [] := by
  intro winner other
  let put : Core.Op Int64 := .put cell.table cell.iid cell.valid 1
  let a : Retained.Tx (Option Int64) := ⟨Retained.raceRequest winner, 3, 3, .applied (some 1), [], 3⟩
  let b : Retained.Tx (Option Int64) := ⟨Retained.raceRequest other, 4, 4, .applied none, [], 4⟩
  let first : Input Int64 (Option Int64) :=
    ⟨Retained.raceTurn winner ⟨1, 2, 2⟩ 3 3 (some 1), [put], 2⟩
  let second : Input Int64 (Option Int64) :=
    ⟨Retained.raceTurn other ⟨1, 3, 3⟩ 4 4 none, [], 3⟩
  let producer : Producer Int64 (Option Int64) :=
    ⟨(2, 2), fun p => if p = 3 then some first else if p = 4 then some second else none⟩
  let items : List (Item Int64 (Option Int64) Nat) := [.tx a [put], .tx b []]
  have valid : Valid producer (Retained.project []) items := by
    cases reverse <;> exact ⟨⟨rfl, rfl, rfl, rfl⟩, ⟨rfl, rfl, rfl, rfl⟩, trivial⟩
  have orders : producer.orders = Retained.raceOrders winner other none := by
    funext pos
    by_cases three : pos = 3
    · simp [Producer.orders, producer, Retained.raceOrders, three, first]
    · by_cases four : pos = 4 <;>
        simp [Producer.orders, producer, Retained.raceOrders, three, four, second]
  suffices supplied : Nonempty (ReserveInputs producer (Retained.project []) 2 cell id items) by
    obtain ⟨route⟩ := supplied
    have win := valid.reserve_acquisition route (tx := a) (before := []) (after := [.tx b]) rfl
    have lose := valid.reserve_acquisition route (tx := b) (before := [.tx a]) (after := []) rfl
    exact ⟨producer, items, orders, rfl, valid, ⟨route⟩,
      (win.1 (by simp)).2, (lose.2 a (List.mem_cons_self ..)).2⟩
  · refine ⟨⟨1, 2, (fun k => if k = 1 then some (.inl ()) else
        if k = 2 then some (.inr (cell.table, cell.iid)) else none),
        rfl, rfl, fun _ cut _ _ => .ok (some (if cut.pos = 2 then 2 else 1)), ?_⟩⟩
    intro left t effects right i split found
    cases left with
    | nil =>
      change [Item.tx a [put], .tx b []] = Item.tx t effects :: right at split
      cases split
      change some first = some i at found
      cases found
      refine ⟨List.mem_cons_self .., List.mem_cons_of_mem _ (List.mem_cons_self ..), ?_, ?_⟩
      · intro key value _ opened
        change (Except.ok (some (2 : Int64)) : Except ProgramRefusal (Option Int64)) = .ok value at opened
        cases opened
        rfl
      · intro r used _ _
        cases used
        rw [select_opening]
        exact ⟨rfl, rfl⟩
    | cons prev rest =>
      cases rest with
      | nil =>
        change [Item.tx a [put], .tx b []] = prev :: Item.tx t effects :: right at split
        cases split
        change some second = some i at found
        cases found
        refine ⟨List.mem_cons_self .., List.mem_cons_of_mem _ (List.mem_cons_self ..), ?_, ?_⟩
        · intro key value _ opened
          change (Except.ok (some (1 : Int64)) : Except ProgramRefusal (Option Int64)) = .ok value at opened
          cases opened
          rfl
        · intro r used _ _
          cases used
          rw [select_opening]
          exact ⟨rfl, rfl⟩
      | cons next rest =>
        have size := congrArg List.length split
        simp only [items, List.length_cons, List.length_nil, List.length_append] at size
        omega

open Retained in
/-- Sibling continuations of the first spend. The refill is a distinct
    admitted put, outside the reserve-only epoch. The ordinary error has
    no retained result. The installed alternative occupies its slot even
    though it contributed no operations. -/
theorem reserve_restock (cell : CounterCell) (reverse : Bool) :
    let winner : UInt8 := if reverse then 4 else 3
    let other : UInt8 := if reverse then 3 else 4
    let machine := stockMachine (project []) 2
    let both := raceEvents winner other none
    let first := both.take 1
    let floor := machine.run first
    let ordinary := runProgram stockPort (.ok (some floor.2))
      (.boundedAdd cell ⟨-1, 1, Int64.maxValue⟩)
    let retry := raceTurn other ⟨1, 3, 3⟩ 4 4 none
    let refill : Tx (Option Int64) := ⟨raceRequest 5, 5, 5, .applied (some 2), [], 5⟩
    let restocked := machine.run (both ++ [.tx refill])
    let earlier := { refill with pos := 4, time := 4, admittedAt := 4 }
    let vacant := machine.run (first ++ [.tx earlier])
    let again := fun actor => raceTurn actor ⟨1, 5, 5⟩ 6 6 (some 1)
    floor.2 = 1 ∧ (machine.run both).2 = floor.2 ∧
    ordinary = .error (.counterOutOfBounds cell) ∧
    judge floor.1 { retry with result := none } = .unrecorded ∧
    observe floor.1 (.retry retry.request) 10 true true = .miss ∧
    judge floor.1 (raceTurn 5 ⟨1, 3, 3⟩ 4 4 (some 2)) = .append earlier ∧
    vacant.2 = 2 ∧
    runProgram stockPort (.ok (some vacant.2)) (.boundedAdd cell ⟨-1, 1, Int64.maxValue⟩) =
      .ok [.put cell.table cell.iid cell.valid 1] ∧
    judge vacant.1 (raceTurn other ⟨1, 4, 4⟩ 5 5 (some 1)) =
      .append ⟨raceRequest other, 5, 5, .applied (some 1), [], 5⟩ ∧
    specializeInventory 2 (fun n => some (decide (1 < n))) = some [false, false, true] ∧
    runProgram stockPort (.ok (some floor.2)) (.inventory cell [false, false, true] 2) = .ok [] ∧
    reserveTurn floor retry = .append ⟨raceRequest other, 4, 4, .applied none, [], 4⟩ ∧
    judge (machine.run both).1 (raceTurn 5 ⟨1, 4, 4⟩ 5 5 (some 2)) = .append refill ∧
    restocked.2 = 2 ∧
    reserveTurn restocked (again winner) = .answer (.original 3 (.applied (some 1))) ∧
    reserveTurn restocked (again other) = .answer (.original 4 (.applied none)) ∧
    reserveTurn restocked (again 3) =
      (if reverse then .answer (.original 4 (.applied none))
       else .answer (.original 3 (.applied (some 1)))) ∧
    judge (step restocked.1 (.floor 14)) (raceTurn 3 ⟨1, 5, 5⟩ 7 15 (some 1)) = .answer .expired ∧
    reserveTurn restocked (again 6) = .append ⟨raceRequest 6, 6, 6, .applied (some 1), [], 6⟩ := by
  cases reverse <;>
    exact ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl,
      rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩

end Reserve

#print axioms reserve_race
#print axioms Valid.reserve_acquisition
#print axioms reserve_restock
#print axioms Valid.reserve_step
#print axioms Valid.reserve_history
#print axioms transaction
#print axioms decoded
#print axioms Valid.serialized
#print axioms original
#print axioms Valid.arm_cut
#print axioms Valid.joint_opening
#print axioms ExampleA.interpreted

end RTDB.System.Multi.Record
