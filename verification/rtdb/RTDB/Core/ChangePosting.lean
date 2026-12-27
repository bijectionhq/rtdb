import Std

set_option autoImplicit false

/-!
# Mandatory typed change posting

The change index stores the row identity, including on deletion and erasure.
The constructor is characterized by the postcondition of the Rust row entry
producer, independently of any seek or conflict judgment.
-/

namespace RTDB.Core.ChangePosting

abbrev Bytes := List UInt8

def ordered : Bytes → Bytes
  | [] => [0, 1]
  | b :: rest => if b = 0 then 0 :: 255 :: ordered rest else b :: ordered rest

def unsigned : Nat → Nat → Bytes
  | 0, _ => []
  | n + 1, p => unsigned n (p / 256) ++ [UInt8.ofNat (p % 256)]

def stamp := unsigned 8

def key (place : Bytes) (position : Nat) (id : Bytes) : Bytes :=
  ordered place ++ (stamp position ++ id)

/-- The ordered place ends before the first byte of the row id. -/
def rowKey (place id : Bytes) : Bytes := ordered place ++ id

/-- The envelope charges two bytes for each escaped zero and one for any other byte. -/
def prefixBytes : Bytes → Nat
  | [] => 0
  | b :: rest => (if b = 0 then 2 else 1) + prefixBytes rest

theorem ordered_length (place : Bytes) : (ordered place).length = prefixBytes place + 2 := by
  induction place with
  | nil => rfl
  | cons b rest ih =>
    by_cases zero : b = 0 <;> simp [ordered, prefixBytes, zero, ih] <;> omega

theorem rowKey_length (place id : Bytes) :
    (rowKey place id).length = prefixBytes place + 2 + id.length := by
  rw [rowKey, List.length_append, ordered_length]

private theorem first_byte (x : UInt8) (xs suffix : Bytes) :
    (ordered (x :: xs) ++ suffix).head? = some x := by
  by_cases zero : x = 0 <;> simp [ordered, zero]

theorem row_key_names_one_row {place other id second : Bytes}
    (same : rowKey place id = rowKey other second) : place = other ∧ id = second := by
  unfold rowKey at same
  have distinct : (1 : UInt8) ≠ 255 := by decide
  induction place generalizing other with
  | nil =>
    cases other with
    | nil => simpa [ordered] using same
    | cons y ys =>
      by_cases zero : y = 0
      · simp [ordered, zero, distinct] at same
      · simp [ordered, zero, Ne.symm zero] at same
  | cons x xs ih =>
    cases other with
    | nil =>
      by_cases zero : x = 0
      · simp [ordered, zero, Ne.symm distinct] at same
      · simp [ordered, zero] at same
    | cons y ys =>
      have heads := congrArg List.head? same
      rw [first_byte, first_byte] at heads
      have eq := Option.some.inj heads
      subst y
      have tail : ordered xs ++ id = ordered ys ++ second := by
        by_cases zero : x = 0 <;> simpa [ordered, zero] using same
      obtain ⟨places, ids⟩ := ih tail
      exact ⟨congrArg (List.cons x) places, ids⟩

/-- The place range holds precisely the storage keys of some row at that place. -/
def IsAt (stored place : Bytes) : Prop := ∃ id : Bytes, stored = rowKey place id

theorem isAt_rowKey_iff {place other id : Bytes} :
    IsAt (rowKey other id) place ↔ place = other := by
  constructor
  · rintro ⟨second, same⟩
    exact (row_key_names_one_row same.symm).1
  · rintro rfl
    exact ⟨id, rfl⟩

/-- `posted` is the change entry's key for the row at storage key `stored`. -/
def ChangeOf (stored : Bytes) (position : Nat) (posted : Bytes) : Prop :=
  ∃ place id : Bytes, stored = rowKey place id ∧ posted = key place position id

/-- Behind each changed row of a batch lies an entry that puts its change. `rows` has the storage key of the row that each
step changes, and `puts` the key and the row of each entry put. -/
def EveryRowPosted (rows : List (Option Bytes)) (puts : List (Option (Bytes × Bytes))) (position : Nat) : Prop :=
  ∀ (i : Nat) (stored : Bytes), rows[i]? = some (some stored) →
    ∃ (j : Nat) (posted : Bytes), i < j ∧ puts[j]? = some (some (posted, stored)) ∧ ChangeOf stored position posted

variable {Table : Type}

structure Put (Table : Type) where
  index : Table
  key : Bytes
  row : Bytes
  place : Bytes

def make (changes : Table) (place : Bytes) (position : Nat) (id storageKey : Bytes) : Put Table :=
  ⟨changes, key place position id, storageKey, place⟩

def published (changes : Table) (place : Bytes) (position : Nat) (id storageKey : Bytes)
    (index : Table) (posted row atPlace : Bytes) : Prop :=
  (⟨index, posted, row, atPlace⟩ : Put Table) = make changes place position id storageKey

theorem published_iff (changes : Table) (place : Bytes) (position : Nat) (id storageKey : Bytes)
    (index : Table) (posted row atPlace : Bytes) :
    published changes place position id storageKey index posted row atPlace ↔
      index = changes ∧ posted = key place position id ∧ row = storageKey ∧ atPlace = place := by
  simp [published, make]

/-- The mandatory projection of the indexed edits that a batch takes.
Place, expiry and unit entries do not participate in this projection. -/
structure Edit (Table : Type) where
  changes : Table
  place : Bytes
  position : Nat
  id : Bytes
  storageKey : Bytes

def Edit.post (e : Edit Table) : Put Table :=
  make e.changes e.place e.position e.id e.storageKey

theorem batch_posts_each (edits : List (Edit Table)) (e : Edit Table) (member : e ∈ edits) :
    ∃ p ∈ edits.map Edit.post, published e.changes e.place e.position e.id e.storageKey
      p.index p.key p.row p.place :=
  ⟨e.post, List.mem_map.mpr ⟨e, member, rfl⟩, rfl⟩

/-- One guard, including its original basis. Row denotes the complete decoded
image including identity, scope label, payload and both endpoints.
Only a previously emitted slice can be reused as a before-image. -/
inductive Summary {Row : Type} (since : Nat) :
    List (Nat × Row) → List (Nat × Row) → Prop where
  | empty : Summary (Row := Row) since [] []
  | emit {full kept : List (Nat × Row)} {pos : Nat} {row : Row} : Summary since full kept →
      Summary since ((pos, row) :: full) ((pos, row) :: kept)
  | reuse {full kept : List (Nat × Row)} {pos old : Nat} {row : Row} : Summary since full kept →
      (old, row) ∈ kept → since < old → old ≤ pos →
      Summary since ((pos, row) :: full) kept

variable {Row : Type} {since : Nat} {full kept : List (Nat × Row)}

def seen (since through : Nat) (select : Row → Prop) (images : List (Nat × Row)) : Prop :=
  ∃ pos row, (pos, row) ∈ images ∧ since < pos ∧ pos ≤ through ∧ select row

private theorem seen_cons (through pos : Nat) (select : Row → Prop) (row : Row) :
    seen since through select ((pos, row) :: full) ↔
      (since < pos ∧ pos ≤ through ∧ select row) ∨ seen since through select full := by
  constructor
  · rintro ⟨p, r, mem, after, before, hit⟩
    rcases List.mem_cons.mp mem with eq | tail
    · cases eq
      exact .inl ⟨after, before, hit⟩
    · exact .inr ⟨p, r, tail, after, before, hit⟩
  · rintro (⟨after, before, hit⟩ | ⟨p, r, mem, after, before, hit⟩)
    · exact ⟨pos, row, List.mem_cons_self, after, before, hit⟩
    · exact ⟨p, r, List.mem_cons_of_mem _ mem, after, before, hit⟩

/-- Applies also to the unreadable-candidate test before predicate matching. -/
theorem Summary.seen_iff (summary : Summary since full kept) (through : Nat) (select : Row → Prop) :
    seen since through select full ↔ seen since through select kept := by
  induction summary with
  | empty => rfl
  | emit _ ih => rw [seen_cons, seen_cons, ih]
  | reuse _ recorded after ordered ih =>
    rw [seen_cons, ih]
    exact ⟨fun h => h.elim (fun hit =>
      ⟨_, _, recorded, after, Nat.le_trans ordered hit.2.1, hit.2.2⟩) id, Or.inr⟩

def firstMatch (since pos : Nat) (select : Row → Prop) (images : List (Nat × Row)) : Prop :=
  seen since pos select images ∧ ¬ seen since (pos - 1) select images

theorem Summary.first_iff (summary : Summary since full kept) (pos : Nat) (select : Row → Prop) :
    firstMatch since pos select full ↔ firstMatch since pos select kept := by
  unfold firstMatch
  rw [summary.seen_iff pos, summary.seen_iff (pos - 1)]

/-- A put and its subsequent removal. Advancing the basis invalidates the reuse. -/
theorem later_read_needs_removal :
    Summary 3 [(5, true), (4, true)] [(4, true)] ∧
    ¬ Summary 4 [(5, true), (4, true)] [(4, true)] := by
  constructor
  · exact .reuse (.emit .empty) List.mem_cons_self (by decide) (by decide)
  · intro summary
    have hit : seen 4 5 (fun row => row = true) [(5, true), (4, true)] :=
      ⟨5, true, List.mem_cons_self, by decide, by decide, rfl⟩
    obtain ⟨p, r, mem, after, _⟩ := (summary.seen_iff 5 (fun row => row = true)).mp hit
    have eq : p = 4 := congrArg Prod.fst (List.mem_singleton.mp mem)
    omega

/-- Each element is a whole commit with all signs and carries at its version.
Before the common boundary even a stateful matcher sees the identical input
prefix. No cancellation or monotonicity of the matcher's state is required. -/
theorem matcher_prefix {State : Type} (step : State → Nat × Row → State)
    (initial : State) (commits : List (Nat × Row)) (cut stop : Nat) (early : cut < stop) :
    ((commits.takeWhile fun c => decide (c.1 < stop)).takeWhile fun c => decide (c.1 ≤ cut)).foldl step initial =
      (commits.takeWhile fun c => decide (c.1 ≤ cut)).foldl step initial := by
  induction commits generalizing initial with
  | nil => rfl
  | cons c rest ih =>
    by_cases included : c.1 ≤ cut
    · have kept : c.1 < stop := Nat.lt_of_le_of_lt included early
      simpa [List.takeWhile, included, kept] using ih (step initial c)
    · by_cases kept : c.1 < stop <;> simp [List.takeWhile, included, kept]

/-- At every judged prefix, the first router or corpus epoch change subsumes
all later signed matches, including ties. Absent channels can be represented
by a position beyond the held head. No predicate on the other reader is used. -/
theorem Summary.bounded_seen (summary : Summary since full kept)
    (router epoch through : Nat) (select : Row → Prop) :
    (seen since through select full ∨ router ≤ through ∨ epoch ≤ through) ↔
      (seen since through select (kept.filter fun edit => decide (edit.1 < min router epoch)) ∨
        min router epoch ≤ through) := by
  rw [summary.seen_iff through]
  constructor
  · rintro (⟨p, row, mem, after, before, hit⟩ | side)
    · by_cases early : p < min router epoch
      · exact Or.inl ⟨p, row, List.mem_filter.mpr ⟨mem, decide_eq_true early⟩, after, before, hit⟩
      · exact Or.inr (by omega)
    · exact Or.inr (by omega)
  · rintro (⟨p, row, mem, after, before, hit⟩ | side)
    · exact Or.inl ⟨p, row, (List.mem_filter.mp mem).1, after, before, hit⟩
    · exact Or.inr (by omega)

/-- A guard needs the first position. A live reader asks whether its own
selection was touched by the judged cut. The same retained history answers
both questions even when their selections differ. -/
theorem Summary.two_readers (summary : Summary since full kept)
    (router epoch pos through : Nat) (guard live : Row → Prop) :
    let bounded := kept.filter fun edit => decide (edit.1 < min router epoch)
    let original := fun cut test => seen since cut test full ∨ router ≤ cut ∨ epoch ≤ cut
    let retained := fun cut test => seen since cut test bounded ∨ min router epoch ≤ cut
    ((original pos guard ∧ ¬ original (pos - 1) guard) ∧ original through live) ↔
      ((retained pos guard ∧ ¬ retained (pos - 1) guard) ∧ retained through live) := by
  exact and_congr (and_congr (summary.bounded_seen router epoch pos guard)
    (not_congr (summary.bounded_seen router epoch (pos - 1) guard)))
    (summary.bounded_seen router epoch through live)

/-- The absorption cut may drop the live mark only once the installed
table flush covers the cut. Before installation the old live mark remains. -/
theorem absorption_preserves_candidate (live flushed cut : Nat)
    (installed : cut ≤ flushed) :
    (since < live ∨ since < flushed) ↔
      (since < (if live ≤ cut then 0 else live) ∨ since < flushed) := by
  split <;> omega

/-- A live write is covered by the table's last write, an absorbed
write by its flush cut. An overlay has neither bound and forces a read.
The bound is on all physical writes, before scope or phase selection. -/
theorem router_candidates {Event : Type} (events : List (Nat × Event))
    (live flushed through : Nat) (overlay : Bool) (select : Event → Prop)
    (covered : ∀ e ∈ events, e.1 ≤ live ∨ e.1 ≤ flushed ∨ overlay = true) :
    seen since through select events ↔
      ((since < live ∨ since < flushed ∨ overlay = true) ∧ seen since through select events) := by
  refine ⟨fun hit => ⟨?_, hit⟩, And.right⟩
  obtain ⟨p, row, mem, after, _⟩ := hit
  rcases covered (p, row) mem with h | h | h
  · exact .inl (Nat.lt_of_lt_of_le after h)
  · exact .inr (.inl (Nat.lt_of_lt_of_le after h))
  · exact .inr (.inr h)

/-- The feed and each judge may use different scope tests. At every
prefix both router sources can be gated independently, leaving selected
epoch changes and the reader's clock obligation intact. -/
theorem Summary.router_window {Event : Type} (summary : Summary since full kept)
    (life models : List (Nat × Event)) (ll lf ml mf through : Nat)
    (lo mo : Bool) (rows : Row → Prop) (transition calibration : Event → Prop)
    (other : Prop)
    (lc : ∀ e ∈ life, e.1 ≤ ll ∨ e.1 ≤ lf ∨ lo = true)
    (mc : ∀ e ∈ models, e.1 ≤ ml ∨ e.1 ≤ mf ∨ mo = true) :
    (seen since through rows full ∨ seen since through transition life ∨
      seen since through calibration models ∨ other) ↔
    (seen since through rows kept ∨
      ((since < ll ∨ since < lf ∨ lo = true) ∧ seen since through transition life) ∨
      ((since < ml ∨ since < mf ∨ mo = true) ∧ seen since through calibration models) ∨ other) :=
  or_congr (summary.seen_iff through rows)
    (or_congr (router_candidates life ll lf through lo transition lc)
      (or_congr (router_candidates models ml mf through mo calibration mc) Iff.rfl))

theorem calibration_without_lifecycle :
    ¬ seen 3 4 (fun _ : Bool => True) [] ∧
      seen 3 4 (fun calibrated => calibrated = true) [(4, true)] := by
  constructor
  · simp [seen]
  · exact ⟨4, true, List.mem_cons_self, by decide, by decide, rfl⟩

end RTDB.Core.ChangePosting
