import Std

/-! The unwitnessed read rule in spec/read.allium applies to the answer and every fusion component. -/

namespace RTDB.Read.WireEvidence

def reusable (answer recipe : Nat) (contributors : Bool) : Prop :=
  0 < answer ∨ 0 < recipe ∨ contributors = true

def permitted (unwitnessed recorded : Bool) : Prop :=
  unwitnessed = true → recorded = false

inductive Dependency where
  | derived
  | placeWide
  | unwitnessed

/-- Mode agreement is checked on each stated footprint.
An absent dependency carries no marker and remains subject to structural validation. -/
def footprintPermitted (unwitnessed : Bool) (dependency : Option Dependency) : Prop :=
  match dependency with
  | some .unwitnessed => unwitnessed = true
  | _ => unwitnessed = false

structure Component where
  answer : Nat
  recipe : Nat
  contributors : Bool

/-- The caller projects the answer first, then all its fusion components.
A single reusable component suffices to refuse the entire unwitnessed response. -/
theorem every_component_empty (parts : List Component) (recorded : Bool)
    (projection : recorded = true ↔ ∃ p ∈ parts, reusable p.answer p.recipe p.contributors)
    (accepted : permitted true recorded) :
    ∀ p ∈ parts, p.answer = 0 ∧ p.recipe = 0 ∧ p.contributors = false := by
  intro p member
  have empty : ¬ reusable p.answer p.recipe p.contributors := by
    intro evidence
    have present := projection.mpr ⟨p, member, evidence⟩
    exact Bool.noConfusion (present.symm.trans (accepted rfl))
  cases h : p.contributors <;> simp [reusable, h] at empty ⊢ <;> omega

/-- A page accepted for an unwitnessed read cannot present a record or a place-wide dependency.
An answer with no footprints still has to satisfy the record rule. -/
theorem unwitnessed_answer (parts : List Component) (recorded : Bool) (footprints : List (Option Dependency))
    (projection : recorded = true ↔ ∃ p ∈ parts, reusable p.answer p.recipe p.contributors)
    (accepted : permitted true recorded)
    (agreement : ∀ d ∈ footprints, footprintPermitted true d) :
    (∀ p ∈ parts, p.answer = 0 ∧ p.recipe = 0 ∧ p.contributors = false) ∧
    (∀ d ∈ footprints, d = some .unwitnessed) := by
  refine ⟨every_component_empty parts recorded projection accepted, ?_⟩
  intro d member
  have mark := agreement d member
  cases d with
  | none => simp [footprintPermitted] at mark
  | some dep => cases dep <;> simp [footprintPermitted] at mark ⊢

/-- At the slice boundary both the wire width and the remaining length are representable. -/
def frameFits (width available : Nat) : Prop := width ≤ available

theorem consecutive_frames (first second available : Nat) :
    (frameFits first available ∧ frameFits second (available - first)) ↔
      first + second ≤ available := by
  unfold frameFits
  omega

/-- The descriptor walk bounds both the received bytes and the decoded allocation. -/
def decoderBudget (tooMany : Bool) (frame memory : Nat) : Prop :=
  tooMany = false ∧ frame ≤ 67108864 ∧ memory ≤ 134217728

def committedPage (complete speculative audit : Bool) (answers : Nat) : Prop :=
  complete = true ∧ speculative = false ∧ audit = false ∧ answers = 1

def scanWindow (strictScan hasWindow : Bool) : Prop :=
  strictScan = true → hasWindow = true

def exactSealRequired (asked : Bool) (position : Option Nat) (strictScan : Bool) : Prop :=
  asked = true ∧ position ≠ some 0 ∧ strictScan = false

inductive SealOffer where
  | absent
  | covering
  | batch (genesisBytes : Nat)

/-- This checks the carrier. The caller separately verifies the batch and its span. -/
def sealPermitted (wantsExact : Bool) (offer : SealOffer) : Prop :=
  match offer with
  | .absent | .covering => wantsExact = false
  | .batch bytes => wantsExact = true ∧ 0 < bytes

theorem requested_batch {position : Nat} {offer : SealOffer} (positive : position ≠ 0)
    (checked : exactSealRequired true (some position) false → sealPermitted true offer) :
    (∃ n, offer = .batch n ∧ 0 < n) ∧ ¬ sealPermitted false offer := by
  have admitted := checked (by simp [exactSealRequired, positive])
  cases offer <;> simp_all [sealPermitted]

def terminalRead (complete strictScan : Bool) : Prop :=
  complete = true ∨ strictScan = true

/-- Every continuing page with a requested non-genesis cut still owes its exact seal.
A strict scan may stop on an incomplete page only with its window. -/
theorem read_page_obligations {asked strictScan hasWindow complete : Bool} {position : Option Nat}
    (checked : scanWindow strictScan hasWindow) :
    (strictScan = true → hasWindow = true ∧ terminalRead complete strictScan ∧
      ¬ exactSealRequired asked position strictScan) ∧
    (¬ terminalRead complete strictScan → complete = false ∧
      (exactSealRequired asked position strictScan ↔ asked = true ∧ position ≠ some 0)) := by
  cases strictScan <;> cases complete <;> simp_all [scanWindow, terminalRead, exactSealRequired]

def familyToken (bytes maximum : Nat) : Prop := 1 ≤ bytes ∧ bytes ≤ maximum

def familyResume (queries : Nat) (hasSection family : Bool) : Prop :=
  queries = 1 ∧ hasSection = false ∧ family = true

/-- In the family branch the only removable bytes are the token field and the growth of
the two enclosing length delimiters. All other received bytes stay charged. -/
theorem family_budget {queries token maximum frame field scanGrowth queryGrowth credit envelope allowance : Nat}
    {hasSection family : Bool}
    (eligible : credit = 0 ∨ (familyResume queries hasSection family ∧ familyToken token maximum ∧
      credit = field + scanGrowth + queryGrowth))
    (charged : frame - credit ≤ envelope) (bounded : credit ≤ allowance) (extra : envelope < frame) :
    queries = 1 ∧ hasSection = false ∧ family = true ∧ 0 < token ∧ token ≤ maximum ∧
      frame ≤ envelope + field + scanGrowth + queryGrowth ∧ frame ≤ envelope + allowance := by
  obtain ⟨⟨one, noSection, shape⟩, ⟨positive, fits⟩, exactCredit⟩ := eligible.resolve_left (by omega)
  exact ⟨one, noSection, shape, by omega, fits, by omega, by omega⟩

def sectionCredit (token maximum : Nat) (database : Option Nat) : Prop :=
  0 < token ∧ token ≤ maximum ∧ database = some 16

theorem section_budget {token maximum frame credit envelope allowance : Nat} {database : Option Nat}
    (eligible : credit = 0 ∨ sectionCredit token maximum database)
    (charged : frame - credit ≤ envelope) (bounded : credit ≤ allowance)
    (extra : envelope < frame) :
    database = some 16 ∧ 0 < token ∧ token ≤ maximum ∧ frame ≤ envelope + allowance := by
  have valid := eligible.resolve_left (by omega)
  exact ⟨valid.2.2, valid.1, valid.2.1, by omega⟩

def addressed (received requested : List UInt8) : Prop :=
  requested.length = 16 ∧ received = requested

def addressedOutcome (received requested : List UInt8) (present : Bool) : Prop :=
  addressed received requested ∧ present = true

def exactCut (database request : List UInt8) (position requested : Nat) (timed : Bool) : Prop :=
  addressed database request ∧ position = requested ∧ (position = 0 → timed = false)

/-- The envelope and cut are independently addressed.
An outcome from one database cannot authorize a cut from another, even at genesis. -/
theorem addressed_selection {received database request : List UInt8} {position requested : Nat}
    {present timed : Bool}
    (outcome : addressedOutcome received request present)
    (cut : exactCut database request position requested timed) :
    present = true ∧ received = database ∧ database = request ∧ received.length = 16 ∧
      position = requested ∧ (requested = 0 → timed = false) := by
  obtain ⟨⟨width, outer⟩, supplied⟩ := outcome
  obtain ⟨⟨_, inner⟩, selected, genesis⟩ := cut
  exact ⟨supplied, outer.trans inner.symm, inner, outer.symm ▸ width, selected,
    fun zero => genesis (selected.trans zero)⟩

#print axioms addressed_selection

def primaryPayload (bytes : Nat) (rankedResume rankedMeta : Bool) : Prop :=
  0 < bytes ∧ rankedResume = false ∧ rankedMeta = false

def knownOpening (certificate : Option Bool) : Prop := certificate ≠ some false

/-- Project the two custody arms separately.
A page without either arm, or with both, supplies no usable observation. -/
def pageEvidence (certificate : Option Bool) (position : Nat) (version through : Option Nat) : Prop :=
  knownOpening certificate ∧
    ((version ≠ none ∧ through = none) ∨
      (version = none ∧ ∃ looked, through = some looked ∧ position ≤ looked))

theorem selected_absence {database request : List UInt8} {position requested : Nat}
    {timed : Bool} {certificate : Option Bool} {through : Option Nat}
    (cut : exactCut database request position requested timed)
    (evidence : pageEvidence certificate position none through) :
    knownOpening certificate ∧ ∃ looked, through = some looked ∧ requested ≤ looked := by
  obtain ⟨_, selected, _⟩ := cut
  subst requested
  simpa [pageEvidence] using evidence

#print axioms selected_absence

/-- A PrimaryRows refusal cannot acknowledge an order, a recorded cut or completed work. -/
def refusedRead (effect : Int) (recorded : Bool) (work : Nat) : Prop :=
  effect = 1 ∧ recorded = false ∧ work = 0

/-- A refusal may precede the read.
When present, the observation must open at the empty cut. -/
def refusalEvidence (missing : Bool) (version through : Option Nat) : Prop :=
  if missing then version = none ∧ through = none
  else pageEvidence none 0 version through

inductive BoundKind where
  | unknown
  | pageBytes
  | other
  deriving DecidableEq

def ordinaryBound (kind : BoundKind) (coordinate : Bool) : Prop :=
  kind ≠ .unknown ∧ coordinate = false

/-- The two ordinary byte bounds in Data.Refusal.LimitKind. -/
def pageBound (kind : Int) : Prop := kind = 4 ∨ kind = 18

theorem ordinary_retry_evidence {kind : BoundKind} {tag : Int} {coordinate missing : Bool}
    {version through : Option Nat}
    (ordinary : ordinaryBound kind coordinate)
    (custody : refusalEvidence missing version through)
    (retry : pageBound tag) :
    coordinate = false ∧ (tag = 4 ∨ tag = 18) ∧
      (missing = true ∨ pageEvidence none 0 version through) := by
  refine ⟨ordinary.2, retry, ?_⟩
  cases missing with
  | true => exact Or.inl rfl
  | false => exact Or.inr custody

#print axioms ordinary_retry_evidence

theorem smaller_page_keeps_read_only {effect kind : Int} {work : Nat} {recorded : Bool}
    (envelope : refusedRead effect recorded work)
    (limit : pageBound kind) :
    effect = 1 ∧ recorded = false ∧ work = 0 ∧ (kind = 4 ∨ kind = 18) := by
  obtain ⟨unused, noCut, noWork⟩ := envelope
  exact ⟨unused, noCut, noWork, limit⟩

#print axioms smaller_page_keeps_read_only

def erasureName (code : Option (List UInt8)) (erased : List UInt8) : Prop :=
  code = some erased

inductive ReadRoute where
  | unavailable
  | storage
  | messageSize
  | erased
  | other
  deriving DecidableEq

/-- Selection and work failures take precedence over a forwarded producer diagnostic. -/
def statusRoute (lost exhausted large : Bool) (code : Option (List UInt8)) (erased : List UInt8) : ReadRoute :=
  if lost then .unavailable
  else if exhausted then .storage
  else if large then .messageSize
  else if code = some erased then .erased
  else .other

theorem erasure_requires_name (lost exhausted large : Bool) (code : Option (List UInt8)) (erased : List UInt8) :
    statusRoute lost exhausted large code erased = .erased ↔
      lost = false ∧ exhausted = false ∧ large = false ∧ erasureName code erased := by
  cases lost <;> cases exhausted <;> cases large <;> by_cases he : code = some erased <;>
    simp [statusRoute, erasureName, he]

theorem storage_excludes_message_limit (code : Option (List UInt8)) (erased : List UInt8) :
    statusRoute false true false code erased ≠ statusRoute false false true code erased := by
  simp [statusRoute]

#print axioms erasure_requires_name
#print axioms storage_excludes_message_limit

def cursorShape (arity bytes : Nat) (timed : Bool) : Prop :=
  0 < bytes ∧ arity = (if timed then 2 else 1)

/-- The outer option on the timestamp records whether its tag was legal.
An absent field is legal, unlike a present integer with the same bits. -/
def cursorPosition (arity : Nat) (key : Option (List UInt8)) (tail : Option (Option Int)) :
    Option (List UInt8 × Option Int) :=
  match key, tail with
  | some bytes, some time =>
    if 0 < bytes.length ∧ arity = (if time.isSome then 2 else 1) then some (bytes, time) else none
  | _, _ => none

/-- Opening and reissuing a cursor are inverse on exactly the canonical fields. -/
theorem cursor_fields (arity : Nat) (key : Option (List UInt8)) (tail : Option (Option Int))
    (bytes : List UInt8) (time : Option Int) :
    cursorPosition arity key tail = some (bytes, time) ↔
      key = some bytes ∧ tail = some time ∧ cursorShape arity bytes.length time.isSome := by
  constructor
  · intro opened
    cases key with
    | none => simp [cursorPosition] at opened
    | some received =>
      cases tail with
      | none => simp [cursorPosition] at opened
      | some stamp =>
        simp only [cursorPosition] at opened
        by_cases h : 0 < received.length ∧ arity = (if stamp.isSome then 2 else 1)
        · rw [ite_eq_left h] at opened
          cases opened
          exact ⟨rfl, rfl, h⟩
        · rw [ite_eq_right h] at opened
          cases opened
  · rintro ⟨rfl, rfl, shape⟩
    unfold cursorShape at shape
    simp only [cursorPosition, ite_eq_left shape]

#print axioms cursor_fields

/-- The storage key comparison takes precedence over signed valid time, even at its limits. -/
def afterKey (greater equal : Bool) (previous next : Option Int) : Prop :=
  match previous, next with
  | none, none => greater = true
  | some a, some b => greater = true ∨ (equal = true ∧ a < b)
  | _, _ => False

theorem continuation_shape {n m left right : Nat} {greater equal : Bool} {x y : Option Int}
    (first : cursorShape n left x.isSome) (second : cursorShape m right y.isSome)
    (progress : afterKey greater equal x y) :
    n = m ∧ 0 < left ∧ 0 < right := by
  cases x <;> cases y <;> simp [cursorShape, afterKey] at first second progress <;> omega

theorem same_key_requires_later_time {x y : Option Int}
    (progress : afterKey false true x y) :
    ∃ a b, x = some a ∧ y = some b ∧ a < b := by
  cases x <;> cases y <;> simp [afterKey] at progress ⊢ <;> assumption

/-- Every part of an admitted frame fits separately.
A repeated field that exceeds its limit in either part cannot be hidden by a smaller sibling. -/
theorem child_budget {left right : Bool} {frame memory childFrame childMemory : Nat}
    (whole : decoderBudget (left || right) frame memory)
    (wire : childFrame ≤ frame) (allocation : childMemory ≤ memory) :
    decoderBudget right childFrame childMemory := by
  obtain ⟨counts, bytes, space⟩ := whole
  refine ⟨?_, Nat.le_trans wire bytes, Nat.le_trans allocation space⟩
  cases right <;> simp_all

/-- On a PrimaryRows page neither an extra answer nor either ranked field can supply a second cursor. -/
theorem one_primary_answer {complete speculative audit rankedResume rankedMeta : Bool} {answers bytes : Nat}
    (page : committedPage complete speculative audit answers)
    (rows : primaryPayload bytes rankedResume rankedMeta) :
    answers = 1 ∧ 0 < bytes ∧ (speculative || audit || rankedResume || rankedMeta) = false := by
  obtain ⟨_, hs, ha, count⟩ := page
  obtain ⟨positive, hr, hm⟩ := rows
  exact ⟨count, positive, by simp [hs, ha, hr, hm]⟩

/-- The Rows arm must be present. Its IPC bytes and its evidence mode are independent checks. -/
def witnessedPayload (witnessed : Bool) (bytes : Option Nat) (rankedResume rankedMeta : Bool) : Prop :=
  witnessed = true ∧ ∃ n, bytes = some n ∧ primaryPayload n rankedResume rankedMeta

/-- Apply the footprint check to any stated dependency, including the summary. -/
theorem usable_primary {complete speculative audit witnessed rankedResume rankedMeta : Bool}
    {answers : Nat} {bytes : Option Nat} (dependency : Option Dependency)
    (page : committedPage complete speculative audit answers)
    (rows : witnessedPayload witnessed bytes rankedResume rankedMeta)
    (checked : witnessed = true → footprintPermitted false dependency) :
    answers = 1 ∧ (∃ n, bytes = some n ∧ 0 < n) ∧
      (speculative || audit || rankedResume || rankedMeta) = false ∧ dependency ≠ some .unwitnessed := by
  obtain ⟨agreement, n, stated, payload⟩ := rows
  obtain ⟨count, positive, flags⟩ := one_primary_answer page payload
  refine ⟨count, ⟨n, stated, positive⟩, flags, ?_⟩
  intro marked
  have allowed := checked agreement
  simp [marked, footprintPermitted] at allowed

#print axioms usable_primary

theorem framed_child_budget {left right : Bool} {frame memory width remaining childMemory : Nat}
    (whole : decoderBudget (left || right) frame memory)
    (tail : remaining ≤ frame) (fits : frameFits width remaining)
    (allocation : childMemory ≤ memory) : decoderBudget right width childMemory :=
  child_budget whole (Nat.le_trans fits tail) allocation

/-- A repeated tag spends an occurrence even when the child body is empty.
The machine counter saturates before the rule compares it with the field limit. -/
def nextExceeds (prior most ceiling : Nat) : Prop := most < min (prior + 1) ceiling

theorem counted_child_budget {left over : Bool} {frame memory width remaining childMemory prior most ceiling : Nat}
    (whole : decoderBudget (left || over) frame memory)
    (tail : remaining ≤ frame) (fits : frameFits width remaining)
    (allocation : childMemory ≤ memory)
    (flag : over = true ↔ nextExceeds prior most ceiling) (bounded : most < ceiling) :
    prior < most ∧ decoderBudget over width childMemory := by
  have child := framed_child_budget whole tail fits allocation
  refine ⟨?_, child⟩
  apply Nat.lt_of_not_ge
  intro full
  have stopped := flag.mpr (Nat.lt_min.mpr ⟨by omega, bounded⟩)
  exact Bool.noConfusion (child.1.symm.trans stopped)

#print axioms counted_child_budget
#print axioms consecutive_frames
#print axioms framed_child_budget
#print axioms child_budget
#print axioms one_primary_answer
#print axioms continuation_shape
#print axioms same_key_requires_later_time

namespace Pending

/-- Only the writer's own cut requires its exact opening. A prior database
supplies a birth proof. An empty prefix and a restricted page have neither. -/
inductive Origin where
  | hidden | empty | inherited | exact
  deriving DecidableEq

def classify (position : Option Nat) (birth terminal restores dues : Bool) : Option Origin :=
  match position with
  | none => if birth || terminal || restores then none else some .hidden
  | some 0 => if birth || dues then none else some .empty
  | some (_ + 1) => if birth then some .inherited else some .exact

theorem restricted (birth terminal restores dues : Bool) :
    classify none birth terminal restores dues = some .hidden ↔
      birth = false ∧ terminal = false ∧ restores = false := by
  cases birth <;> cases terminal <;> cases restores <;> simp [classify]

theorem exact_iff (position : Option Nat) (birth terminal restores dues : Bool) :
    classify position birth terminal restores dues = some .exact ↔
      (∃ n, position = some (n + 1)) ∧ birth = false := by
  cases position with
  | none => cases birth <;> cases terminal <;> cases restores <;> simp [classify]
  | some n => cases n <;> cases birth <;> cases dues <;> simp [classify]

#print axioms restricted
#print axioms exact_iff

end Pending

/-- The projections used by typed read admission. Eligibility already includes request mode.
An early page can stop before its replay bound can be expressed. -/
def recordPair (eligible early token recipe : Bool) : Prop :=
  token = recipe ∧ (token = true → eligible = true) ∧
  (eligible = true → early = false → token = true)

theorem complete_pair (eligible token recipe : Bool) :
    recordPair eligible false token recipe ↔ token = eligible ∧ recipe = eligible := by
  cases eligible <;> cases token <;> cases recipe <;> simp [recordPair]

def selected (same : Bool) (exact least : Option Nat) (position : Nat) : Prop :=
  same = true ∧ (∀ p, exact = some p → p = position) ∧
    (∀ p, least = some p → p ≤ position)

theorem exact_pins (same : Bool) (p q : Nat) :
    selected same (some p) none q ↔ same = true ∧ p = q := by
  simp [selected]

#print axioms complete_pair
#print axioms exact_pins

def joinRead (queries : Nat) (unwitnessed report pageLimit speculative : Bool) : Prop :=
  queries = 0 ∧ unwitnessed = true ∧ report = false ∧ pageLimit = false ∧ speculative = false

theorem join_excludes_records {queries : Nat} {unwitnessed report pageLimit speculative recorded : Bool}
    (join : joinRead queries unwitnessed report pageLimit speculative)
    (mode : permitted unwitnessed recorded) : recorded = false :=
  mode join.2.1

end RTDB.Read.WireEvidence
