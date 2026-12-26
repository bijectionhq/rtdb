import Std

/-! A placed read authenticates a binding for each original query.
The scope and cut predicates concern the fields of the statement after signature verification. -/

namespace RTDB.Read.SelectionBinding

def signerScope (cell pool : Bool) (activation selected : Nat) : Prop :=
  cell = true ∧ pool = true ∧ activation = selected

def namedCut (width : Nat) (position : Option Nat) (version : Nat) : Prop :=
  width = 16 ∧ position = some version

def sameCut (held asked : List UInt8) (stored requested : Option Nat)
    (signedTime askedTime : Option Int) : Prop :=
  held = asked ∧ stored = requested ∧ signedTime = askedTime

def sameDigest (signed computed : Vector UInt8 32) : Prop := signed = computed

/-- Opening the original certificate at a named cut fixes the database, version and optional time.
The comparison concerns the digest bytes and makes no claim about injectivity of the digest. -/
theorem reopened_selection {held asked : List UInt8} {stored requested : Option Nat}
    {signedTime askedTime : Option Int} {version : Nat} {signed computed : Vector UInt8 32}
    (named : namedCut held.length stored version)
    (same : sameCut held asked stored requested signedTime askedTime)
    (certificate : sameDigest signed computed) :
    namedCut asked.length requested version ∧ held = asked ∧ signedTime = askedTime ∧ signed = computed := by
  obtain ⟨database, position, time⟩ := same
  exact ⟨by rw [← database, ← position]; exact named, database, time, certificate⟩

#print axioms reopened_selection

def sealable (bindings : Nat) (alreadyBound : Bool) : Prop :=
  0 < bindings ∧ alreadyBound = false

def complete (queries bindings : Nat) : Prop :=
  0 < queries ∧ bindings = queries

def catalogEntry (oid : Nat) (prior : Option Bool) : Prop :=
  0 < oid ∧ (prior = none ∨ prior = some true)

def catalogSize (names identifiers : Nat) : Prop :=
  names = identifiers

def queryShape (tables ordered : Bool) (rowCells : Nat) : Prop :=
  tables = true ∧ ordered = true ∧ rowCells = 0

theorem repeated_entry {oid names identifiers rowCells : Nat} {same tables ordered : Bool}
    (entry : catalogEntry oid (some same)) (size : catalogSize names identifiers)
    (shape : queryShape tables ordered rowCells) :
    0 < oid ∧ same = true ∧ names = identifiers ∧ tables = true ∧ ordered = true ∧ rowCells = 0 := by
  have unchanged : same = true := by simpa using entry.2
  exact ⟨entry.1, unchanged, size, shape⟩

def successor (ordered : Bool) (stop start : Nat) : Prop :=
  ordered = true ∧ stop ≤ start

def scanEvidence (expected : Option Bool) (certified : Bool) (queries : Nat) : Prop :=
  match expected with
  | none => certified = false
  | some same => same = true ∧ certified = true ∧ queries = 1

/-- The first unexamined cell must advance within the original half-open window. -/
def scanResume (bound : Bool) (start cell stop : Nat) : Prop :=
  bound = true ∧ start < cell ∧ cell < stop

/-- Physical exhaustion covers the remaining suffix, including an unbounded end. -/
def scanPage (next requested : Option Nat) : Option Nat × Option Nat :=
  let stop := match next with
    | none => requested
    | some cell => some cell
  (stop, if stop = requested then none else stop)

def scanOid (changed : Bool) (found : Option Nat) : Option Nat :=
  if changed then none else found

theorem a_scan_binds_exactly_the_unchanged_catalog_identity (changed : Bool) (found : Option Nat) (oid : Nat) :
    scanOid changed found = some oid ↔ changed = false ∧ found = some oid := by
  cases changed <;> simp [scanOid]

#print axioms a_scan_binds_exactly_the_unchanged_catalog_identity

theorem completed_scan_issues_no_cursor (next requested : Option Nat) :
    (scanPage next requested).2 = none ↔ (scanPage next requested).1 = requested := by
  cases next with
  | none => simp [scanPage]
  | some cell => by_cases last : some cell = requested <;> simp [scanPage, last]

theorem resumed_scan_keeps_the_boundary {start cell stop : Nat} {bound : Bool}
    (resume : scanResume bound start cell stop) :
    bound = true ∧ start < cell ∧ scanPage (some cell) (some stop) = (some cell, some cell) := by
  exact ⟨resume.1, resume.2.1, by simp [scanPage, Nat.ne_of_lt resume.2.2]⟩

#print axioms completed_scan_issues_no_cursor
#print axioms resumed_scan_keeps_the_boundary

/-- The selected incarnation has opened by the cut that answers the request. -/
def generationCut (asked : Option Nat) (position marker : Nat) : Prop :=
  (asked = none ∨ asked = some position) ∧ marker ≤ position

def visibleGeneration (generation : Option Nat) (position : Nat) : Prop :=
  match generation with
  | none => True
  | some version => version ≤ position

theorem retained_generation {requested position marker version : Nat}
    (cut : generationCut (some requested) position marker)
    (visible : visibleGeneration (some version) position) :
    position = requested ∧ marker ≤ requested ∧ version ≤ requested := by
  have same : requested = position := by simpa using cut.1
  subst requested
  exact ⟨rfl, cut.2, visible⟩

theorem zip_preserves_both {Q B : Type} (queries : List Q) (bindings : List B)
    (covered : complete queries.length bindings.length) :
    0 < (queries.zip bindings).length ∧
      (queries.zip bindings).length = queries.length ∧
      (queries.zip bindings).length = bindings.length := by
  obtain ⟨positive, same⟩ := covered
  simp [List.length_zip, same, positive]

theorem single_scan {queries bindings : Nat} {alreadyBound same certified : Bool}
    (fresh : sealable bindings alreadyBound) (covered : complete queries bindings)
    (scan : scanEvidence (some same) certified queries) :
    alreadyBound = false ∧ same = true ∧ certified = true ∧ queries = 1 ∧ bindings = 1 := by
  change same = true ∧ certified = true ∧ queries = 1 at scan
  exact ⟨fresh.2, scan.1, scan.2.1, scan.2.2, covered.2.trans scan.2.2⟩

end RTDB.Read.SelectionBinding
