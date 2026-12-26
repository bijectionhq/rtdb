import RTDB.Link.Generated
import RTDB.Read.SelectionBinding

namespace RTDB.Link.placed_selection

open RTDB.Read.SelectionBinding

theorem link_scan_resume (bound : Bool) (start cell stop : Nat) :
    scan_resume bound start cell stop ↔ scanResume bound start cell stop := by
  simp [scan_resume, scanResume, and_assoc]

theorem link_scan_page_spec (next requested : Option Nat) :
    scan_page_spec next requested = scanPage next requested := by
  cases next with
  | none => simp [scan_page_spec, scanPage]
  | some cell =>
    by_cases last : requested = some cell
    · subst requested
      simp [scan_page_spec, scanPage]
    · simp [scan_page_spec, scanPage, last, Ne.symm last]

theorem link_scan_oid_spec (changed : Bool) (found : Option Nat) :
    scan_oid_spec changed found = scanOid changed found := by
  cases changed <;> rfl

theorem scan_continuation_exact (next requested : Option Nat) :
    (scan_page_spec next requested).2 = none ↔ (scan_page_spec next requested).1 = requested := by
  rw [link_scan_page_spec]
  exact completed_scan_issues_no_cursor next requested

#print axioms link_scan_resume
#print axioms link_scan_page_spec
#print axioms link_scan_oid_spec
#print axioms scan_continuation_exact

theorem link_oid_stands (oid : Nat) (prior : Option Bool) :
    oid_stands oid prior ↔ catalogEntry oid prior := by
  cases prior with
  | none => simp [oid_stands, catalogEntry]
  | some same => cases same <;> simp [oid_stands, catalogEntry]

theorem link_one_oid_each (names identifiers : Nat) :
    one_oid_each names identifiers ↔ catalogSize names identifiers := by
  simp [one_oid_each, catalogSize]

theorem link_binds (tables ordered : Bool) (rowCells : Nat) :
    binds tables ordered rowCells ↔ queryShape tables ordered rowCells := by
  simp [binds, queryShape, and_assoc]

theorem repeated_catalog_binding {oid names identifiers rowCells : Nat} {same tables ordered : Bool}
    (entry : oid_stands oid (some same)) (size : one_oid_each names identifiers)
    (shape : binds tables ordered rowCells) :
    0 < oid ∧ same = true ∧ names = identifiers ∧ tables = true ∧ ordered = true ∧ rowCells = 0 :=
  repeated_entry ((link_oid_stands _ _).mp entry) ((link_one_oid_each _ _).mp size)
    ((link_binds _ _ _).mp shape)

#print axioms link_oid_stands
#print axioms link_one_oid_each
#print axioms link_binds
#print axioms repeated_catalog_binding

theorem link_generation_cut (asked : Option Nat) (position marker : Nat) :
    generation_cut asked position marker ↔ generationCut asked position marker := by
  cases asked <;> simp [generation_cut, generationCut]

theorem link_generation_visible (generation : Option Nat) (position : Nat) :
    generation_visible generation position ↔ visibleGeneration generation position := by
  cases generation <;> simp [generation_visible, visibleGeneration]

theorem no_future_generation {requested position marker version : Nat}
    (cut : generation_cut (some requested) position marker)
    (visible : generation_visible (some version) position) :
    position = requested ∧ marker ≤ requested ∧ version ≤ requested :=
  retained_generation ((link_generation_cut _ _ _).mp cut) ((link_generation_visible _ _).mp visible)

#print axioms link_generation_cut
#print axioms link_generation_visible
#print axioms no_future_generation

theorem link_in_scope (cell pool : Bool) (activation selected : Nat) :
    in_scope cell pool activation selected ↔ signerScope cell pool activation selected := by
  simp [in_scope, signerScope, and_assoc]

theorem link_selection_cut (width : Nat) (position : Option Nat) (version : Nat) :
    selection_cut width position version ↔ namedCut width position version := by
  simp [selection_cut, namedCut]

theorem link_same_cut_spec (held asked : List UInt8) (stored requested : Option Nat)
    (signedTime askedTime : Option Int) :
    same_cut_spec held asked stored requested signedTime askedTime ↔
      sameCut held asked stored requested signedTime askedTime := by
  simp [same_cut_spec, sameCut, and_assoc]

theorem link_attests (signed computed : Vector UInt8 32) :
    attests signed computed ↔ sameDigest signed computed := by
  simp [attests, sameDigest]

theorem same_named_certificate {held asked : List UInt8} {stored requested : Option Nat}
    {signedTime askedTime : Option Int} {version : Nat} {signed computed : Vector UInt8 32}
    (named : selection_cut held.length stored version)
    (same : same_cut_spec held asked stored requested signedTime askedTime)
    (certificate : attests signed computed) :
    selection_cut asked.length requested version ∧ held = asked ∧ signedTime = askedTime ∧ signed = computed := by
  obtain ⟨cut, rest⟩ := reopened_selection ((link_selection_cut _ _ _).mp named)
    ((link_same_cut_spec _ _ _ _ _ _).mp same) ((link_attests _ _).mp certificate)
  exact ⟨(link_selection_cut _ _ _).mpr cut, rest⟩

#print axioms link_same_cut_spec
#print axioms link_attests
#print axioms same_named_certificate

theorem link_can_seal (bindings : Nat) (alreadyBound : Bool) :
    can_seal bindings alreadyBound ↔ sealable bindings alreadyBound := by
  cases alreadyBound <;> simp [can_seal, sealable]

theorem link_bound_queries (queries bindings : Nat) :
    bound_queries queries bindings ↔ complete queries bindings := by
  simp [bound_queries, complete]

theorem link_ordered_windows (ordered : Bool) (stop start : Nat) :
    ordered_windows ordered stop start ↔ successor ordered stop start := by
  simp [ordered_windows, successor]

theorem link_scan_window (expected : Option Bool) (certified : Bool) (queries : Nat) :
    scan_window expected certified queries ↔ scanEvidence expected certified queries := by
  cases expected with
  | none => cases certified <;> simp [scan_window, scanEvidence]
  | some same => cases same <;> cases certified <;> simp [scan_window, scanEvidence]

theorem no_unsigned_suffix {Q B : Type} (queries : List Q) (bindings : List B)
    (accepted : bound_queries queries.length bindings.length) :
    0 < (queries.zip bindings).length ∧
      (queries.zip bindings).length = queries.length ∧
      (queries.zip bindings).length = bindings.length :=
  zip_preserves_both queries bindings ((link_bound_queries _ _).mp accepted)

theorem strict_scan_has_one_binding {queries bindings : Nat} {prior same certified : Bool}
    (fresh : can_seal bindings prior) (covered : bound_queries queries bindings)
    (scan : scan_window (some same) certified queries) :
    prior = false ∧ same = true ∧ certified = true ∧ queries = 1 ∧ bindings = 1 :=
  single_scan ((link_can_seal _ _).mp fresh) ((link_bound_queries _ _).mp covered)
    ((link_scan_window _ _ _).mp scan)

theorem scope_and_cut {cell pool : Bool} {activation selected width version : Nat} {position : Option Nat}
    (inScope : in_scope cell pool activation selected) (cut : selection_cut width position version) :
    cell = true ∧ pool = true ∧ activation = selected ∧ width = 16 ∧ position = some version := by
  obtain ⟨c, p, a⟩ := (link_in_scope _ _ _ _).mp inScope
  exact ⟨c, p, a, (link_selection_cut _ _ _).mp cut⟩

theorem no_successor_after_open_end {start : Nat} (fits : start < 2 ^ 64) (ordered : Bool) :
    ¬ ordered_windows ordered (2 ^ 64) start := by
  intro accepted
  exact (Nat.not_le_of_lt fits) ((link_ordered_windows _ _ _).mp accepted).2

#print axioms link_in_scope
#print axioms link_selection_cut
#print axioms link_can_seal
#print axioms link_bound_queries
#print axioms link_ordered_windows
#print axioms link_scan_window
#print axioms no_unsigned_suffix
#print axioms strict_scan_has_one_binding
#print axioms scope_and_cut
#print axioms no_successor_after_open_end

end RTDB.Link.placed_selection
