set_option autoImplicit false

/-!
# RTDB.Read.SectionStatus

The one section rule (`spec/index.allium` S1, S4): what a run's published
descriptor says of one key's section, the same for a hot catalog file and a
cold run. The status is a function of the descriptor alone (whether it
advertises the key's runs, and its last written position), never of where the
run lives.

Rust owner: `rtdb_fold_persisted::index::section_status::section_status`
(RTDB Link area `section_status`, Verus area `section_status`), called by
`index::file_section` for every file `section_files` opens.

Laws:
* `missing_fails_closed`: a run is `missing` exactly when it advertises
  nothing and no known bound puts it before the generation;
* `unknown_bound_missing`: an unknown last position never predates (S4: a
  compacted file without positions is read as possibly holding rows);
* `predates_monotone`: a run that predates a generation predates every later one;
* `Controls.optimistic_unknown_omits`: reading an unknown bound as `predates`
  would omit a run that holds rows of the generation.

Bijection reads this with `RTDB.Read.Sections` in
`Bijection.Laws.Boundary.Section`: the section read is the commuting fold
over runs, and each run's contribution is decided here.
-/

namespace RTDB.Read.SectionStatus

inductive Status where
  | advertised
  | predates
  | missing
  deriving DecidableEq, Repr

/-- `section_status_spec`. -/
def status (advertised : Bool) (lastWritten : Option Nat) (generation : Nat) : Status :=
  if advertised then .advertised
  else match lastWritten with
    | some last => if last < generation then .predates else .missing
    | none => .missing

theorem missing_fails_closed (advertised : Bool) (lastWritten : Option Nat) (generation : Nat) :
    status advertised lastWritten generation = .missing ↔
      advertised = false ∧ ∀ last, lastWritten = some last → generation ≤ last := by
  cases advertised <;> cases lastWritten with
  | none => simp [status]
  | some last =>
    by_cases h : last < generation <;> simp [status, h] <;> omega

theorem unknown_bound_missing (generation : Nat) : status false none generation = .missing := rfl

theorem predates_monotone {lastWritten : Option Nat} {g g' : Nat} (le : g ≤ g')
    (h : status false lastWritten g = .predates) : status false lastWritten g' = .predates := by
  cases lastWritten with
  | none => simp [status] at h
  | some last =>
    by_cases a : last < g
    · have : last < g' := by omega
      simp [status, this]
    · simp [status, a] at h

namespace Controls

/-- A run with no known last position may hold rows of generation 5; reading
it as predating would omit them. The rule reads it as missing. -/
theorem optimistic_unknown_omits :
    status false none 5 = .missing ∧ status false (some 4) 5 = .predates ∧ status false (some 5) 5 = .missing := by
  decide

end Controls

end RTDB.Read.SectionStatus
