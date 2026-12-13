import RTDB.Query.TypedRange

namespace RTDB.Erase.Predicate

open RTDB.Query.TypedRange

abbrev Database := Nat
abbrev Iid := Nat

def «matches» (ranges : List Range) (id : EntityId) : Prop :=
  ∃ range ∈ ranges, range.contains id

theorem matches_the_authenticated_handle (ranges : List Range) (id : EntityId) :
    «matches» ranges id ↔ ∃ range ∈ ranges, range.inHalfOpen id.handleBytes := by
  constructor
  · rintro ⟨range, member, inside⟩
    exact ⟨range, member, (contains_iff_half_open range id).mp inside⟩
  · rintro ⟨range, member, inside⟩
    exact ⟨range, member, (contains_iff_half_open range id).mpr inside⟩

structure Version where
  iid : Iid
  id : EntityId
  time : Int

def matchesThrough (ranges : List Range) (tₑ : Int) (version : Version) : Prop :=
  version.time ≤ tₑ ∧ «matches» ranges version.id

def select (ranges : List Range) (tₑ : Int) (versions : List Version) (iid : Iid) : Prop :=
  ∃ version ∈ versions, version.iid = iid ∧ matchesThrough ranges tₑ version

inductive Resolver where
  | writer
  | root (cut : Int)
  deriving DecidableEq

def Resolver.complete (tₑ : Int) : Resolver → Prop
  | .writer => True
  | .root cut => tₑ ≤ cut

structure Resolution where
  database : Database
  resolver : Resolver
  names : Iid → Prop

def complete (records : List Resolution) (tₑ : Int) (database : Database) : Prop :=
  ∃ r ∈ records, r.database = database ∧ r.resolver.complete tₑ

def union (issuer : Iid → Prop) (records : List Resolution) (localNames : Iid → Prop) (iid : Iid) : Prop :=
  issuer iid ∨ (∃ r ∈ records, r.names iid) ∨ localNames iid

def Covered (names : Iid → Prop) (ranges : List Range) (tₑ : Int) (versions : List Version) : Prop :=
  ∀ version ∈ versions, matchesThrough ranges tₑ version → names version.iid

def Sound (names : Iid → Prop) (ranges : List Range) (ids : Iid → EntityId) : Prop :=
  ∀ iid, names iid → «matches» ranges (ids iid)

theorem selected_names_are_sound {ranges tₑ versions ids}
    (identity : ∀ version ∈ versions, version.id = ids version.iid) :
    Sound (select ranges tₑ versions) ranges ids := by
  rintro iid ⟨version, member, rfl, _, matching⟩
  simpa only [identity version member] using matching

theorem selected_names_cover_versions (ranges : List Range) (tₑ : Int) (versions : List Version) :
    Covered (select ranges tₑ versions) ranges tₑ versions :=
  fun version member matching => ⟨version, member, rfl, matching⟩

theorem scan_covers_retained_and_inherited_versions
    {ranges : List Range} {tₑ : Int} {catalog : List (List Version)} {reachable : List Version}
    (inventory : ∀ version ∈ reachable, ∃ root ∈ catalog, version ∈ root) :
    Covered (select ranges tₑ catalog.flatten) ranges tₑ reachable := by
  intro version reachableVersion matching
  obtain ⟨root, registered, present⟩ := inventory version reachableVersion
  exact ⟨version, List.mem_flatten.mpr ⟨root, registered, present⟩, rfl, matching⟩

theorem post_resolution_writes_do_not_enlarge_the_erased_prefix
    {ranges : List Range} {tₑ : Int} {before after : List Version} {names : Iid → Prop}
    (covered : Covered names ranges tₑ before) (later : ∀ version ∈ after, tₑ < version.time) :
    Covered names ranges tₑ (before ++ after) := by
  intro version present matching
  rcases List.mem_append.mp present with kept | added
  · exact covered version kept matching
  · exact False.elim (Int.not_lt_of_ge matching.1 (later version added))

theorem records_union_order_independent {issuer localNames left right}
    (same : ∀ r : Resolution, r ∈ left ↔ r ∈ right) (iid : Iid) :
    union issuer left localNames iid ↔ union issuer right localNames iid := by
  simp only [union, same]

theorem mask_exact_on_a_covered_database {ranges tₑ versions ids issuer records localNames}
    (issuerSound : Sound issuer ranges ids)
    (recordSound : ∀ r ∈ records, Sound r.names ranges ids)
    (localSound : Sound localNames ranges ids)
    (covers : Covered (union issuer records localNames) ranges tₑ versions)
    {version : Version} (member : version ∈ versions) (identity : version.id = ids version.iid) :
    (version.time ≤ tₑ ∧ union issuer records localNames version.iid) ↔
      matchesThrough ranges tₑ version := by
  constructor
  · rintro ⟨time, fromIssuer | ⟨r, recorded, named⟩ | localMatch⟩
    · exact ⟨time, by simpa only [identity] using issuerSound version.iid fromIssuer⟩
    · exact ⟨time, by simpa only [identity] using recordSound r recorded version.iid named⟩
    · exact ⟨time, by simpa only [identity] using localSound version.iid localMatch⟩
  · intro matching
    exact ⟨matching.1, covers version member matching⟩

theorem an_incomplete_root_does_not_count {cut tₑ : Int} (early : cut < tₑ) :
    ¬ (Resolver.root cut).complete tₑ := Int.not_le.mpr early

structure Plan where
  issuer : Database
  scope : List Database
  time : Int
  records : List Resolution

def Plan.recorded (plan : Plan) (db : Database) : Prop :=
  db = plan.issuer ∨ complete plan.records plan.time db

def Plan.readRecorded (plan : Plan) (reader : Database) (ancestors : List Database) : Prop :=
  plan.recorded reader ∨
    (reader ∉ plan.scope ∧ ∀ ancestor ∈ ancestors, ancestor ∈ plan.scope → plan.recorded ancestor)

def Plan.spent (plan : Plan) (rooted covered : Database → Prop) : Prop :=
  ∀ db ∈ plan.scope, (rooted db → covered db) ∧ plan.recorded db

theorem a_scope_reader_without_complete_resolution_resolves {plan : Plan} {reader ancestors}
    (inScope : reader ∈ plan.scope) (different : reader ≠ plan.issuer)
    (pending : ¬ complete plan.records plan.time reader) : ¬ plan.readRecorded reader ancestors := by
  rintro ((same | resolved) | ⟨outside, _⟩)
  · exact different same
  · exact pending resolved
  · exact outside inScope

theorem spent_covers_every_member {plan : Plan} {rooted covered}
    (spent : plan.spent rooted covered) {db} (inScope : db ∈ plan.scope) :
    plan.recorded db ∧ (rooted db → covered db) :=
  ⟨(spent db inScope).2, (spent db inScope).1⟩

theorem an_unresolved_rootless_or_disposed_member_blocks_spend {plan : Plan} {rooted covered db}
    (member : db ∈ plan.scope) (different : db ≠ plan.issuer)
    (pending : ¬ complete plan.records plan.time db) : ¬ plan.spent rooted covered := by
  intro spent
  rcases (spent db member).2 with same | resolved
  · exact different same
  · exact pending resolved

theorem a_fork_inherits_coverage_of_its_selected_versions {ranges tₑ retained inherited names}
    (covered : Covered names ranges tₑ retained)
    (fromRoot : ∀ version ∈ inherited, version ∈ retained) :
    Covered names ranges tₑ inherited :=
  fun version member «matches» => covered version (fromRoot version member) «matches»

theorem spent_covers_forkable_roots {plan : Plan} {rooted covered ranges issuer}
    {roots : Database → List Version}
    (spent : plan.spent rooted covered) (issuerResolves : Covered issuer ranges plan.time (roots plan.issuer))
    (completeCovers : ∀ db ∈ plan.scope, ∀ record ∈ plan.records, record.database = db →
      record.resolver.complete plan.time → Covered record.names ranges plan.time (roots db)) :
    ∀ db ∈ plan.scope, Covered (union issuer plan.records (fun _ => False)) ranges plan.time (roots db) := by
  intro db inScope version member matching
  rcases (spent db inScope).2 with rfl | ⟨record, recorded, belongs, done⟩
  · exact Or.inl (issuerResolves version member matching)
  · exact Or.inr (Or.inl ⟨record, recorded, completeCovers db inScope record recorded belongs done version member matching⟩)

theorem later_fork_with_resolved_scope_reads_recorded {plan : Plan} {rooted covered reader ancestors}
    (spent : plan.spent rooted covered) (outside : reader ∉ plan.scope) :
    plan.readRecorded reader ancestors :=
  Or.inr ⟨outside, fun db _ inScope => (spent db inScope).2⟩

def dispose (tombstoned resolved : Bool) : Option Bool :=
  if tombstoned then some true else if resolved then some true else none

theorem first_tombstone_needs_resolution {resolved : Bool} (success : dispose false resolved = some true) :
    resolved = true := by
  cases resolved <;> simp [dispose] at success ⊢

def pagesNearDeadline (deadline margin : Int) (upper : Option Int) : Prop :=
  ∀ time, upper = some time → deadline - margin ≤ time

theorem unresolved_disposal_pages_by_witness_upper (deadline margin upper : Int) :
    pagesNearDeadline deadline margin (some upper) ↔ deadline - margin ≤ upper := by
  simp [pagesNearDeadline]

theorem unwitnessed_disposal_pages (deadline margin : Int) :
    pagesNearDeadline deadline margin none := by simp [pagesNearDeadline]

theorem widening_the_upper_bound_cannot_delay_a_disposal_incident
    {deadline margin original reused : Int} (widened : original ≤ reused)
    (pages : pagesNearDeadline deadline margin (some original)) :
    pagesNearDeadline deadline margin (some reused) := by
  rw [unresolved_disposal_pages_by_witness_upper] at pages ⊢
  exact Int.le_trans pages widened

inductive ReadFailure
  | predicateSpent
  deriving DecidableEq

def resolveAtRead (recorded available : Bool) (names next : List Iid) : Except ReadFailure (List Iid) :=
  if recorded then .ok names
  else if available then .ok (names ++ next) else .error .predicateSpent

theorem an_unresolved_spent_predicate_refuses (names next : List Iid) :
    resolveAtRead false false names next = .error .predicateSpent := rfl

def writesEntry (predicate : Bool) (selected : Nat) (child : Bool) : Bool :=
  !predicate || selected != 0 || child

theorem a_scope_only_predicate_with_a_child_writes : writesEntry true 0 true = true := rfl

theorem empty_issuer_names_leave_descendant_resolutions (records : List Resolution) (iid : Iid) :
    union (fun _ => False) records (fun _ => False) iid ↔ ∃ r ∈ records, r.names iid := by
  simp [union]

def validatePredicate (ranges : List Range) : Option (List Range) :=
  if ranges.isEmpty then none else some ranges

theorem empty_predicate_is_refused : validatePredicate [] = none := rfl

def keyInput (issuerBytes digestBytes : List UInt8) : List UInt8 :=
  "rtdb/erase-predicate-key/v1".toUTF8.toList ++ [0] ++ issuerBytes ++ digestBytes

theorem retry_names_the_same_key (digest : List UInt8 → Key) {issuer first retry : List UInt8}
    (sameRequest : first = retry) : digest (keyInput issuer first) = digest (keyInput issuer retry) := by
  rw [sameRequest]

#print axioms mask_exact_on_a_covered_database
#print axioms scan_covers_retained_and_inherited_versions
#print axioms post_resolution_writes_do_not_enlarge_the_erased_prefix
#print axioms spent_covers_forkable_roots
#print axioms a_scope_reader_without_complete_resolution_resolves

end RTDB.Erase.Predicate
