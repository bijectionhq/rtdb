import Std
import RTDB.Multi.ClaimCut
import RTDB.Query.TypedRange
import RTDB.Writer.Window

namespace RTDB.Writer.SessionClaim

def keyInRange (lower upper : Option Int) (key : Int) : Prop :=
  (lower.map (· ≤ key)).getD True ∧ (upper.map (key < ·)).getD True

def touchesRange (lower upper : Option Int) (historyKeys : List Int) : Prop :=
  ∃ key ∈ historyKeys, keyInRange lower upper key

def crosses (cut now boundary : Int) : Prop :=
  cut < boundary ∧ boundary ≤ now

def changed (cut now written validFrom validTo : Int) : Prop :=
  cut < written ∨ crosses cut now validFrom ∨ crosses cut now validTo

theorem a_former_range_member_still_counts (lower upper previous current : Int)
    (within : lower ≤ previous ∧ previous < upper) :
    touchesRange (some lower) (some upper) [current, previous] :=
  ⟨previous, by simp, within⟩

theorem a_key_at_the_upper_endpoint_does_not_match (lower upper : Int) :
    ¬ keyInRange (some lower) (some upper) upper := by
  simp [keyInRange]

theorem a_valid_time_expiry_at_the_decision_clock_changes_the_claim
    (cut now written validFrom : Int) (advanced : cut < now) :
    changed cut now written validFrom now :=
  Or.inr (Or.inr ⟨advanced, Int.le_refl _⟩)

/-!
Point, table and byte index validation in `transact::decide::claim_unchanged`.
Keys are order ranks in the finite set of observed byte keys and bounds.
An absent key represents a delete or an image lacking the indexed value.
Use the position whenever present, otherwise the event's system time, as in `record_effect::written_after`.
-/
structure Version where
  key : Option Int
  stamp : Nat ⊕ Int
  validFrom : Int
  validTo : Int

def later (position : Nat) (cut : Int) (v : Version) : Prop :=
  match v.stamp with
  | .inl p => position < p
  | .inr t => cut < t

def boundary (start stop : Int) (v : Version) : Prop :=
  crosses start stop v.validFrom ∨ crosses start stop v.validTo

def touches (lo hi : Option Int) (history : List Version) : Prop :=
  touchesRange lo hi (history.filterMap Version.key)

def validHistory (position : Nat) (cut now : Int) (history : List Version) : Prop :=
  ∀ v ∈ history, ¬ later position cut v ∧ ¬ boundary cut now v

def validRange (lo hi : Option Int) (position : Nat) (cut now : Int)
    (histories : List (List Version)) : Prop :=
  ∀ h ∈ histories, touches lo hi h → validHistory position cut now h

/-- Each pair holds the newest first additions and the retained suffix for one entity.
An insertion has empty suffix, and an untouched entity has empty additions.
Erasure and redeclaration are checked separately before this scan. -/
def disjoint (lo hi : Option Int) (start stop : Int)
    (edits : List (List Version × List Version)) : Prop :=
  ∀ e ∈ edits, ¬ touches lo hi e.1 ∧
    (touches lo hi e.2 → e.1 = [] ∧ ∀ v ∈ e.2, ¬ boundary start stop v)

private theorem touches_append (lo hi : Option Int) (a b : List Version) :
    touches lo hi (a ++ b) ↔ touches lo hi a ∨ touches lo hi b := by
  simp only [touches, touchesRange, List.filterMap_append, List.mem_append]
  constructor
  · rintro ⟨k, ha | hb, hk⟩
    · exact .inl ⟨k, ha, hk⟩
    · exact .inr ⟨k, hb, hk⟩
  · rintro (⟨k, ha, hk⟩ | ⟨k, hb, hk⟩)
    · exact ⟨k, .inl ha, hk⟩
    · exact ⟨k, .inr hb, hk⟩

private theorem boundary_split {cut start stop : Int} (a : cut ≤ start) (b : start ≤ stop)
    (v : Version) : boundary cut stop v ↔ boundary cut start v ∨ boundary start stop v := by
  unfold boundary crosses
  omega

/-- In one table, the planner selects an IID or the entire table.
The retained history contains just the selected versions, possibly none.
The intervening writes include other IIDs as well. -/
def selected (iid : Option Nat) (writes : List (Nat × Version)) : List Version :=
  (writes.filter fun w => iid.isNone || iid == some w.1).map Prod.snd

/-- For a previously validated point this is the conflict window followed by
the clock test in `RebindableAppend::rebind_order`.
A whole table uses the fresh scan, including when its old answer was empty. -/
theorem revalidation_iff {position : Nat} {cut start stop : Int}
    (iid : Option Nat) {history : List Version} {writes : List (Nat × Version)}
    (a : cut ≤ start) (b : start ≤ stop)
    (fresh : ∀ w ∈ writes, later position cut w.2)
    (pending : validHistory position cut start history) :
    validHistory position cut stop (selected iid writes ++ history) ↔
      (∀ w ∈ writes, iid ≠ none ∧ iid ≠ some w.1) ∧
      ∀ v ∈ history, ¬ boundary start stop v := by
  constructor
  · intro valid
    constructor
    · intro w hw
      have miss : ¬ (iid.isNone || iid == some w.1) = true := by
        intro hit
        have mem : w.2 ∈ selected iid writes := by
          unfold selected
          exact List.mem_map.mpr ⟨w, List.mem_filter.mpr ⟨hw, hit⟩, rfl⟩
        exact (valid w.2 (List.mem_append.mpr (.inl mem))).1 (fresh w hw)
      exact ⟨fun eq => miss (by simp [eq]), fun eq => miss (by simp [eq])⟩
    · intro v hv crossed
      exact (valid v (List.mem_append.mpr (.inr hv))).2
        ((boundary_split a b v).mpr (.inr crossed))
  · rintro ⟨apart, quiet⟩ v hv
    rcases List.mem_append.mp hv with added | retained
    · unfold selected at added
      obtain ⟨w, mem, _⟩ := List.mem_map.mp added
      obtain ⟨hw, hit⟩ := List.mem_filter.mp mem
      obtain ⟨point, other⟩ := apart w hw
      cases iid with
      | none => exact False.elim (point rfl)
      | some n =>
        have same : some n = some w.1 := by simpa using hit
        exact False.elim (other same)
    · have before := pending v retained
      exact ⟨before.1, fun cross =>
        ((boundary_split a b v).mp cross).elim before.2 (quiet v retained)⟩

/-- Exact support of the range scan over an arbitrary concurrent suffix.
A new key can enter an empty answer, and even a keyless delete can change a former member. -/
theorem disjoint_extension_iff {lo hi : Option Int} {position : Nat} {cut start stop : Int}
    {edits : List (List Version × List Version)}
    (a : cut ≤ start) (b : start ≤ stop)
    (fresh : ∀ e ∈ edits, ∀ v ∈ e.1, later position cut v)
    (pending : validRange lo hi position cut start (edits.map Prod.snd)) :
    validRange lo hi position cut stop (edits.map fun e => e.1 ++ e.2) ↔
      disjoint lo hi start stop edits := by
  constructor
  · intro valid e he
    have scan := valid (e.1 ++ e.2) (List.mem_map.mpr ⟨e, he, rfl⟩)
    have empty : touches lo hi (e.1 ++ e.2) → e.1 = [] := by
      intro hit
      cases eq : e.1 with
      | nil => rfl
      | cons v vs =>
        have hv : v ∈ e.1 := by rw [eq]; simp
        exact False.elim ((scan hit v (List.mem_append.mpr (.inl hv))).1 (fresh e he v hv))
    constructor
    · intro hit
      rw [empty ((touches_append ..).mpr (.inl hit))] at hit
      simp [touches, touchesRange] at hit
    · intro hit
      have both := (touches_append lo hi e.1 e.2).mpr (.inr hit)
      refine ⟨empty both, ?_⟩
      intro v hv crossed
      exact (scan both v (List.mem_append.mpr (.inr hv))).2
        ((boundary_split a b v).mpr (.inr crossed))
  · intro apart h hh
    obtain ⟨e, he, rfl⟩ := List.mem_map.mp hh
    intro hit
    have old := ((touches_append ..).mp hit).resolve_left (apart e he).1
    obtain ⟨empty, quiet⟩ := (apart e he).2 old
    rw [empty, List.nil_append]
    intro v hv
    have before := pending e.2 (List.mem_map.mpr ⟨e, he, rfl⟩) old v hv
    exact ⟨before.1, fun cross => ((boundary_split a b v).mp cross).elim before.2 (quiet v hv)⟩

open RTDB.Multi.ClaimCut in
/-- Resolve the cross-shard cut from the merged batch times before applying the range scan.
Unknown and undone cuts cannot satisfy this judgment. -/
theorem placed_validation_iff {head : Head} {pos below : Nat} {undone : Nat → Bool}
    (batchTime cutTime : Nat → Option Int) (kept : undone pos = false)
    (within : pos ≤ below) {cut start stop : Int} (merged : cutTime pos = some cut)
    {lo hi : Option Int} {edits : List (List Version × List Version)}
    (a : cut ≤ start) (b : start ≤ stop)
    (fresh : ∀ e ∈ edits, ∀ v ∈ e.1, later pos cut v)
    (pending : validRange lo hi pos cut start (edits.map Prod.snd)) :
    (∃ t, claimCut undone (some below) head head.db pos batchTime cutTime = .cut t ∧
      validRange lo hi pos t stop (edits.map fun e => e.1 ++ e.2)) ↔
      disjoint lo hi start stop edits := by
  rw [a_basis_at_or_below_the_read_version_takes_the_cross_shard_time
    (head := head) batchTime cutTime kept within merged]
  constructor
  · rintro ⟨t, eq, valid⟩
    cases eq
    exact (disjoint_extension_iff a b fresh pending).mp valid
  · exact fun apart => ⟨cut, rfl, (disjoint_extension_iff a b fresh pending).mpr apart⟩

section
open RTDB.Writer.Window
variable {K B : Type} [DecidableEq K] [DecidableEq B]

private theorem other_keys_preserve_slot (s : State K B) (k : K)
    (group : List (Request K B × Witness)) (other : ∀ i ∈ group, i.1.key ≠ k) :
    (stepAll s group).2.staged k = s.staged k ∧
    (stepAll s group).2.durable k = s.durable k := by
  induction group generalizing s with
  | nil => exact ⟨rfl, rfl⟩
  | cons i rest ih =>
    have diff : k ≠ i.1.key := Ne.symm (other i (by simp))
    have tail := ih (step s i.1 i.2).2 (fun j hj => other j (by simp [hj]))
    simp only [stepAll, tail.1, tail.2]
    unfold step
    cases decideRequest s i.1 i.2 <;> simp [stageDecided, update, diff]

/-- The writer window projects retry and timing only.
Keep the guard judgment separate, using the same group's physical writes and the new grant.
No assertion here that passing these checks applies an effect or delivers a reply. -/
theorem group_revalidation (s : State K B) (r : Request K B) (w : Witness)
    (group : List (Request K B × Witness)) (other : ∀ i ∈ group, i.1.key ≠ r.key)
    (idle : s.staged r.key = none) (absent : s.durable r.key = none)
    (eligible : pendingWindow r.window w.lo = none)
    {position : Nat} {cut start : Int} (iid : Option Nat)
    {history : List Version} (atPosition : Nat → List (Nat × Version))
    (stamped : ∀ p, ∀ x ∈ atPosition p, x.2.stamp = .inl p)
    (basis : position ≤ s.position)
    (a : cut ≤ start) (funded : start ≤ w.hi)
    (pending : validHistory position cut start history) :
    let next := (stepAll s group).2
    let grant := decidedReceipt next r w
    let writes := (List.range (next.position - s.position)).flatMap fun i => atPosition (s.position + i + 1)
    decideRequest next r w = .decided grant ∧
      (validHistory position cut grant.time (selected iid writes ++ history) ↔
        (∀ x ∈ writes, iid ≠ none ∧ iid ≠ some x.1) ∧
        ∀ v ∈ history, ¬ boundary start grant.time v) := by
  obtain ⟨staged, durable⟩ := other_keys_preserve_slot s r.key group other
  constructor
  · simp only [decideRequest, staged, idle, durable, absent, eligible]
  · have advanced := Int.le_trans funded (assign_ge_hi (stepAll s group).2.predecessor w.hi)
    refine revalidation_iff iid a advanced ?_ pending
    intro x hx
    obtain ⟨i, _, atSlot⟩ := List.mem_flatMap.mp hx
    unfold later
    rw [stamped (s.position + i + 1) x atSlot]
    change position < s.position + i + 1
    omega

end

theorem one_insert_distinguishes_empty_ranges :
    validRange (some 10) none 1 5 5 [] ∧ validRange (some 11) none 1 5 5 [] ∧
    ¬ validRange (some 10) none 1 5 5 [[⟨some 10, .inl 2, 0, 20⟩]] ∧
    validRange (some 11) none 1 5 5 [[⟨some 10, .inl 2, 0, 20⟩]] := by
  simp [validRange, validHistory, touches, touchesRange, keyInRange, later, boundary, crosses]

theorem one_delete_invalidates_a_former_member :
    ¬ validRange (some 10) none 1 5 5 [[⟨none, .inl 2, 0, 20⟩, ⟨some 10, .inl 1, 0, 20⟩]] := by
  simp [validRange, validHistory, touches, touchesRange, keyInRange, later, boundary, crosses]

theorem without_a_write_the_next_tick_can_invalidate :
    validRange (some 10) none 1 5 5 [[⟨some 10, .inl 1, 0, 6⟩]] ∧
    ¬ validRange (some 10) none 1 5 6 [[⟨some 10, .inl 1, 0, 6⟩]] := by
  simp [validRange, validHistory, touches, touchesRange, keyInRange, later, boundary, crosses]

theorem a_future_row_enters_an_empty_table_answer_at_the_grant :
    validHistory 1 5 5 [⟨some 10, .inl 1, 6, 9⟩] ∧
    ¬ validHistory 1 5 6 [⟨some 10, .inl 1, 6, 9⟩] := by
  simp [validHistory, later, boundary, crosses]

open RTDB.Writer.Window in
theorem a_distinct_retry_key_can_force_the_next_grant_over_a_boundary :
    let s : State Nat Nat := ⟨fun _ => none, fun _ => none, 1, some 4⟩
    let w : Witness := ⟨5, 5⟩
    let a : Request Nat Nat := ⟨1, 0, ⟨none, none⟩⟩
    let b : Request Nat Nat := ⟨2, 0, ⟨none, none⟩⟩
    let next := (stepAll s [(b, w)]).2
    let history : List Version := [⟨some 10, .inl 1, 6, 9⟩]
    next.staged a.key = none ∧ next.position = 2 ∧
      validHistory 1 4 (decidedReceipt s a w).time history ∧
      ¬ validHistory 1 4 (decidedReceipt next a w).time history := by
  change (none : Option (Receipt Nat)) = none ∧ (2 : Nat) = 2 ∧
    validHistory 1 4 5 [⟨some 10, .inl 1, 6, 9⟩] ∧
    ¬ validHistory 1 4 6 [⟨some 10, .inl 1, 6, 9⟩]
  simp [validHistory, later, boundary, crosses]

end RTDB.Writer.SessionClaim

namespace RTDB.Query.TypedRange

open RTDB.Recovery.OrderedIndex (Hit)
open RTDB.Writer.SessionClaim (Version validRange later boundary disjoint_extension_iff)

/-- Compare supports on the same ordered key domain. The conservative
history validator also watches keys beyond the typed page frontier.
A retained captured key rules out *any* new version of that IID,
including a keyless delete, and any newly crossed valid boundary. -/
theorem valid_extension_protects_capture (q : OrderedGuard) (old : GuardCut)
    {position : Nat} {cut start stop : Int} {edits : List (List Version × List Version)}
    (prior : cut ≤ start) (advance : start ≤ stop)
    (fresh : ∀ e ∈ edits, ∀ v ∈ e.1, later position cut v)
    (pending : validRange (some q.lower) (some q.upper) position cut start (edits.map Prod.snd))
    (valid : validRange (some q.lower) (some q.upper) position cut stop
      (edits.map fun e => e.1 ++ e.2))
    (h : Hit) (held : captured q (route q old)[q.limit]? h = true)
    (added retained : List Version) (member : (added, retained) ∈ edits) :
    h.1 ∉ added.filterMap Version.key ∧
      (h.1 ∈ retained.filterMap Version.key →
        added = [] ∧ ∀ v ∈ retained, ¬ boundary start stop v) := by
  simp only [captured, insideRun, Bool.and_eq_true, decide_eq_true_eq] at held
  have inside := held.1.1
  have apart := (disjoint_extension_iff prior advance fresh pending).mp valid
  obtain ⟨absent, stable⟩ := apart (added, retained) member
  exact ⟨fun hit => absent ⟨h.1, hit, inside⟩, fun hit => stable ⟨h.1, hit, inside⟩⟩

#print axioms valid_extension_protects_capture

end RTDB.Query.TypedRange
