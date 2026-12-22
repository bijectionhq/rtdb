import RTDB.Repr.Events
import RTDB.Erase.Scope

namespace RTDB.Repr.Summary

structure Bounds where
  lower : Int
  upper : Int
  deriving DecidableEq, Repr

def Bounds.point (value : Int) : Bounds := ⟨value, value⟩

def Bounds.covers (bounds : Bounds) (value : Int) : Prop :=
  bounds.lower ≤ value ∧ value ≤ bounds.upper

def Bounds.join (left right : Bounds) : Bounds :=
  ⟨min left.lower right.lower, max left.upper right.upper⟩

def lowerBound (left right : Int) : Int :=
  ((Bounds.point left).join (Bounds.point right)).lower

def upperBound (left right : Int) : Int :=
  ((Bounds.point left).join (Bounds.point right)).upper

def includesPositionRange (outerLower outerUpper innerLower innerUpper : Nat) : Prop :=
  outerLower ≤ innerLower ∧ innerUpper ≤ outerUpper

theorem Bounds.covers_left {left right : Bounds} {value : Int}
    (covered : left.covers value) : (left.join right).covers value :=
  ⟨Int.le_trans (Int.min_le_left ..) covered.1, Int.le_trans covered.2 (Int.le_max_left ..)⟩

theorem Bounds.covers_right {left right : Bounds} {value : Int}
    (covered : right.covers value) : (left.join right).covers value :=
  ⟨Int.le_trans (Int.min_le_right ..) covered.1, Int.le_trans covered.2 (Int.le_max_right ..)⟩

def optionalJoin (left right : Option Bounds) : Option Bounds :=
  match left, right with
  | some left, some right => some (left.join right)
  | _, _ => none

def optionalCovers : Option Bounds → Option Int → Prop
  | none, _ => True
  | some bounds, some coordinate => bounds.covers coordinate
  | some _, none => False

theorem optional_covers_left {left right : Option Bounds} {coordinate : Option Int}
    (covered : optionalCovers left coordinate) : optionalCovers (optionalJoin left right) coordinate := by
  cases left <;> cases right <;> cases coordinate <;>
    simp_all [optionalJoin, optionalCovers]
  exact Bounds.covers_left covered

theorem optional_covers_right {left right : Option Bounds} {coordinate : Option Int}
    (covered : optionalCovers right coordinate) : optionalCovers (optionalJoin left right) coordinate := by
  cases left <;> cases right <;> cases coordinate <;>
    simp_all [optionalJoin, optionalCovers]
  exact Bounds.covers_right covered

structure Header where
  iid : Int
  validFrom : Int
  validTo : Int
  systemFrom : Int
  position : Option Int
  recency : Option Int
  erase : Bool
  deriving DecidableEq, Repr

def Header.normalized (header : Header) : Header :=
  if header.erase then { header with validFrom := Span.all.lower, validTo := Span.all.upper }
  else header

structure Summary where
  iids : Bounds
  validFrom : Bounds
  validTo : Bounds
  systemFrom : Bounds
  positions : Option Bounds
  recency : Option Bounds
  mayHoldErase : Bool
  deriving DecidableEq, Repr

def Summary.ofHeader (header : Header) : Summary :=
  ⟨.point header.iid, .point header.validFrom, .point header.validTo, .point header.systemFrom,
    header.position.map Bounds.point, header.recency.map Bounds.point, header.erase⟩

def Summary.join (left right : Summary) : Summary :=
  ⟨left.iids.join right.iids, left.validFrom.join right.validFrom, left.validTo.join right.validTo,
    left.systemFrom.join right.systemFrom, optionalJoin left.positions right.positions,
    optionalJoin left.recency right.recency, left.mayHoldErase || right.mayHoldErase⟩

def Summary.covers (summary : Summary) (header : Header) : Prop :=
  summary.iids.covers header.iid ∧
  summary.validFrom.covers header.validFrom ∧
  summary.validTo.covers header.validTo ∧
  summary.systemFrom.covers header.systemFrom ∧
  optionalCovers summary.positions header.position ∧
  optionalCovers summary.recency header.recency ∧
  (header.erase = true → summary.mayHoldErase = true)

theorem Summary.of_header_covers (header : Header) : (Summary.ofHeader header).covers header := by
  cases header
  rename_i iid validFrom validTo systemFrom position recency erase
  cases position <;> cases recency <;> simp [covers, ofHeader, Bounds.covers, Bounds.point, optionalCovers]

theorem Summary.join_covers_left {left right : Summary} {header : Header}
    (held : left.covers header) : (left.join right).covers header := by
  obtain ⟨iid, validFrom, validTo, systemFrom, position, recency, erase⟩ := held
  exact ⟨Bounds.covers_left iid, Bounds.covers_left validFrom, Bounds.covers_left validTo,
    Bounds.covers_left systemFrom, optional_covers_left position, optional_covers_left recency,
    fun h => by simp [join, erase h]⟩

theorem Summary.join_covers_right {left right : Summary} {header : Header}
    (held : right.covers header) : (left.join right).covers header := by
  obtain ⟨iid, validFrom, validTo, systemFrom, position, recency, erase⟩ := held
  exact ⟨Bounds.covers_right iid, Bounds.covers_right validFrom, Bounds.covers_right validTo,
    Bounds.covers_right systemFrom, optional_covers_right position, optional_covers_right recency,
    fun h => by simp [join, erase h]⟩

def summarizeDerived : List Summary → Option Summary
  | [] => none
  | first :: rest =>
    match summarizeDerived rest with
    | none => some first
    | some tail => some (first.join tail)

def summarize (headers : List Header) : Option Summary :=
  summarizeDerived (headers.map (Summary.ofHeader ∘ Header.normalized))

theorem summarize_derived_covers {inputs : List Summary} {result input : Summary} {header : Header}
    (summarized : summarizeDerived inputs = some result)
    (member : input ∈ inputs)
    (held : input.covers header) : result.covers header := by
  induction inputs generalizing result with
  | nil => simp at member
  | cons first rest ih =>
    cases h : summarizeDerived rest with
    | none =>
      cases rest with
      | nil =>
        simp [summarizeDerived] at summarized member
        simpa [← summarized, member] using held
      | cons next remaining =>
        cases tail : summarizeDerived remaining <;> simp [summarizeDerived, tail] at h
    | some tail =>
      simp only [summarizeDerived, h, Option.some.injEq] at summarized
      subst result
      rcases List.mem_cons.mp member with rfl | inRest
      · exact Summary.join_covers_left held
      · exact Summary.join_covers_right (ih h inRest)

theorem summary_conservative {headers : List Header} {result : Summary} {header : Header}
    (summarized : summarize headers = some result) (member : header ∈ headers) :
    result.covers header.normalized :=
  summarize_derived_covers summarized (List.mem_map_of_mem member) (Summary.of_header_covers header.normalized)

theorem summarized_erase_has_all_valid_time {headers : List Header} {result : Summary} {header : Header}
    (summarized : summarize headers = some result) (member : header ∈ headers) (erase : header.erase = true) :
    result.validFrom.covers Span.all.lower ∧ result.validTo.covers Span.all.upper ∧
      result.mayHoldErase = true := by
  obtain ⟨_, lower, upper, _, _, _, marker⟩ := summary_conservative summarized member
  refine ⟨?_, ?_, marker (by simp [Header.normalized, erase])⟩
  · simpa [Header.normalized, erase] using lower
  · simpa [Header.normalized, erase] using upper

open RTDB.Erase in
def eraseScope (table : Table) (summary : Summary) : Scope.Summary Table Int :=
  match summary.positions with
  | none => .unknown
  | some positions => .known (· = table) summary.iids.covers positions.lower.toNat

open RTDB.Erase in
theorem summarized_erasure_scope_covers {headers : List Header} {result : Summary} {header : Header}
    {position : Nat} (table : Table) (summarized : summarize headers = some result)
    (member : header ∈ headers) (authenticated : header.position = some (position : Int)) :
    (eraseScope table result).covers ⟨table, header.iid, position⟩ := by
  obtain ⟨iid, _, _, _, covered, _, _⟩ := summary_conservative summarized member
  have sameIid : header.normalized.iid = header.iid := by
    unfold Header.normalized
    split <;> rfl
  have samePosition : header.normalized.position = some (position : Int) := by
    unfold Header.normalized
    split <;> exact authenticated
  cases positions : result.positions with
  | none => simp [eraseScope, positions, Scope.Summary.covers]
  | some bounds =>
    rw [sameIid] at iid
    simp only [positions, samePosition, optionalCovers] at covered
    simp only [eraseScope, positions, Scope.Summary.covers]
    exact ⟨trivial, iid, Int.toNat_le.mpr covered.1⟩

open RTDB.Erase in
theorem per_iid_scope_summary_keeps_unrelated_age_separate :
    let other : Header := ⟨1, 0, 1, 1, some 1, none, false⟩
    let target : Header := ⟨2, 0, 1, 2, some 2, none, false⟩
    let erase : Scope.Erase Unit Int := ⟨fun _ iid => iid = 2, 2⟩
    let tainted := fun headers => (((summarize headers).map (eraseScope ())).getD .unknown).tainted erase
    tainted [other, target] ∧ ¬ tainted [other] ∧ ¬ tainted [target] := by
  change ((∃ (table : Unit) (iid : Int), table = () ∧ (1 ≤ iid ∧ iid ≤ 2) ∧ iid = 2) ∧ 1 < 2) ∧
    ¬ ((∃ (table : Unit) (iid : Int), table = () ∧ (1 ≤ iid ∧ iid ≤ 1) ∧ iid = 2) ∧ 1 < 2) ∧
    ¬ ((∃ (table : Unit) (iid : Int), table = () ∧ (2 ≤ iid ∧ iid ≤ 2) ∧ iid = 2) ∧ 2 < 2)
  refine ⟨⟨⟨(), 2, rfl, ⟨by decide, by decide⟩, rfl⟩, by decide⟩, ?_, ?_⟩
  · rintro ⟨⟨_, iid, _, ⟨_, upper⟩, inScope⟩, _⟩
    omega
  · intro dirty
    exact (Nat.lt_irrefl 2) dirty.2

private def validTimeGrain : Int := 35 * 86_400_000_000

def catalogFloor (time : Int) : Int :=
  if time = Span.all.lower ∨ time = Span.all.upper then time
  else max Span.all.lower (time - time % validTimeGrain)

def catalogCeil (time : Int) : Int :=
  if time = Span.all.lower ∨ time = Span.all.upper ∨ time % validTimeGrain = 0 then time
  else min Span.all.upper (time + (validTimeGrain - time % validTimeGrain))

def Bounds.catalogValidTime (bounds : Bounds) : Bounds :=
  ⟨catalogFloor bounds.lower, catalogCeil bounds.upper⟩

theorem Bounds.catalog_valid_time_covers {bounds : Bounds} {value : Int}
    (covered : bounds.covers value) (minimum : Span.all.lower ≤ value) (maximum : value ≤ Span.all.upper) :
    bounds.catalogValidTime.covers value := by
  constructor
  · have residue := Int.emod_nonneg bounds.lower (b := validTimeGrain) (by decide)
    change catalogFloor bounds.lower ≤ value
    unfold catalogFloor
    split
    · exact covered.1
    · exact Int.max_le.mpr ⟨minimum, Int.le_trans (by omega) covered.1⟩
  · have residue := Int.emod_lt_of_pos bounds.upper (b := validTimeGrain) (by decide)
    change value ≤ catalogCeil bounds.upper
    unfold catalogCeil
    split
    · exact covered.2
    · exact Int.le_min.mpr ⟨maximum, Int.le_trans covered.2 (by omega)⟩

def Summary.catalogValidTimes (summary : Summary) : Summary :=
  { summary with
    validFrom := summary.validFrom.catalogValidTime
    validTo := summary.validTo.catalogValidTime }

theorem catalog_valid_times_preserve_summary_coverage {summary : Summary} {header : Header}
    (covered : summary.covers header)
    (fromRepresentable : Span.all.lower ≤ header.validFrom ∧ header.validFrom ≤ Span.all.upper)
    (toRepresentable : Span.all.lower ≤ header.validTo ∧ header.validTo ≤ Span.all.upper) :
    summary.catalogValidTimes.covers header := by
  obtain ⟨iid, validFrom, validTo, systemFrom, position, recency, erase⟩ := covered
  exact ⟨iid, Bounds.catalog_valid_time_covers validFrom fromRepresentable.1 fromRepresentable.2,
    Bounds.catalog_valid_time_covers validTo toRepresentable.1 toRepresentable.2, systemFrom, position, recency, erase⟩

theorem catalog_widening_preserves_the_ends_of_time :
    catalogFloor Span.all.lower = Span.all.lower ∧ catalogCeil Span.all.upper = Span.all.upper := by
  simp [catalogFloor, catalogCeil]

#print axioms Bounds.covers_left
#print axioms Bounds.covers_right
#print axioms optional_covers_left
#print axioms optional_covers_right
#print axioms Summary.of_header_covers
#print axioms Summary.join_covers_left
#print axioms Summary.join_covers_right
#print axioms summarize_derived_covers
#print axioms summary_conservative
#print axioms summarized_erase_has_all_valid_time
#print axioms summarized_erasure_scope_covers
#print axioms per_iid_scope_summary_keeps_unrelated_age_separate
#print axioms Bounds.catalog_valid_time_covers
#print axioms catalog_valid_times_preserve_summary_coverage
#print axioms catalog_widening_preserves_the_ends_of_time

end RTDB.Repr.Summary
