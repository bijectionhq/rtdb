import RTDB.Core.Temporal.Refusal

namespace RTDB.Query.ReadAdmission

open RTDB.Core.Temporal

variable {Key Value : Type}

structure ScanDomain (Key : Type) where
  basis : Basis
  meets : Key → Bool

def check (events : List (Event Key Value)) (scans : List (ScanDomain Key)) :
    Except Refusal Unit :=
  if scans.any (fun scan => events.any (erasureTouches scan.basis scan.meets)) then
    .error .erasedUnderView
  else
    .ok ()

theorem refused_iff {events : List (Event Key Value)} {scans : List (ScanDomain Key)} :
    check events scans = .error .erasedUnderView ↔
      ∃ scan ∈ scans, Erased events scan.basis scan.meets := by
  unfold check
  split
  next denied =>
    constructor
    · intro _
      obtain ⟨scan, member, touches⟩ := List.any_eq_true.mp denied
      exact ⟨scan, member, erased_iff.mpr touches⟩
    · intro _
      rfl
  next admitted =>
    constructor
    · intro refused
      contradiction
    · rintro ⟨scan, member, touches⟩
      exact False.elim (admitted (List.any_eq_true.mpr ⟨scan, member, erased_iff.mp touches⟩))

theorem checked_scan_answers [DecidableEq Key] [Ord Key]
    {events : List (Event Key Value)} {scans : List (ScanDomain Key)} {scan : ScanDomain Key}
    (checked : check events scans = .ok ()) (member : scan ∈ scans) (window : Window) :
    answer events scan.basis scan.meets window =
      .ok ((rows (events.filter (inCut scan.basis)) scan.basis).filterMap (project window)) := by
  have clean : ¬ Erased events scan.basis scan.meets := by
    intro erased
    have denied := refused_iff.mpr ⟨scan, member, erased⟩
    rw [checked] at denied
    contradiction
  have noTouch : events.any (erasureTouches scan.basis scan.meets) = false :=
    Bool.eq_false_iff.mpr (clean ∘ erased_iff.mpr)
  simp only [answer, noTouch, Bool.false_eq_true, ite_false]
  rw [← rows_cut events scan.basis]

#print axioms refused_iff
#print axioms checked_scan_answers

end RTDB.Query.ReadAdmission
