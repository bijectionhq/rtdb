import RTDB.Link.Generated
import RTDB.Read.CertificatePage

namespace RTDB.Link.certificate_page

open RTDB.Read

theorem link_above (position after : Nat) :
    above position after ↔ CertificatePage.atOrAfter position after := by
  simp [above, CertificatePage.atOrAfter]

theorem link_bare (a b c : Bool) : bare a b c ↔ CertificatePage.bare a b c := by
  simp [bare, CertificatePage.bare, and_assoc]

theorem link_origin (position : Nat) (frame isSealed : Bool) :
    origin position frame isSealed ↔ CertificatePage.origin position frame isSealed := by
  simp [origin, CertificatePage.origin, and_assoc]

theorem link_at_birth (position : Nat) (stated : Option Int) (through : Nat) (signed : Option Int) :
    at_birth position stated through signed ↔ CertificatePage.atBirth position stated through signed := by
  simp [at_birth, CertificatePage.atBirth, CertificatePage.realPosition, and_assoc]

theorem link_within_birth (position : Nat) (stated : Option Int) (through : Nat) (signed : Option Int) :
    within_birth position stated through signed ↔
      CertificatePage.withinBirth position stated through signed := by
  unfold within_birth CertificatePage.withinBirth
  constructor
  · rintro ⟨bound, time⟩
    rcases Nat.lt_or_eq_of_le bound with before | same
    · exact Or.inl before
    · exact Or.inr ⟨same, time same⟩
  · rintro (before | ⟨same, time⟩)
    · exact ⟨Nat.le_of_lt before, fun same => absurd same (Nat.ne_of_lt before)⟩
    · exact ⟨Nat.le_of_eq same, fun _ => time⟩

theorem link_registry_base_spec (after : Nat) (selected : Option Nat) (start : Nat) (host : start < 2 ^ 64) :
    registry_base_spec after selected start = CertificatePage.registryBase after selected start := by
  unfold registry_base_spec CertificatePage.registryBase
  by_cases h : selected = some after ∧ after + 1 < start
  · have wide : selected = some after ∧ (start : Int) > (after : Int) + 1 := ⟨h.1, by have := h.2; omega⟩
    have cut : (start : Int) - 1 = ((start - 1 : Nat) : Int) := by have := h.2; omega
    rw [ite_eq_left wide, ite_eq_left h, cut,
      clipUnsigned_nat 64 (start - 1) (Nat.lt_of_le_of_lt (Nat.sub_le start 1) host)]
  · have narrow : ¬ (selected = some after ∧ (start : Int) > (after : Int) + 1) :=
      fun wide => h ⟨wide.1, by have := wide.2; omega⟩
    rw [ite_eq_right narrow, ite_eq_right h]

theorem link_birth_inputs_spec {S F : Type} [Nonempty S] [Nonempty F]
    (certificate : Bool) (isSealed : Option S) (frame : Option F) :
    birth_inputs_spec certificate isSealed frame = CertificatePage.birthInputs certificate isSealed frame := by
  cases certificate <;> cases isSealed <;> cases frame <;>
    simp [birth_inputs_spec, CertificatePage.birthInputs]

def rootOf {T : Type} : CertificatePage.BirthRoot T → BirthRoot T
  | .genesis root => .Genesis root
  | .imported root opened => .Imported root opened

theorem link_birth_root {T : Type} [Nonempty T] (source : CertificatePage.BirthRoot T) :
    birth_root (rootOf source) = CertificatePage.birthRoot source := by
  cases source with
  | genesis root => simp [birth_root, rootOf, CertificatePage.birthRoot]
  | imported root opened => cases opened <;> simp [birth_root, rootOf, CertificatePage.birthRoot]

theorem link_real_position (position : Nat) :
    real_position position ↔ CertificatePage.realPosition position := by
  simp [real_position, CertificatePage.realPosition]

theorem link_seal_inlined (strongest : Bool) (genesis sealBytes : Nat) :
    seal_inlined strongest genesis sealBytes ↔ CertificatePage.sealInlined strongest genesis sealBytes := by
  simp [seal_inlined, CertificatePage.sealInlined, and_assoc]

theorem link_digest_sized (length : Nat) :
    digest_sized length ↔ CertificatePage.digestSized length := by
  simp [digest_sized, CertificatePage.digestSized]

theorem link_signed_time_stands (signed stated : Option Int) :
    signed_time_stands signed stated ↔ CertificatePage.signedTime signed stated := by
  cases signed <;> simp [signed_time_stands, CertificatePage.signedTime]

theorem link_completes_window (complete : Bool) (endsAt requested : Option Nat) :
    completes_window complete endsAt requested ↔ CertificatePage.completes complete endsAt requested := by
  simp [completes_window, CertificatePage.completes]

theorem link_version_agrees (stated requested : Nat) :
    version_agrees stated requested ↔ CertificatePage.versionAgrees stated requested := by
  simp [version_agrees, CertificatePage.versionAgrees]

theorem link_owner_opening_bare (window selection : Bool) :
    owner_opening_bare window selection ↔ CertificatePage.ownerOpening window selection := by
  simp [owner_opening_bare, CertificatePage.ownerOpening]

theorem link_covers_database (tables : Nat) :
    covers_database tables ↔ CertificatePage.coversDatabase tables := by
  simp [covers_database, CertificatePage.coversDatabase]

theorem link_change_page_admitted (resumes : Bool) (position after : Nat) (owner inherited : Bool) :
    change_page_admitted resumes position after owner inherited ↔
      CertificatePage.changePage resumes position after owner inherited := by
  simp [change_page_admitted, link_above, CertificatePage.changePage, and_assoc]

theorem link_inherited_page_admitted (resumes : Bool) (position after : Nat) :
    inherited_page_admitted resumes position after ↔
      CertificatePage.inheritedPage resumes position after := by
  unfold inherited_page_admitted CertificatePage.inheritedPage CertificatePage.realPosition
  rw [link_above]
  constructor
  · rintro ⟨⟨asked, reached⟩, real⟩
    exact ⟨asked, reached, Nat.pos_of_ne_zero real⟩
  · rintro ⟨asked, reached, real⟩
    exact ⟨⟨asked, reached⟩, Nat.ne_of_gt real⟩

theorem link_inherited_evidence_bare (isSealed frame certificate owner : Bool) :
    inherited_evidence_bare isSealed frame certificate owner ↔
      CertificatePage.inheritedEvidence isSealed frame certificate owner := by
  simp [inherited_evidence_bare, link_bare, CertificatePage.inheritedEvidence]

theorem link_owner_page_bounds (resumes : Bool) (position after complete : Nat) :
    owner_page_bounds resumes position after complete ↔
      CertificatePage.ownerPage resumes position after complete := by
  simp [owner_page_bounds, link_above, CertificatePage.ownerPage, and_assoc]

theorem link_event_window_admitted (start stop : Option Nat) (later : Bool) :
    event_window_admitted start stop later ↔ CertificatePage.eventWindow start stop later := by
  cases stop <;> simp [event_window_admitted, CertificatePage.eventWindow]

theorem link_owner_evidence_bare (sameOwner isSealed frame certificate inherited : Bool) :
    owner_evidence_bare sameOwner isSealed frame certificate inherited ↔
      CertificatePage.ownerEvidence sameOwner isSealed frame certificate inherited := by
  simp [owner_evidence_bare, link_bare, CertificatePage.ownerEvidence, and_assoc]

def routeOf : CertificatePage.Route → OwnerRoute
  | .refuse => .Refuse
  | .checkEvents => .CheckEvents
  | .advanced => .Advanced

private theorem routeOf_if (p : Prop) [Decidable p] (x y : CertificatePage.Route) :
    routeOf (if p then x else y) = if p then routeOf x else routeOf y := by
  by_cases h : p <;> simp [h]

theorem link_owner_route_spec (resumed after position complete : Nat) (barePage : Bool) :
    owner_route_spec resumed after position complete barePage =
      routeOf (CertificatePage.ownerRoute resumed after position complete barePage) := by
  unfold owner_route_spec CertificatePage.ownerRoute
  have h : ((((¬ (barePage = true)) ∨ resumed ≠ after) ∨ position < after) ∨ position > complete) ↔
      (barePage = false ∨ resumed ≠ after ∨ position < after ∨ complete < position) := by
    cases barePage <;> simp [gt_iff_lt, or_assoc]
  rw [routeOf_if, routeOf_if]
  simp only [h, routeOf]

theorem link_scan_item {T : Type} [Nonempty T] (count : Nat) (item : Option T) :
    scan_item count item = CertificatePage.scanItem count item := by
  simp [scan_item, CertificatePage.scanItem]

theorem link_scan_shape (complete continued : Bool) :
    scan_shape complete continued ↔ CertificatePage.scanShape complete continued := by
  cases complete <;> cases continued <;> simp [scan_shape, CertificatePage.scanShape]

theorem link_scan_next {T : Type} [Nonempty T] (keyset ranked metadata : Bool) (next : Option T) :
    scan_next keyset ranked metadata next = CertificatePage.scanNext keyset ranked metadata next := by
  cases keyset <;> cases ranked <;> cases metadata <;> simp [scan_next, CertificatePage.scanNext]

theorem link_owner_history {T : Type} [Nonempty T] (epoch : Nat) (time : Option Int) (statedEpoch : Nat)
    (statedTime : Option Int) (candidate : T) :
    owner_history epoch time statedEpoch statedTime candidate =
      CertificatePage.ownerHistory epoch time statedEpoch statedTime candidate := by
  by_cases sameEpoch : epoch = statedEpoch <;> by_cases sameTime : time = statedTime <;>
    simp [owner_history, CertificatePage.ownerHistory, sameEpoch, sameTime]

theorem link_scan_tokens_spec {T : Type} [Nonempty T] (before after : Option (Bool × T)) :
    scan_tokens_spec before after = CertificatePage.scanTokens before after := by
  rcases before with _ | ⟨_ | _, _⟩ <;> rcases after with _ | ⟨_ | _, _⟩ <;>
    simp [scan_tokens_spec, CertificatePage.scanTokens, CertificatePage.boundToken]

#print axioms link_above
#print axioms link_bare
#print axioms link_origin
#print axioms link_at_birth
#print axioms link_within_birth
#print axioms link_registry_base_spec
#print axioms link_birth_inputs_spec
#print axioms link_birth_root
#print axioms link_real_position
#print axioms link_seal_inlined
#print axioms link_digest_sized
#print axioms link_signed_time_stands
#print axioms link_completes_window
#print axioms link_version_agrees
#print axioms link_owner_opening_bare
#print axioms link_covers_database
#print axioms link_change_page_admitted
#print axioms link_inherited_page_admitted
#print axioms link_inherited_evidence_bare
#print axioms link_owner_page_bounds
#print axioms link_event_window_admitted
#print axioms link_owner_evidence_bare
#print axioms link_owner_route_spec
#print axioms link_scan_item
#print axioms link_scan_shape
#print axioms link_scan_next
#print axioms link_owner_history
#print axioms link_scan_tokens_spec

end RTDB.Link.certificate_page
