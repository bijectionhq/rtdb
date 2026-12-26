import RTDB.Link.Generated
import RTDB.Read.WireEvidence

namespace RTDB.Link.wire_evidence

open RTDB.Read.WireEvidence

theorem link_frame_fits (width available : Nat) :
    frame_fits width available ↔ frameFits width available := by
  simp [frame_fits, frameFits]

theorem two_payloads (first second available : Nat) :
    (frame_fits first available ∧ frame_fits second (available - first)) ↔
      first + second ≤ available := by
  simpa only [link_frame_fits] using consecutive_frames first second available

#print axioms link_frame_fits
#print axioms two_payloads

theorem link_has_record (answer recipe : Nat) (contributors : Bool) :
    has_record answer recipe contributors ↔ reusable answer recipe contributors := by
  simp [has_record, reusable, or_assoc]

theorem link_permits_record (unwitnessed recorded : Bool) :
    permits_record unwitnessed recorded ↔ permitted unwitnessed recorded := by
  cases unwitnessed <;> cases recorded <;> simp [permits_record, permitted]

def dependencyOf : FootprintEvidence → Dependency
  | .Derived => .derived
  | .PlaceWide => .placeWide
  | .Unwitnessed => .unwitnessed

theorem link_permits_footprint (unwitnessed : Bool) (dependency : Option FootprintEvidence) :
    permits_footprint unwitnessed dependency ↔ footprintPermitted unwitnessed (dependency.map dependencyOf) := by
  cases dependency with
  | none => cases unwitnessed <;> simp [permits_footprint, footprintPermitted]
  | some dep =>
    cases dep <;> cases unwitnessed <;> simp [permits_footprint, footprintPermitted, dependencyOf]

theorem admitted_parts_are_empty (parts : List Component) (recorded : Bool)
    (projection : recorded = true ↔ ∃ p ∈ parts, has_record p.answer p.recipe p.contributors)
    (accepted : permits_record true recorded) :
    ∀ p ∈ parts, p.answer = 0 ∧ p.recipe = 0 ∧ p.contributors = false := by
  refine every_component_empty parts recorded ?_ ((link_permits_record _ _).mp accepted)
  simpa only [link_has_record] using projection

theorem admitted_answer_has_no_witness (parts : List Component) (recorded : Bool)
    (footprints : List (Option FootprintEvidence))
    (projection : recorded = true ↔ ∃ p ∈ parts, has_record p.answer p.recipe p.contributors)
    (accepted : permits_record true recorded)
    (agreement : ∀ d ∈ footprints, permits_footprint true d) :
    (∀ p ∈ parts, p.answer = 0 ∧ p.recipe = 0 ∧ p.contributors = false) ∧
    (∀ d ∈ footprints, d = some .Unwitnessed) := by
  have whole : ∀ d ∈ footprints.map (Option.map dependencyOf), footprintPermitted true d := by
    intro d member
    obtain ⟨wire, present, rfl⟩ := List.mem_map.mp member
    exact (link_permits_footprint true wire).mp (agreement wire present)
  have records : recorded = true ↔ ∃ p ∈ parts, reusable p.answer p.recipe p.contributors := by
    simpa only [link_has_record] using projection
  obtain ⟨empty, marked⟩ := unwitnessed_answer parts recorded _ records ((link_permits_record _ _).mp accepted) whole
  refine ⟨empty, ?_⟩
  intro d member
  have mark := marked (d.map dependencyOf) (List.mem_map.mpr ⟨d, member, rfl⟩)
  cases d with
  | none => simp at mark
  | some dep => cases dep <;> simp [dependencyOf] at mark ⊢

theorem link_within_budget (many : Bool) (frame memory : Nat) :
    within_budget many frame memory ↔ decoderBudget many frame memory := by
  cases many <;> simp [within_budget, decoderBudget]

theorem link_one_page (complete speculative audit : Bool) (answers : Nat) :
    one_page complete speculative audit answers ↔ committedPage complete speculative audit answers := by
  cases complete <;> cases speculative <;> cases audit <;> simp [one_page, committedPage]

theorem link_same_database_spec (received requested : List UInt8) :
    same_database_spec received requested ↔ addressed received requested := by
  simp [same_database_spec, addressed]

theorem link_envelope_spec (received requested : List UInt8) (present : Bool) :
    envelope_spec received requested present ↔ addressedOutcome received requested present := by
  simp [envelope_spec, link_same_database_spec, addressedOutcome]

theorem link_select_cut_spec (database request : List UInt8) (position requested : Nat) (timed : Bool) :
    select_cut_spec database request position requested timed ↔ exactCut database request position requested timed := by
  cases timed <;> simp [select_cut_spec, link_same_database_spec, exactCut, and_assoc, Nat.pos_iff_ne_zero]

theorem envelope_and_cut_agree {received database request : List UInt8} {position requested : Nat}
    {present timed : Bool}
    (outcome : envelope_spec received request present)
    (cut : select_cut_spec database request position requested timed) :
    present = true ∧ received = database ∧ database = request ∧ received.length = 16 ∧
      position = requested ∧ (requested = 0 → timed = false) :=
  addressed_selection ((link_envelope_spec _ _ _).mp outcome) ((link_select_cut_spec _ _ _ _ _).mp cut)

#print axioms link_same_database_spec
#print axioms link_envelope_spec
#print axioms link_select_cut_spec
#print axioms envelope_and_cut_agree

theorem link_primary_rows (bytes : Nat) (resume metadata : Bool) :
    primary_rows bytes resume metadata ↔ primaryPayload bytes resume metadata := by
  cases resume <;> cases metadata <;> simp [primary_rows, primaryPayload]

theorem link_strict_scan_certificate_valid (strictScan hasWindow : Bool) :
    strict_scan_certificate_valid strictScan hasWindow ↔ scanWindow strictScan hasWindow := by
  cases strictScan <;> simp [strict_scan_certificate_valid, scanWindow]

theorem link_exact_seal_required (asked : Bool) (position : Option Nat) (strictScan : Bool) :
    exact_seal_required asked position strictScan ↔ exactSealRequired asked position strictScan := by
  cases strictScan <;> simp [exact_seal_required, exactSealRequired, and_assoc]

def sealOfferOf : SealForm → SealOffer
  | .Absent => .absent
  | .Covering => .covering
  | .Exact bytes => .batch bytes

theorem link_seal_kind_admitted (wantsExact : Bool) (form : SealForm) :
    seal_kind_admitted wantsExact form ↔ sealPermitted wantsExact (sealOfferOf form) := by
  cases form <;> cases wantsExact <;> simp [seal_kind_admitted, sealPermitted, sealOfferOf]

theorem ordinary_cut_has_inline_genesis {position : Nat} {form : SealForm} (positive : position ≠ 0)
    (checked : exact_seal_required true (some position) false → seal_kind_admitted true form) :
    (∃ n, sealOfferOf form = .batch n ∧ 0 < n) ∧ ¬ seal_kind_admitted false form := by
  simp only [link_exact_seal_required, link_seal_kind_admitted] at checked
  rw [link_seal_kind_admitted]
  exact requested_batch positive checked

#print axioms link_seal_kind_admitted
#print axioms ordinary_cut_has_inline_genesis

theorem link_read_stream_should_stop (complete strictScan : Bool) :
    read_stream_should_stop complete strictScan ↔ terminalRead complete strictScan := by
  simp [read_stream_should_stop, terminalRead]

theorem checked_page_obligations {asked strictScan hasWindow complete : Bool} {position : Option Nat}
    (checked : strict_scan_certificate_valid strictScan hasWindow) :
    (strictScan = true → hasWindow = true ∧ read_stream_should_stop complete strictScan ∧
      ¬ exact_seal_required asked position strictScan) ∧
    (¬ read_stream_should_stop complete strictScan → complete = false ∧
      (exact_seal_required asked position strictScan ↔ asked = true ∧ position ≠ some 0)) := by
  simp only [link_read_stream_should_stop, link_exact_seal_required]
  exact read_page_obligations ((link_strict_scan_certificate_valid _ _).mp checked)

#print axioms link_strict_scan_certificate_valid
#print axioms link_exact_seal_required
#print axioms link_read_stream_should_stop
#print axioms checked_page_obligations

theorem link_family_cursor_len_valid (bytes maximum : Nat) :
    family_cursor_len_valid bytes maximum ↔ familyToken bytes maximum := by
  simp [family_cursor_len_valid, familyToken]

theorem link_read_uses_family_resume (queries : Nat) (hasSection family : Bool) :
    read_uses_family_resume queries hasSection family ↔ familyResume queries hasSection family := by
  cases hasSection <;> cases family <;> simp [read_uses_family_resume, familyResume, and_assoc]

theorem oversized_family_read {queries token maximum frame field scanGrowth queryGrowth credit envelope allowance : Nat}
    {hasSection family : Bool}
    (eligible : credit = 0 ∨ (read_uses_family_resume queries hasSection family ∧
      family_cursor_len_valid token maximum ∧ credit = field + scanGrowth + queryGrowth))
    (charged : frame - credit ≤ envelope) (bounded : credit ≤ allowance) (extra : envelope < frame) :
    queries = 1 ∧ hasSection = false ∧ family = true ∧ 0 < token ∧ token ≤ maximum ∧
      frame ≤ envelope + field + scanGrowth + queryGrowth ∧ frame ≤ envelope + allowance := by
  simp only [link_read_uses_family_resume, link_family_cursor_len_valid] at eligible
  exact family_budget eligible charged bounded extra

#print axioms link_family_cursor_len_valid
#print axioms link_read_uses_family_resume
#print axioms oversized_family_read

theorem link_section_credit (token maximum : Nat) (database : Option Nat) :
    section_credit token maximum database ↔ sectionCredit token maximum database := by
  simp [section_credit, sectionCredit, and_assoc]

#print axioms link_section_credit
#print axioms section_budget

theorem link_answer_spec (witnessed : Bool) (bytes : Option Nat) (resume metadata : Bool) :
    answer_spec witnessed bytes resume metadata ↔ witnessedPayload witnessed bytes resume metadata := by
  cases witnessed <;> cases bytes <;> cases resume <;> cases metadata <;>
    simp [answer_spec, witnessedPayload, primaryPayload]

theorem admitted_primary_footprint {complete speculative audit witnessed resume metadata : Bool}
    {answers : Nat} {bytes : Option Nat} (dependency : Option FootprintEvidence)
    (page : one_page complete speculative audit answers)
    (rows : answer_spec witnessed bytes resume metadata)
    (checked : witnessed = true → permits_footprint false dependency) :
    answers = 1 ∧ (∃ n, bytes = some n ∧ 0 < n) ∧
      (speculative || audit || resume || metadata) = false ∧ dependency ≠ some .Unwitnessed := by
  obtain ⟨count, payload, flags, noMarker⟩ := usable_primary (dependency.map dependencyOf)
    ((link_one_page _ _ _ _).mp page) ((link_answer_spec _ _ _ _).mp rows)
    (fun agreed => (link_permits_footprint false dependency).mp (checked agreed))
  exact ⟨count, payload, flags, fun marked => noMarker (by simp [marked, dependencyOf])⟩

#print axioms link_answer_spec
#print axioms admitted_primary_footprint

theorem link_known_opening (certificate : Option Bool) :
    known_opening certificate ↔ knownOpening certificate := by
  cases certificate with
  | none => simp [known_opening, knownOpening]
  | some single => cases single <;> simp [known_opening, knownOpening]

theorem link_page_evidence_spec (certificate : Option Bool) (position : Nat) (version through : Option Nat) :
    page_evidence_spec certificate position version through ↔ pageEvidence certificate position version through := by
  cases version <;> cases through <;> simp [page_evidence_spec, pageEvidence, knownOpening]

theorem admitted_absence {database request : List UInt8} {position requested : Nat}
    {timed : Bool} {certificate : Option Bool} {through : Option Nat}
    (cut : select_cut_spec database request position requested timed)
    (evidence : page_evidence_spec certificate position none through) :
    known_opening certificate ∧ ∃ looked, through = some looked ∧ requested ≤ looked := by
  obtain ⟨opening, horizon⟩ := selected_absence ((link_select_cut_spec _ _ _ _ _).mp cut)
    ((link_page_evidence_spec _ _ _ _).mp evidence)
  exact ⟨(link_known_opening _).mpr opening, horizon⟩

#print axioms link_page_evidence_spec
#print axioms admitted_absence

theorem link_read_envelope_spec (effect : Int) (recorded : Bool) (work : Nat) :
    read_envelope_spec effect recorded work ↔ refusedRead effect recorded work := by
  cases recorded <;> simp [read_envelope_spec, refusedRead, and_assoc]

theorem link_single_log_owner (named placed : Bool) :
    single_log_owner named placed ↔ singleLogOwner named placed := by
  cases named <;> cases placed <;> simp [single_log_owner, singleLogOwner]

theorem link_smaller_page_spec (kind : Int) :
    smaller_page_spec kind ↔ pageBound kind := by
  simp [smaller_page_spec, pageBound]

def boundKindOf : LimitClass → BoundKind
  | .Unknown => .unknown
  | .PageBytes => .pageBytes
  | .Other => .other

theorem link_ordinary_bound (kind : LimitClass) (coordinate : Bool) :
    ordinary_bound kind coordinate ↔ ordinaryBound (boundKindOf kind) coordinate := by
  cases kind <;> cases coordinate <;> simp [ordinary_bound, ordinaryBound, boundKindOf]

theorem link_read_dependency_spec (missing : Bool) (version through : Option Nat) :
    read_dependency_spec missing version through ↔ refusalEvidence missing version through := by
  cases missing <;> cases version <;> cases through <;>
    simp [read_dependency_spec, refusalEvidence, pageEvidence, knownOpening]

theorem retry_excludes_delivery {kind : LimitClass} {tag : Int} {coordinate missing : Bool}
    {version through : Option Nat}
    (ordinary : ordinary_bound kind coordinate)
    (custody : read_dependency_spec missing version through)
    (retry : smaller_page_spec tag) :
    coordinate = false ∧ (tag = 4 ∨ tag = 18) ∧
      (missing = true ∨ page_evidence_spec none 0 version through) := by
  rw [link_page_evidence_spec]
  exact ordinary_retry_evidence ((link_ordinary_bound _ _).mp ordinary)
    ((link_read_dependency_spec _ _ _).mp custody) ((link_smaller_page_spec _).mp retry)

#print axioms link_ordinary_bound
#print axioms link_read_dependency_spec
#print axioms retry_excludes_delivery

theorem smaller_page_evidence {effect kind : Int} {work : Nat} {recorded : Bool}
    {owners : List (Bool × Bool)}
    (envelope : read_envelope_spec effect recorded work)
    (allOwners : ∀ o ∈ owners, single_log_owner o.1 o.2)
    (limit : smaller_page_spec kind) :
    effect = 1 ∧ recorded = false ∧ work = 0 ∧
      (∀ o ∈ owners, o = (true, false)) ∧ (kind = 4 ∨ kind = 18) :=
  smaller_page_keeps_read_only (owners := owners) ((link_read_envelope_spec _ _ _).mp envelope)
    (fun o member => (link_single_log_owner _ _).mp (allOwners o member))
    ((link_smaller_page_spec _).mp limit)

#print axioms link_read_envelope_spec
#print axioms link_single_log_owner
#print axioms link_smaller_page_spec
#print axioms smaller_page_evidence

theorem link_erased_since_basis_spec (code : Option (List UInt8)) (erased : List UInt8) :
    erased_since_basis_spec code erased ↔ erasureName code erased := by
  simp [erased_since_basis_spec, erasureName]

def routeOf : Status → ReadRoute
  | .Unavailable => .unavailable
  | .RowPageUnbounded => .storage
  | .MessageSize => .messageSize
  | .Erased => .erased
  | .Other => .other

theorem link_status_spec (lost exhausted large : Bool) (code : Option (List UInt8)) (erased : List UInt8) :
    routeOf (status_spec lost exhausted large code erased) = statusRoute lost exhausted large code erased := by
  cases lost <;> cases exhausted <;> cases large <;> by_cases he : code = some erased <;>
    simp [status_spec, link_erased_since_basis_spec, erasureName, statusRoute, routeOf, he]

theorem forwarded_erasure (lost exhausted large : Bool) (code : Option (List UInt8)) (erased : List UInt8) :
    routeOf (status_spec lost exhausted large code erased) = .erased ↔
      lost = false ∧ exhausted = false ∧ large = false ∧ erased_since_basis_spec code erased := by
  rw [link_status_spec, link_erased_since_basis_spec]
  exact erasure_requires_name lost exhausted large code erased

theorem distinct_work_limits (code : Option (List UInt8)) (erased : List UInt8) :
    routeOf (status_spec false true false code erased) ≠ routeOf (status_spec false false true code erased) := by
  rw [link_status_spec, link_status_spec]
  exact storage_excludes_message_limit code erased

#print axioms link_erased_since_basis_spec
#print axioms link_status_spec
#print axioms forwarded_erasure
#print axioms distinct_work_limits

theorem link_cursor_shape (arity bytes : Nat) (timed : Bool) :
    cursor_shape arity bytes timed ↔ cursorShape arity bytes timed := by
  cases timed <;> simp [cursor_shape, cursorShape]

theorem link_cursor_position_spec (arity : Nat) (key : Option (List UInt8)) (tail : Option (Option Int)) :
    cursor_position_spec arity key tail = cursorPosition arity key tail := by
  cases key with
  | none => cases tail <;> rfl
  | some bytes =>
    cases tail with
    | none => rfl
    | some stamp => cases stamp <;> simp [cursor_position_spec, cursorPosition]

theorem canonical_cursor (arity : Nat) (key : Option (List UInt8)) (tail : Option (Option Int))
    (bytes : List UInt8) (time : Option Int) :
    cursor_position_spec arity key tail = some (bytes, time) ↔
      key = some bytes ∧ tail = some time ∧ cursor_shape arity bytes.length time.isSome := by
  rw [link_cursor_position_spec, cursor_fields, link_cursor_shape]

#print axioms link_cursor_position_spec
#print axioms canonical_cursor

theorem link_after_key (greater equal : Bool) (previous next : Option Int) :
    after_key greater equal previous next ↔ afterKey greater equal previous next := by
  cases previous <;> cases next <;> simp [after_key, afterKey]

theorem resumed_page {n m left right : Nat} {greater equal : Bool} {x y : Option Int}
    (first : cursor_shape n left x.isSome) (second : cursor_shape m right y.isSome)
    (progress : after_key greater equal x y) :
    n = m ∧ 0 < left ∧ 0 < right :=
  continuation_shape ((link_cursor_shape _ _ _).mp first) ((link_cursor_shape _ _ _).mp second)
    ((link_after_key _ _ _ _).mp progress)

theorem same_storage_key {x y : Option Int} (progress : after_key false true x y) :
    ∃ a b, x = some a ∧ y = some b ∧ a < b :=
  same_key_requires_later_time ((link_after_key _ _ _ _).mp progress)

theorem admitted_child_fits (left right : Bool) (frame memory childFrame childMemory : Nat)
    (accepted : within_budget (left || right) frame memory)
    (wire : childFrame ≤ frame) (allocation : childMemory ≤ memory) :
    within_budget right childFrame childMemory := by
  exact (link_within_budget _ _ _).mpr (child_budget ((link_within_budget _ _ _).mp accepted) wire allocation)

#print axioms link_within_budget
#print axioms link_one_page
#print axioms link_primary_rows
#print axioms link_known_opening
#print axioms link_cursor_shape
#print axioms link_after_key
#print axioms resumed_page
#print axioms same_storage_key
#print axioms admitted_child_fits
#print axioms link_has_record
#print axioms link_permits_record
#print axioms link_permits_footprint
#print axioms admitted_parts_are_empty
#print axioms admitted_answer_has_no_witness

theorem link_next_exceeds (prior most ceiling : Nat) :
    next_exceeds prior most ceiling ↔ nextExceeds prior most ceiling := by
  simp only [next_exceeds, nextExceeds, Nat.lt_min]
  omega

theorem admitted_occurrence {left over : Bool} {frame memory width remaining childMemory prior most ceiling : Nat}
    (whole : within_budget (left || over) frame memory)
    (tail : remaining ≤ frame) (fits : frame_fits width remaining)
    (allocation : childMemory ≤ memory)
    (flag : over = true ↔ next_exceeds prior most ceiling) (bounded : most < ceiling) :
    prior < most ∧ within_budget over width childMemory := by
  obtain ⟨room, child⟩ := counted_child_budget ((link_within_budget _ _ _).mp whole) tail
    ((link_frame_fits _ _).mp fits) allocation (flag.trans (link_next_exceeds _ _ _)) bounded
  exact ⟨room, (link_within_budget _ _ _).mpr child⟩

#print axioms link_next_exceeds
#print axioms admitted_occurrence

end RTDB.Link.wire_evidence
