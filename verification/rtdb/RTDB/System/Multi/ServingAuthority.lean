import RTDB.Cell.Standing
import RTDB.System.Multi.SeatedOpening

set_option autoImplicit false

namespace RTDB.System.Multi.ServingAuthority

open Cell.Standing
open Writer.SuspensionKind (Admission admits)
open WriterOpening (ordinary postOpen Reporter)

/-- Projection of pipeline/grant.rs, retaining exactly what an ordinary scope
and request-kind check read. The suspension scope and fence enrich refusals. -/
inductive SeatGrant where
  | serving (retired : Nat)
  | erasureOnly (retired : Nat)

inductive SeatKind where
  | serving
  | erasure

/-- `granted` of cell/src/lifecycle/seats/grant_step.rs (link area `grant_step`), which `seat_grant` calls, including the transient seat
of Amendment 8. Absence forgets the specific refusal, never the denial. -/
def grant : Standing → SeatKind → Option SeatGrant
  | .ended _, _ | .live _ (some _), _ => none
  | .live (.serving r) none, .serving
  | .live (.resuming _ r _) none, .serving => some (.serving r)
  | .live (.suspended ..) none, .serving => none
  | .live (.suspending _ _ r) none, _
  | .live (.suspended _ _ _ _ r) none, .erasure
  | .live (.serving r) none, .erasure
  | .live (.resuming _ r _) none, .erasure => some (.erasureOnly r)

def SeatGrant.admission : SeatGrant → Admission
  | .serving _ => .serving
  | .erasureOnly _ => .suspended

def SeatGrant.retired : SeatGrant → Nat
  | .serving r | .erasureOnly r => r

/-- A projection of the live seat at this call, after any restrict or
withdrawal. No persistence of a past delivery across calls is implied. -/
abbrev Current := Compose.DatabaseId → Compose.SessionId → Nat → Option SeatGrant

variable {current : Current} {db : Compose.DatabaseId} {id : Compose.SessionId}
  {epoch retired : Nat}

def Eligible (current : Current) (db : Compose.DatabaseId) (id : Compose.SessionId)
    (epoch : Nat) : Prop :=
  ∃ r, current db id epoch = some (.serving r) ∧ r < epoch

theorem eligible_iff (standing : Standing) (kind : SeatKind)
    (delivery : current db id epoch = grant standing kind) :
    Eligible current db id epoch ↔ kind = .serving ∧
      (match standing with
       | .live (.serving r) none | .live (.resuming _ r _) none => r < epoch
       | _ => False) := by
  unfold Eligible
  conv => lhs; rw [delivery]
  cases standing with
  | ended => simp [grant]
  | live service quarantine =>
    cases quarantine <;> cases service <;> cases kind <;> simp [grant]

theorem Eligible.ordinary (h : Eligible current db id epoch) :
    ∃ g, current db id epoch = some g ∧
      WriterOpening.ordinary (.serving epoch) g.admission g.retired epoch = true := by
  obtain ⟨r, now, fresh⟩ := h
  exact ⟨.serving r, now, by simp [WriterOpening.ordinary, SeatGrant.admission,
    SeatGrant.retired, fresh, admits]⟩

theorem Eligible.publication (h : Eligible current db id epoch) :
    ∃ g, current db id epoch = some g ∧ g.retired < epoch ∧
      admits g.admission .publication = true := by
  obtain ⟨r, now, fresh⟩ := h
  exact ⟨.serving r, now, fresh, rfl⟩

theorem withdrawn (gone : current db id epoch = none) : ¬ Eligible current db id epoch := by
  simp [Eligible, gone]

theorem narrowed (limited : current db id epoch = some (.erasureOnly retired)) :
    ¬ Eligible current db id epoch := by
  simp [Eligible, limited]

/-- Admission at a specified logical decision and its physical next slot.
The reporter, when present, is run by postOpen against the held ledger.
Family discharge and settlement are separate from this local gate. -/
def permits {E : Type} (basis : StreamBasis) (epoch tip reserved version next : Nat)
    (closure : Except E RecoveredImage.Ledger) (reporter : Option (Reporter E))
    (sample : RecoveredImage.Ledger → Except E Due.Report.Input)
    (seat : Option SeatGrant) : Prop :=
  basis.resume tip reserved = some (version, next) ∧
    ∃ g, seat = some g ∧
      ordinary (postOpen epoch tip closure reporter sample) g.admission g.retired epoch = true

variable {E : Type} {basis : StreamBasis} {tip reserved version next : Nat}
  {closure : Except E RecoveredImage.Ledger} {reporter : Option (Reporter E)}
  {sample : RecoveredImage.Ledger → Except E Due.Report.Input}

theorem permits_iff :
    permits basis epoch tip reserved version next closure reporter sample (current db id epoch) ↔
      basis.resume tip reserved = some (version, next) ∧
      postOpen epoch tip closure reporter sample = .serving epoch ∧ Eligible current db id epoch := by
  constructor
  · rintro ⟨resume, g, now, ok⟩
    cases g with
    | serving r =>
      have h := of_decide_eq_true (Bool.and_eq_true_iff.mp ok).1
      exact ⟨resume, h.1, r, now, h.2⟩
    | erasureOnly r => simp [ordinary, SeatGrant.admission, admits] at ok
  · rintro ⟨resume, phase, eligible⟩
    rw [permits, phase]
    exact ⟨resume, eligible.ordinary⟩

/-- Same replay and successful report, even the same live standing.
An erasure wake can erase but cannot justify the ordinary decision.
A reservation through 48 displaces that decision, without blocking all work. -/
theorem separate (ledger : RecoveredImage.Ledger) (send : Reporter E)
    (sample : RecoveredImage.Ledger → Except E Due.Report.Input) (input : Due.Report.Input)
    (sampled : sample ledger = .ok input)
    (reported : send ⟨2, .sealed 7⟩ (Due.Report.derive input .serving) = .ok ())
    (fresh : retired < 2) (room : reserved ≤ 47) :
    let standing := Standing.live (.serving retired) none
    let atEight := fun n => permits HistoryA.basis 2 7 n 47 8 (.ok ledger) (some send) sample
    atEight reserved (grant standing .serving) ∧
    ¬ atEight reserved (grant standing .erasure) ∧
    admits (SeatGrant.erasureOnly retired).admission .erasure = true ∧
    ¬ atEight reserved none ∧
    ¬ atEight 48 (grant standing .serving) ∧
    HistoryA.basis.resume 7 48 = some (48, 9) := by
  intro standing atEight
  have fits : HistoryA.basis.resume 7 reserved = some (47, 8) :=
    (StreamBasis.boundary_grant reserved).1.mpr room
  have displaced : HistoryA.basis.resume 7 48 = some (48, 9) :=
    (StreamBasis.boundary_grant 48).2
  refine ⟨⟨fits, .serving retired, rfl, ?_⟩, ?_, rfl, ?_, ?_, displaced⟩
  · simp [ordinary, postOpen, sampled, reported, SeatGrant.admission, SeatGrant.retired, fresh, admits]
  · simp [atEight, permits, standing, grant, ordinary, SeatGrant.admission, admits]
  · simp [atEight, permits]
  · simp [atEight, permits, displaced]

theorem failedReport (ledger : RecoveredImage.Ledger) (send : Reporter E)
    (input : Due.Report.Input) (err : E) (sampled : sample ledger = .ok input)
    (failed : send ⟨epoch, .sealed tip⟩ (Due.Report.derive input .serving) = .error err) :
    ¬ permits basis epoch tip reserved version next (.ok ledger) (some send) sample
      (current db id epoch) := by
  rw [permits_iff]
  simp [postOpen, sampled, failed]

end RTDB.System.Multi.ServingAuthority
