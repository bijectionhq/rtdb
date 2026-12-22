import RTDB.Link.Generated
import RTDB.System.Multi.SeatOwnership
import RTDB.System.Multi.Succession

/-! Seat ownership. `cell/src/lifecycle/tenure.rs` and `cell-membership/src/membership/absence_step.rs` decide which writer
a residency installs, keeps, parks or replaces. `RTDB.System.Multi.SeatOwnership` composes the same decisions with the
register's tenures. -/

namespace RTDB.Link.seat_ownership

open RTDB.System.Multi

theorem link_admits (sealed_at lowest : Nat) (pinned : Bool) :
    admits sealed_at lowest pinned <-> SeatOwnership.admits sealed_at lowest pinned = true := by
  cases pinned <;> simp [admits, SeatOwnership.admits]

theorem link_serves (occupied names : Bool) :
    serves occupied names <-> SeatOwnership.serves occupied names = true := by
  cases occupied <;> simp [serves, SeatOwnership.serves]

theorem link_continues (held opened : Nat) (recorded : Bool) :
    continues held opened recorded <-> SeatOwnership.continues held opened recorded = true := by
  cases recorded <;> simp [continues, SeatOwnership.continues]

theorem link_authorizes (decided current : Nat) (same : Bool) :
    authorizes decided current same <-> SeatOwnership.authorizes decided current same = true := by
  cases same <;> simp [authorizes, SeatOwnership.authorizes]

theorem link_succeeds (predecessor current : Nat) (names : Bool) :
    succeeds predecessor current names <-> SeatOwnership.succeeds predecessor current names = true := by
  cases names <;> simp [succeeds, SeatOwnership.succeeds]

theorem link_covers (subject version : Nat) (same_writer : Bool) :
    covers subject version same_writer <-> SeatOwnership.covers subject version same_writer = true := by
  cases same_writer <;> simp [covers, SeatOwnership.covers]

/-! `cell/src/lifecycle/succession.rs`. The emitted enums map one to one. -/

def stageOf : Succession.Stage -> Stage
  | .hot => .Hot
  | .cold => .Cold
  | .ended => .End

def standOf : Succession.Stand -> Stand
  | .elsewhere => .Elsewhere
  | .ended => .Ended
  | .other => .Other
  | .here => .Here
  | .parked => .Parked

def endRouteOf : Succession.EndRoute -> EndRoute
  | .parked => .Parked
  | .disputed => .Disputed
  | .lastHot => .LastHot
  | .refused => .Refused

def lossRouteOf : Succession.LossRoute -> LossRoute
  | .declare => .Declare
  | .sealedOnward => .SealedOnward
  | .unproven => .Unproven
  | .declared => .Declared
  | .notLost => .NotLost
  | .notHot => .NotHot

def moveStepOf : Succession.MoveStep -> MoveStep
  | .fenced => .Fenced
  | .adopted => .Adopted

def landingOf : Succession.Landing -> Landing
  | .sealed selected exact => .Seal selected exact
  | .another => .Another
  | .unclear => .Unclear

def adoptionOf : Succession.Adoption -> Adoption
  | .adopted => .Adopted
  | .lost => .Lost
  | .unsettled => .Unsettled

theorem link_stand (in_pool : Bool) (stage : Succession.Stage) (mine : Bool) :
    stand in_pool (stageOf stage) mine = standOf (Succession.stand in_pool stage mine) := by
  cases in_pool <;> cases stage <;> cases mine <;> simp [stand, Succession.stand, stageOf, standOf]

theorem link_end_route (stage : Succession.Stage) (quarantined last : Bool) :
    end_route (stageOf stage) quarantined last = endRouteOf (Succession.endRoute stage quarantined last) := by
  cases stage <;> cases quarantined <;> cases last <;> simp [end_route, Succession.endRoute, stageOf, endRouteOf]

theorem link_loss_route (stage : Succession.Stage) (covered onward declared : Bool) :
    loss_route (stageOf stage) covered onward declared =
      lossRouteOf (Succession.lossRoute stage covered onward declared) := by
  cases stage <;> cases covered <;> cases onward <;> cases declared <;>
    simp [loss_route, Succession.lossRoute, stageOf, lossRouteOf]

theorem link_move_step (source destination : Bool) (version last_seal cut : Nat) :
    move_step source destination version last_seal cut =
      (Succession.moveStep source destination version last_seal cut).map moveStepOf := by
  have cast : (last_seal : Int) = (cut : Int) + 1 <-> last_seal = cut + 1 := by omega
  by_cases fenced : version = cut <;> by_cases next : last_seal = cut + 1 <;>
    cases source <;> cases destination <;>
    simp [move_step, Succession.moveStep, moveStepOf, cast, fenced, next]

theorem link_adoption (landing : Succession.Landing) (committed : Bool) :
    adoption (landingOf landing) committed = adoptionOf (Succession.adoption landing committed) := by
  cases landing with
  | sealed selected exact =>
    cases committed <;> cases selected <;> cases exact <;>
      simp [adoption, Succession.adoption, landingOf, adoptionOf]
  | another => cases committed <;> simp [adoption, Succession.adoption, landingOf, adoptionOf]
  | unclear => cases committed <;> simp [adoption, Succession.adoption, landingOf, adoptionOf]

#print axioms link_admits
#print axioms link_serves
#print axioms link_continues
#print axioms link_authorizes
#print axioms link_succeeds
#print axioms link_covers
#print axioms link_stand
#print axioms link_end_route
#print axioms link_loss_route
#print axioms link_move_step
#print axioms link_adoption

end RTDB.Link.seat_ownership
