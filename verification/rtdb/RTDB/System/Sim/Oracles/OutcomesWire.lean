import Std.Data.TreeMap
import RTDB.System.Sim.Wire

set_option autoImplicit false

namespace RTDB.System.Sim

open Lean

structure ClientExchange where
  request : Nat
  answers : List Nat
  deriving DecidableEq, Repr

private def recordExchange (requests : Std.TreeMap Nat (List Nat)) (row : Json) :
    Except String (Std.TreeMap Nat (List Nat)) := do
  match ← row.getObjValAs? String "kind" with
  | "request" => return requests.insert (← row.getObjValAs? Nat "seq") []
  | "answer" =>
    let request ← row.getObjValAs? Nat "request"
    let some replies := requests[request]? | throw "client answer has no preceding request"
    let result ← row.getObjVal? "result"
    if (← result.getObjValAs? String "kind") == "refused" then
      let _ ← result.getObjValAs? String "class"
    return requests.insert request ((← row.getObjValAs? Nat "seq") :: replies)
  | _ => return requests

def traceClientExchanges (input : String) : Except String (List ClientExchange) := do
  let rows ← decodeFramedBody input
  let requests ← rows.foldlM recordExchange ∅
  return requests.toList.map fun (request, answers) => ⟨request, answers.reverse⟩

def completedClientRequests : Oracle (List ClientExchange) where
  name := .outcomes
  Holds := fun exchanges => ∀ exchange ∈ exchanges, exchange.answers.length = 1
  check := fun exchanges => exchanges.all fun exchange => decide (exchange.answers.length = 1)
  decides := by
    intro exchanges
    simp only [List.all_eq_true, decide_eq_true_eq]
  antecedent := fun exchanges => !exchanges.isEmpty

theorem unanswered_client_request_rejected :
    completedClientRequests.check [⟨2, []⟩] = false := by decide

theorem repeated_client_answer_rejected :
    completedClientRequests.check [⟨2, [3, 5]⟩] = false := by decide

private def exchanges (answers : List String) : String :=
  let finish := (Json.mkObj [("kind", toJson "finish"), ("seq", toJson (answers.length + 3))]).compress
  String.intercalate "\n"
    ([r#"{"kind":"start","version":2,"seed":0}"#,
      r#"{"kind":"request","seq":1,"identity":"client-a","database":7,"protocol":"flight","op":{"kind":"point","key":[17]},"token":null,"cause":[]}"#,
      r#"{"kind":"request","seq":2,"identity":"client-b","database":7,"protocol":"pgwire","op":{"kind":"commit"},"token":null,"cause":[]}"#] ++ answers ++ [finish])

private def answerRows := [
  r#"{"kind":"answer","seq":3,"request":2,"cut":null,"result":{"kind":"unknown"},"cause":[]}"#,
  r#"{"kind":"answer","seq":4,"request":1,"cut":null,"result":{"kind":"refused","class":"rtdb/journal-regressed"},"cause":[]}"#]

#eval show IO Unit from do
  let trace := exchanges answerRows
  for input in [trace, trace.replace "\"version\":2" "\"version\":3"] do
    match traceClientExchanges input with
    | .ok facts =>
      unless facts == [⟨1, [4]⟩, ⟨2, [3]⟩] && completedClientRequests.check facts do
        throw (IO.userError "answers did not retain their request coordinates")
    | .error reason => throw (IO.userError reason)

  for answers in [answerRows.take 1, answerRows ++
      [r#"{"kind":"answer","seq":5,"request":2,"cut":null,"result":{"kind":"unknown"},"cause":[]}"#]] do
    match traceClientExchanges (exchanges answers) with
    | .ok facts =>
      if completedClientRequests.check facts then
        throw (IO.userError "an absent or duplicate terminal answer passed O-Outcomes")
    | .error reason => throw (IO.userError reason)

  match traceClientExchanges (trace.replace "\"request\":2" "\"request\":4") with
  | .error "client answer has no preceding request" => pure ()
  | _ => throw (IO.userError "a detached answer was accepted")

end RTDB.System.Sim
