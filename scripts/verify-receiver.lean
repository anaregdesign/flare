import Receiver
open Whistle.Receiver

example (n i : Nat) (k : Kind) (busy : Bool) :
    react n i k busy = .bind ↔ i < n ∧ k = .data ∧ busy = false :=
  bind_iff n i k busy

example (events : List Event) (h : Event.resume ∉ events) :
    events.foldl move .parked = .parked := parked_until_resume events h

def actionName : Action → String
  | .reject => "reject"
  | .release => "release"
  | .bind => "bind"
  | .park => "park"
  | .refresh => "refresh"
  | .stop => "stop"

def main : IO Unit := do
  for n in [0, 1, 256, 4096, 8191, 8192, 8193] do
    IO.println s!"size\t{n}\t{admissible n}"
  for i in [0,1] do
    for pair in [("empty",Kind.empty), ("data",.data), ("fenced",.fenced), ("failure",.failure)] do
      for busy in [false,true] do
        IO.println s!"handle\t{i}\t{pair.1}\t{busy}\t{actionName (react 1 i pair.2 busy)}"
