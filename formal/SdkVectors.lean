import Lean.Data.Json
import Sdk

/- Run with lake env lean --run SdkVectors.lean after lake build.
   Emit one projection per line. The test supplies valid payload and origin. -/
open Lean Whistle.Sdk

deriving instance ToJson for Request, Delivery, Receipt

structure Sample where
  mode : String
  request : Request
  delivery : Option Delivery
  receipt : Option Receipt
  accepted : Bool
  deriving ToJson

def emitPull (q : Request) (d : Option Delivery) (r : Option Receipt) : IO Unit :=
  IO.println (toJson (Sample.mk "pull" q d r (pull q d r))).compress

def emitPush (q : Request) (d : Delivery) : IO Unit :=
  IO.println (toJson (Sample.mk "push" q d none (push d))).compress

def main : IO Unit := do
  let q : Request := ⟨⟨"mail", 1, 0⟩, "worker"⟩
  let d : Delivery := ⟨q.toRoute, ⟨"pub", 0, "attempt"⟩, 1, 0, 2, 0⟩
  let r : Receipt := ⟨q, d.toIdentity, 32⟩
  emitPull q none none
  emitPull q d none
  emitPull q none r
  for other in [{r with subscription := "audit"}, {r with lane := 2}, {r with partition := 1},
                {r with consumer := "other"}, {r with publicationId := "other"},
                {r with cycle := 1}, {r with deliveryId := "other"},
                {r with tokenBytes := 31}, {r with tokenBytes := 33}] do
    emitPull q d (some other)
  for other in [{q with subscription := "audit"}, {q with lane := 2},
                {q with partition := 1}, {q with consumer := "other"}] do
    emitPull other d r
  emitPull q (some {d with subscription := "audit"}) r
  emitPull q (some {d with partition := 1}) r
  let redrive := {q with lane := 2}
  let retry : Delivery := {d with lane := 2, cycle := 1, deliveryId := "retry"}
  emitPull q retry (some ⟨q, retry.toIdentity, 32⟩)
  emitPull redrive retry (some ⟨redrive, retry.toIdentity, 32⟩)
  emitPull redrive retry (some ⟨redrive, d.toIdentity, 32⟩)
  emitPush redrive {retry with pushDeadline := 2}
  -- Enumerate the same 72 signed timestamp combinations in both modes.
  for release in [-1, 0, 1] do
    for ttl in [0, 1, 2] do
      for lease in [1, 2] do
        for http in [0, 1, 2, 3] do
          let timed : Delivery := {d with
            notBefore := release, expiresAt := ttl, deadline := lease, pushDeadline := http}
          emitPull q timed r
          emitPush q timed
