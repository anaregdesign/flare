import DeliveryPolicy

namespace Whistle.Sdk

/-!
Issues #1 and #22. Check the public Pull binding and the two deadline
windows after decoding. Times are signed Unix milliseconds. Transport
identity, payload bounds and identifier syntax are checked separately.
Only the server can authenticate the token or decide whether a lease is live.
-/

structure Route where
  subscription : String
  lane : Nat
  partition : Nat
  deriving DecidableEq

structure Request extends Route where
  consumer : String
  deriving DecidableEq

structure Identity where
  publicationId : String
  cycle : Nat
  deliveryId : String
  deriving DecidableEq

structure Delivery extends Route, Identity where
  notBefore : Int
  expiresAt : Int
  deadline : Int
  pushDeadline : Int

structure Receipt extends Request, Identity where
  tokenBytes : Nat
  deriving DecidableEq

def inWindow (d : Delivery) : Bool :=
  decide (0 ≤ d.notBefore ∧ d.notBefore < d.deadline ∧
          (d.expiresAt = 0 ∨ d.deadline ≤ d.expiresAt))

def pull (q : Request) : Option Delivery → Option Receipt → Bool
  | none, none => true
  | some d, some r =>
    inWindow d && decide (d.pushDeadline = 0 ∧ d.toRoute = q.toRoute ∧
      r.toRequest = q ∧ r.toIdentity = d.toIdentity ∧ r.tokenBytes = 32)
  | _, _ => false

def push (d : Delivery) : Bool :=
  inWindow d && decide (d.notBefore < d.pushDeadline ∧ d.pushDeadline ≤ d.deadline)

-- An accepted reply is empty or contains both halves with precisely the
-- required public scope, reservation identity and token size.
theorem pull_iff (q : Request) (delivery : Option Delivery) (receipt : Option Receipt) :
    pull q delivery receipt = true ↔
      (delivery = none ∧ receipt = none) ∨
      ∃ d, delivery = some d ∧ receipt = some ⟨q, d.toIdentity, 32⟩ ∧
        d.toRoute = q.toRoute ∧ d.pushDeadline = 0 ∧
        0 ≤ d.notBefore ∧ d.notBefore < d.deadline ∧
        (d.expiresAt = 0 ∨ d.deadline ≤ d.expiresAt) := by
  cases delivery <;> cases receipt with
  | none => simp [pull]
  | some r =>
    cases r
    simp [pull, inWindow, and_assoc, and_left_comm, and_comm]

-- The same receipt cannot be used across polls by different consumers
-- or for another publication, cycle or delivery ID.
theorem unique_binding (q q' : Request) (d d' : Delivery) (r : Receipt)
    (first : pull q (some d) (some r) = true)
    (second : pull q' (some d') (some r) = true) :
    q = q' ∧ d.toIdentity = d'.toIdentity := by
  simp [pull] at first second
  grind

theorem push_iff (d : Delivery) :
    push d = true ↔ 0 ≤ d.notBefore ∧ d.notBefore < d.pushDeadline ∧
      d.pushDeadline ≤ d.deadline ∧ (d.expiresAt = 0 ∨ d.deadline ≤ d.expiresAt) := by
  simp [push, inWindow]
  omega

theorem disjoint (q : Request) (d : Delivery) (r : Option Receipt)
    (ok : pull q (some d) r = true) : push d = false := by
  simp [pull_iff] at ok
  rw [Bool.eq_false_iff, ne_eq, push_iff]
  omega

-- A bounded server lease dispatched after release with positive timeout
-- satisfies the SDK's Push window, including when clipped exactly to TTL.
theorem policy_push (route : Route) (id : Identity) (a : DeliveryPolicy.Lease)
    (release ttl sent timeout : Nat) (bound : DeliveryPolicy.Bounded ttl a)
    (due : release ≤ a.reserved) (dispatch : a.reserved ≤ sent) (positive : 0 < timeout) :
    push ⟨route, id, release, ttl, a.deadline, DeliveryPolicy.pushDeadline a sent timeout⟩ = true := by
  rw [push_iff]
  simp only [DeliveryPolicy.pushDeadline]
  unfold DeliveryPolicy.Bounded at bound
  omega

end Whistle.Sdk
