import Settlement
import History

open Whistle

-- Each line contains an input trace and the projected observations.
-- All time offsets are in milliseconds. Keep the reference decisions
-- in the verified modules, separate from this serialization adapter.
def start : Settlement.Head := ⟨.idle, 0, 0⟩

-- L3. Each row requests one real reservation, optional extension, completion
-- or silence, then recovery. op 3 and 4 reconcile a committed ACK or NACK
-- whose first response was lost. Replay of the same durable transition is
-- represented by one successful abstract command per the model assumptions.
def policy (budget : Nat) : DeliveryPolicy.Retry :=
  if budget = 1 then ⟨1,1000,8000,2,false,by decide,by decide,by decide⟩
  else DeliveryPolicy.defaults

def evaluate (ttlOffset age target op budget : Nat) : String :=
  let base := 100000
  let ttl := if ttlOffset = 0 then 0 else ttlOffset + base
  let now := base + age
  let a := DeliveryPolicy.reserve ttl base 7 false
  let lease := if target = 0 then a else DeliveryPolicy.extend ttl a ⟨7,base,base + target⟩
  let opened := Settlement.step budget false start (.check true)
  let success := (op == 0 || op == 3) && decide (now < lease.deadline)
  let elapsed := decide (¬DeliveryPolicy.Live ttl now)
  let done := if op == 2 && decide (now < lease.deadline) then opened
    else Settlement.step budget elapsed opened (.close true success)
  let due := match done.phase, DeliveryPolicy.failure (policy budget) ttl now 1 0 with
    | .idle, .waiting t => t
    | _, _ => 0
  let phase := match done.phase with
    | .idle => "waiting"
    | .active => "active"
    | .acked => "acked"
    | .held => "held"
    | .elapsed => "elapsed"
  let count := done.opened - done.closed
  s!"{lease.deadline} {phase} {due} {Settlement.watermark 0 done} {count}"

def retryGate (ttl shared : Nat) (paused : Bool) : String :=
  let p : Flow.Limits := ⟨0, 0⟩
  let later := Flow.step p Flow.initial (.reserve 9 shared 0)
  let f := if paused then Flow.step p later (.control true ⟨1,7,0,true⟩ shared) else later
  let due := match DeliveryPolicy.failure DeliveryPolicy.defaults ttl 0 1 0 with
    | .waiting t => t
    | _ => 0
  let (f', h) := Settlement.checkIdle p f 10 0 ttl due 5 1
  let state := match h.phase with
    | .elapsed => "elapsed"
    | .idle => "waiting"
    | _ => "unexpected"
  s!"{state} {h.opened} {Settlement.watermark 1 h} {f'.active.length}"

-- A resolved four-revision history. The continuation starts after
-- revision 1. A collector can interrupt any short scan, or run first
-- when expiry was observed before a clock rollback.
def continuation (observed count : Nat) : String :=
  let live := History.collect 100 observed [99] true
  let scanned := if live then [2,3,4].take count else []
  match History.page 1 4 2 scanned with
  | none => "stale"
  | some rows => s!"{rows.length} {rows.getLast!} {decide (rows.length < scanned.length)}"

def main : IO Unit := do
  for ttl in [0,1,500,29999,30000,30001,60000] do
    for age in [0,1,499,500,29999,30000,30001,60000] do
      for target in [0,29999,30001,60000,300000,300001] do
        for op in [0,1,2,3,4] do
          for budget in [1,5] do
            IO.println s!"settle {ttl} {age} {target} {op} {budget} {evaluate ttl age target op budget}"
  for ttl in [500,1000,1001,2000] do
    for shared in [499,500,999,1000,1001,2000] do
      for paused in [false,true] do
        IO.println s!"gate {ttl} {shared} {paused} {retryGate ttl shared paused}"
  for observed in [99,100,101] do
    for count in [0,1,2,3] do
      IO.println s!"page {observed} {count} {continuation observed count}"
  for elapsed in [14998,14999,15000,15001] do
    for conflict in [false,true] do
      let first := if conflict then Settlement.ApplyResult.conflict else .committed
      let sent := Settlement.pullSubmissions [(elapsed, first), (elapsed+1, .committed)]
      IO.println s!"poll {elapsed} {conflict} {sent.length} {decide (sent.length > conflict.toNat)}"
