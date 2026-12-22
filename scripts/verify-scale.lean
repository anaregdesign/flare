import Scale
open Whistle.Scale

def main (args : List String) : IO Unit := do
  if args == ["partition"] then
    for p in [0,255,256,4095,4294967294,4294967295] do
      IO.println s!"{p} {validPartition p}"
    return
  if args == ["deadline"] then
    for n in [0,1,1250,6999,7000] do
      IO.println s!"{n} {remaining n}"
    return
  for n in [0,1,33,34] do
    for s in [0,2,258,514,8194,8195,4294967296] do
      for b in [17,16781120,268435456] do
        IO.println s!"quota {n} {s} {b} {fits n s 64 33 8194 b}"
  for n in [1,2,257] do
    for r in [1,2,3] do
      for same in [false,true] do
        for quiet in [false,true] do
          IO.println s!"grow {n} {r} {same} {quiet} {grow 2 n 1 r 2 same quiet}"
  for i in [0,1,10,8193,8194] do
    IO.println s!"index {i} {includeIndex 8194 1 i}"
  for n in [1,7,8,9,32,33,256,8192,8194] do
    for i in [0,n/2,n-1] do
      IO.println s!"slot {n} {i} {slot n i}"
  for e in [0,1,2] do
    for g in [0,1] do
      for r in [1,2] do
        for owner in [false,true] do
          for inc in [false,true] do
            IO.println s!"pin {e} {g} {r} {owner} {inc} {pinned 1 1 2 e g r owner inc}"
