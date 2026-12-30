(* Tests for sml-csp.

   Every test runs on a fresh deterministic, virtual-time Scheduler, so the
   recorded event orders are fixed "golden" interleavings that are reproducible
   across MLton and Poly/ML. *)

structure Tests =
struct
  open Harness
  structure C = Csp
  structure A = Async
  structure R = AsyncResult

  infix >>=
  fun a >>= f = A.bind a f

  (* run an async to completion on its scheduler and return the result *)
  fun runOn sched a =
    let
      val fut = A.start sched a
      val () = Scheduler.run sched
    in
      case Future.peek fut of
        SOME r => r
      | NONE => raise Fail "computation never resolved"
    end

  fun okInt r = case r of R.Ok v => v | R.Error e => raise e

  (* drain a channel synchronously into a list, stopping at empty or Closed *)
  fun drain ch =
    let
      fun go acc =
        case (SOME (C.tryRecv ch) handle C.Closed => NONE) of
          SOME (SOME v) => go (v :: acc)
        | _ => List.rev acc
    in go [] end

  fun isort xs =
    let
      fun ins (x, []) = [x]
        | ins (x, y :: ys) = if x <= y then x :: y :: ys else y :: ins (x, ys)
    in List.foldr ins [] xs end

  fun runAll () =
    let
      (* ---------- buffered: trySend / tryRecv ---------- *)
      val () = section "buffered channel (non-blocking)"
      val sched = Scheduler.new ()
      val ch = C.channel sched 2
      val () = checkInt  "capacity" (2, C.capacity ch)
      val () = checkBool "trySend 1 ok" (true, C.trySend ch 10)
      val () = checkBool "trySend 2 ok" (true, C.trySend ch 20)
      val () = checkBool "trySend full -> false" (false, C.trySend ch 30)
      val () = checkBool "tryRecv -> 10" (true, C.tryRecv ch = SOME 10)
      val () = checkBool "tryRecv -> 20" (true, C.tryRecv ch = SOME 20)
      val () = checkBool "tryRecv empty -> NONE" (true, C.tryRecv ch = NONE)

      (* ---------- unbuffered rendezvous, deterministic interleaving ---------- *)
      val () = section "unbuffered rendezvous (golden interleaving)"
      val sched = Scheduler.new ()
      val ch = C.channel sched 0
      val log = ref ([] : int list)
      fun add v = log := v :: !log
      (* producer A sends 1 @t1 and 3 @t3; producer B sends 2 @t2 and 4 @t4 *)
      val pA = A.sleep 1 >>= (fn () => C.send ch 1 >>= (fn () =>
               A.sleep 2 >>= (fn () => C.send ch 3)))
      val pB = A.sleep 2 >>= (fn () => C.send ch 2 >>= (fn () =>
               A.sleep 2 >>= (fn () => C.send ch 4)))
      fun consume n = if n = 0 then A.return ()
                      else C.recv ch >>= (fn v => (add v; consume (n - 1)))
      val _ = A.start sched (consume 4)
      val _ = A.start sched pA
      val _ = A.start sched pB
      val () = Scheduler.run sched
      val () = checkIntList "virtual-time interleaving [1,2,3,4]"
                 ([1,2,3,4], List.rev (!log))

      (* ---------- blocking send completes when a receiver arrives ---------- *)
      val () = section "send/recv as async values"
      val sched = Scheduler.new ()
      val ch = C.channel sched 0
      val _ = A.start sched (C.send ch 42)             (* blocks until recv *)
      val r = runOn sched (C.recv ch)
      val () = checkInt "recv gets sent value" (42, okInt r)

      (* ---------- select: synchronously-ready branch ---------- *)
      val () = section "select"
      val sched = Scheduler.new ()
      val a = C.channel sched 1
      val b = C.channel sched 1
      val () = checkBool "prime a" (true, C.trySend a 99)
      val r = runOn sched
                (C.select [C.recvEvt a (fn x => x + 1),
                           C.recvEvt b (fn x => x)])
      val () = checkInt "select picks ready a -> 100" (100, okInt r)
      val () = checkBool "b untouched (still empty)" (true, C.tryRecv b = NONE)

      (* ---------- select: blocks until one branch becomes ready ---------- *)
      val sched = Scheduler.new ()
      val a = C.channel sched 0
      val b = C.channel sched 0
      val _ = A.start sched (A.sleep 1 >>= (fn () => C.send b 7))
      val r = runOn sched
                (C.select [C.recvEvt a (fn x => x),
                           C.recvEvt b (fn x => x * 10)])
      val () = checkInt "select waits then picks b -> 70" (70, okInt r)

      (* ---------- fanOut: round-robin distribution (golden) ---------- *)
      val () = section "fanOut (round-robin golden)"
      val sched = Scheduler.new ()
      val inp = C.channel sched 10
      val o0 = C.channel sched 10
      val o1 = C.channel sched 10
      val () = List.app (fn v => ignore (C.trySend inp v)) [1,2,3,4,5]
      val () = C.close inp
      val _ = A.start sched (C.fanOut inp [o0, o1])
      val () = Scheduler.run sched
      val () = checkIntList "fanOut o0 = [1,3,5]" ([1,3,5], drain o0)
      val () = checkIntList "fanOut o1 = [2,4]"   ([2,4], drain o1)
      val () = checkBool "fanOut closes o0" (true, C.isClosed o0)

      (* ---------- fanIn: merge inputs (golden multiset) ---------- *)
      val () = section "fanIn (merge)"
      val sched = Scheduler.new ()
      val cA = C.channel sched 10
      val cB = C.channel sched 10
      val out = C.channel sched 10
      val () = List.app (fn v => ignore (C.trySend cA v)) [1,2,3]
      val () = List.app (fn v => ignore (C.trySend cB v)) [10,20]
      val () = C.close cA
      val () = C.close cB
      val _ = A.start sched (C.fanIn [cA, cB] out)
      val () = Scheduler.run sched
      val got = drain out
      val () = checkInt "fanIn forwards 5 values" (5, length got)
      val () = checkIntList "fanIn merged (sorted) = [1,2,3,10,20]"
                 ([1,2,3,10,20], isort got)
      val () = checkBool "fanIn closes out" (true, C.isClosed out)

      (* ---------- close semantics ---------- *)
      val () = section "close"
      val sched = Scheduler.new ()
      val ch = C.channel sched 0
      val () = C.close ch
      val () = checkBool "isClosed" (true, C.isClosed ch)
      val r = runOn sched (C.recv ch)
      val () = checkBool "recv on closed empty -> Error Closed"
                 (true, case r of R.Error C.Closed => true | _ => false)
      val () = checkRaises "trySend on closed raises"
                 (fn () => C.trySend ch 1)
      val () = checkRaises "tryRecv on closed empty raises"
                 (fn () => C.tryRecv ch)
      (* buffered closed still drains then errors *)
      val sched = Scheduler.new ()
      val ch = C.channel sched 5
      val () = ignore (C.trySend ch 1)
      val () = ignore (C.trySend ch 2)
      val () = C.close ch
      val () = checkBool "closed buffered drains 1" (true, C.tryRecv ch = SOME 1)
      val () = checkBool "closed buffered drains 2" (true, C.tryRecv ch = SOME 2)
      val () = checkRaises "closed buffered then raises"
                 (fn () => C.tryRecv ch)

      (* ---------- structured concurrency: cancellation scope ---------- *)
      val () = section "cancellation scope"
      val clog = ref ([] : string list)
      fun cadd s = clog := s :: !clog
      val sc = C.scope (Scheduler.new ())
      val sch : int C.chan = C.scopeChannel sc 0
      val () = C.fork sc
                 (A.recover
                    (A.map (fn _ => cadd "received") (C.recv sch))
                    (fn _ => (cadd "cancelled"; A.return ())))
      val () = C.fork sc
                 (A.sleep 1 >>= (fn () => (C.cancel sc; A.return ())))
      val () = C.runScope sc
      val () = checkBool "scope cancelled flag" (true, C.cancelled sc)
      val () = checkStringList "cancel closes channel, recv unwinds"
                 (["cancelled"], List.rev (!clog))

      (* ---------- select: only the winning branch has an effect ---------- *)
      val () = section "select commits to exactly one branch"
      fun isError ex fut =
        case Future.peek fut of
          SOME (R.Error e) => exnMessage e = exnMessage ex
        | _ => false
      fun isOk v fut =
        case Future.peek fut of SOME (R.Ok w) => v = w | _ => false
      val sched = Scheduler.new ()
      val a = C.channel sched 0
      val b = C.channel sched 0
      val f = A.start sched (C.select [C.recvEvt a (fn x => x),
                                       C.sendEvt b 5 (fn () => ~1)])
      val () = checkBool "recv branch wins" (true, C.trySend a 1)
      val () = checkBool "losing send delivers nothing" (true, C.tryRecv b = NONE)
      val () = Scheduler.run sched
      val () = checkBool "select yields recv branch" (true, isOk 1 f)
      val sched = Scheduler.new ()
      val a = C.channel sched 0
      val b = C.channel sched 1
      val () = ignore (C.trySend b 7)
      val _ = A.start sched (C.select [C.recvEvt a (fn x => x),
                                       C.sendEvt b 5 (fn () => ~1)])
      val g = A.start sched (C.send b 6)
      val () = ignore (C.trySend a 1)
      val () = checkBool "buffer drains 7" (true, C.tryRecv b = SOME 7)
      val () = checkBool "stale sender skipped, next one pulled in"
                 (true, C.tryRecv b = SOME 6)
      val () = Scheduler.run sched
      val () = checkBool "live sender unblocked" (true, isOk () g)
      val () = checkBool "nothing left" (true, C.tryRecv b = NONE)
      val sched = Scheduler.new ()
      val b = C.channel sched 0
      val f = A.start sched (C.select [C.sendEvt b 5 (fn () => ~1)])
      val () = checkBool "winning send delivers" (true, C.tryRecv b = SOME 5)
      val () = Scheduler.run sched
      val () = checkBool "winning send yields g ()" (true, isOk ~1 f)

      (* ---------- operations act when run, not when built ---------- *)
      val () = section "operations are recipes"
      val sched = Scheduler.new ()
      val ch = C.channel sched 1
      val later = A.andThen (A.sleep 5) (C.send ch 1)
      val () = checkBool "unstarted send has no effect" (true, C.tryRecv ch = NONE)
      val _ = A.start sched later
      val () = checkBool "started send waits for t=5" (true, C.tryRecv ch = NONE)
      val () = Scheduler.run sched
      val () = checkBool "send happens once run" (true, C.tryRecv ch = SOME 1)
      val () = ignore (C.trySend ch 2)
      val _ = C.recv ch
      val () = checkBool "unstarted recv takes nothing" (true, C.tryRecv ch = SOME 2)
      val () = ignore (C.trySend ch 3)
      val _ = C.select [C.recvEvt ch (fn x => x)]
      val () = checkBool "unstarted select takes nothing" (true, C.tryRecv ch = SOME 3)
      val _ = C.fanIn [] ch
      val () = checkBool "unstarted fanIn [] does not close"
                 (false, C.isClosed ch)

      (* ---------- failures inside select ---------- *)
      val () = section "select failures"
      val boom = Fail "boom"
      (* a select may fail, but building or starting it must not raise *)
      fun startSel sched evts =
        A.start sched (C.select evts) handle e => Future.resolved sched ~99
      val sched = Scheduler.new ()
      val ch : int C.chan = C.channel sched 0
      val f = startSel sched [C.recvEvt ch (fn _ => raise boom)]
      val () = checkBool "raising recv wrapper: sender unaffected"
                 (true, C.trySend ch 1 handle Fail _ => false)
      val () = Scheduler.run sched
      val () = checkBool "raising recv wrapper fails select" (true, isError boom f)
      val f = startSel sched [C.sendEvt ch 3 (fn () => raise boom)]
      val () = checkBool "raising send wrapper: receiver unaffected"
                 (true, C.tryRecv ch = SOME 3 handle Fail _ => false)
      val () = Scheduler.run sched
      val () = checkBool "raising send wrapper fails select" (true, isError boom f)
      val ch = C.channel sched 1
      val f = startSel sched [C.sendEvt ch 4 (fn () => raise boom)]
      val () = Scheduler.run sched
      val () = checkBool "raising wrapper, ready send" (true, isError boom f)
      val f = startSel sched [C.recvEvt ch (fn _ => raise boom)]
      val () = Scheduler.run sched
      val () = checkBool "raising wrapper, ready recv" (true, isError boom f)
      val () = C.close ch
      val f = startSel sched [C.recvEvt ch (fn x => x)]
      val () = Scheduler.run sched
      val () = checkBool "recvEvt on closed channel fails the async"
                 (true, isError C.Closed f)

      (* ---------- fanIn / fanOut report a closed output ---------- *)
      val () = section "fan-in / fan-out with a closed output"
      fun closedOutput start =
        let
          val sched = Scheduler.new ()
          val inp = C.channel sched 2
          val out = C.channel sched 1
          val () = List.app (fn v => ignore (C.trySend inp v)) [1,2]
          val () = C.close out
          val f = A.start sched (start (inp, out))
          val () = Scheduler.run sched
        in isError C.Closed f end
      val () = checkBool "fanIn fails"
                 (true, closedOutput (fn (i, out) => C.fanIn [i] out))
      val () = checkBool "fanOut fails"
                 (true, closedOutput (fn (i, out) => C.fanOut i [out]))

      val sched = Scheduler.new ()
      val inp = C.channel sched 1
      val shut = C.channel sched 0
      val other : int C.chan = C.channel sched 0
      val () = ignore (C.trySend inp 1)
      val () = C.close shut
      val f = A.start sched (C.fanOut inp [shut, other])
      val waiting = A.start sched (C.recv other)
      val () = Scheduler.run sched
      val () = checkBool "fanOut fails on one closed output" (true, isError C.Closed f)
      val () = checkBool "a receiver on another output is woken"
                 (true, isError C.Closed waiting)

      (* ---------- a cancelled scope stays cancelled ---------- *)
      val () = section "use of a cancelled scope"
      val sc = C.scope (Scheduler.new ())
      val () = C.cancel sc
      val ch = C.scopeChannel sc 1
      val () = checkBool "channel is born closed" (true, C.isClosed ch)
      val () = checkRaises "trySend raises" (fn () => C.trySend ch 1)
      val ran = ref false
      val () = C.fork sc (A.delay (fn () => ran := true))
      val () = C.runScope sc
      val () = checkBool "fork does not start the task" (false, !ran)
    in () end

  fun run () = (reset (); runAll (); Harness.run ())
end
