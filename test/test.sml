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
    in () end

  fun run () = (reset (); runAll (); Harness.run ())
end
