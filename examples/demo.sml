(* demo.sml - a deterministic CSP walkthrough on the virtual-time scheduler.

   Logical timestamps come from Scheduler.now, so the whole transcript is
   reproducible and byte-identical under MLton and Poly/ML. *)

structure C = Csp
structure A = Async

infix >>=
fun a >>= f = A.bind a f

fun line s = print (s ^ "\n")

(* ---- 1. unbuffered rendezvous with virtual-time pacing ---- *)
val () = line "1. unbuffered rendezvous (producer paces with sleeps):"
val s1 = Scheduler.new ()
fun now1 () = Int.toString (Scheduler.timeToInt (Scheduler.now s1))
val ch1 = C.channel s1 0
fun producer xs =
  let
    fun go [] = A.return ()
      | go (x :: r) = A.sleep 2 >>= (fn () => C.send ch1 x >>= (fn () => go r))
  in go xs end
fun consumer n =
  if n = 0 then A.return ()
  else C.recv ch1 >>= (fn v =>
         (line ("   t=" ^ now1 () ^ "  recv " ^ Int.toString v); consumer (n - 1)))
val _ = A.start s1 (consumer 3)
val _ = A.start s1 (producer [10, 20, 30])
val () = Scheduler.run s1

(* ---- 2. fan-out round-robin then fan-in merge ---- *)
val () = line ""
val () = line "2. fanOut [1..6] round-robin to 2 workers:"
val s2 = Scheduler.new ()
val src = C.channel s2 16
val w0 = C.channel s2 16
val w1 = C.channel s2 16
val () = List.app (fn v => ignore (C.trySend src v)) [1, 2, 3, 4, 5, 6]
val () = C.close src
val _ = A.start s2 (C.fanOut src [w0, w1])
val () = Scheduler.run s2
fun drain ch =
  let fun go acc = case (SOME (C.tryRecv ch) handle C.Closed => NONE) of
                     SOME (SOME v) => go (v :: acc) | _ => List.rev acc
  in go [] end
fun showList name xs =
  line ("   " ^ name ^ " = [" ^ String.concatWith ", " (List.map Int.toString xs) ^ "]")
val () = showList "worker0" (drain w0)
val () = showList "worker1" (drain w1)

(* ---- 3. select between two channels ---- *)
val () = line ""
val () = line "3. select prefers the synchronously-ready channel:"
val s3 = Scheduler.new ()
val a = C.channel s3 1
val b = C.channel s3 1
val () = ignore (C.trySend b 7)
val chosen = A.start s3 (C.select [C.recvEvt a (fn x => "a:" ^ Int.toString x),
                                   C.recvEvt b (fn x => "b:" ^ Int.toString x)])
val () = Scheduler.run s3
val () = line ("   selected -> " ^
               (case Future.peek chosen of
                  SOME (AsyncResult.Ok s) => s
                | _ => "<none>"))
