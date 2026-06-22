(* csp.sml

   CSP channels and structured concurrency on the vendored sml-async Scheduler
   and Future. A channel keeps three FIFO queues - buffered values, blocked
   senders, and registered receivers - plus a closed flag.

   Rendezvous is mediated by "guarded receivers": each registered receiver is a
   pair of callbacks `{ deliver, onClose }`. `deliver v` returns true if the
   receiver accepts `v` (committing) and false if it declines (a `select`
   branch that already fired elsewhere); declined receivers are discarded.
   This is what lets `select` register on several channels at once yet commit
   to exactly one.

   All callbacks fire through the Scheduler (via Future), so evaluation order is
   deterministic and identical on MLton and Poly/ML. *)

structure Csp :> CSP =
struct
  structure F = Future
  structure A = Async

  exception Closed

  type 'a sender   = { value : 'a, accept : unit -> unit, onClose : unit -> unit }
  type 'a receiver = { deliver : 'a -> bool, onClose : unit -> unit }

  type 'a chan = {
    sched     : Scheduler.t,
    cap       : int,
    buf       : 'a list ref,        (* FIFO buffered values *)
    senders   : 'a sender list ref, (* FIFO blocked senders *)
    receivers : 'a receiver list ref, (* FIFO registered receivers *)
    closed    : bool ref
  }

  fun channel sched cap =
    if cap < 0 then raise Fail "Csp.channel: negative capacity"
    else { sched = sched, cap = cap, buf = ref [], senders = ref [],
           receivers = ref [], closed = ref false }

  fun capacity (ch : 'a chan) = #cap ch
  fun isClosed (ch : 'a chan) = !(#closed ch)

  (* enqueue helpers (FIFO: append to tail, take from head) *)
  fun pushBack (r, x) = r := !r @ [x]

  (* Offer v to the first receiver that accepts it. Declined receivers (already
     committed elsewhere) are dropped. Returns true if some receiver took v. *)
  fun offerToReceiver (ch : 'a chan) v =
    let
      fun go [] = (NONE)
        | go (rcv :: rest) =
            if #deliver rcv v then SOME rest   (* accepted; keep the tail *)
            else go rest                        (* declined; drop rcv *)
    in
      case go (!(#receivers ch)) of
        SOME rest => (#receivers ch := rest; true)
      | NONE => (#receivers ch := []; false)
    end

  (* Pull a blocked sender's value into the buffer (used after a recv frees a
     slot in a bounded buffer), unblocking that sender. *)
  fun pullSenderIntoBuffer (ch : 'a chan) =
    if List.length (!(#buf ch)) < #cap ch then
      (case !(#senders ch) of
         (s :: rest) =>
           (#senders ch := rest; pushBack (#buf ch, #value s); #accept s ())
       | [] => ())
    else ()

  (* Take a blocked sender directly (unbuffered rendezvous). *)
  fun takeSender (ch : 'a chan) =
    case !(#senders ch) of
      (s :: rest) => (#senders ch := rest; #accept s (); SOME (#value s))
    | [] => NONE

  (* ---- non-blocking ---- *)

  fun trySend (ch : 'a chan) v =
    if !(#closed ch) then raise Closed
    else if offerToReceiver ch v then true
    else if List.length (!(#buf ch)) < #cap ch
    then (pushBack (#buf ch, v); true)
    else false

  fun tryRecv (ch : 'a chan) =
    case !(#buf ch) of
      (x :: rest) => (#buf ch := rest; pullSenderIntoBuffer ch; SOME x)
    | [] =>
        (case takeSender ch of
           SOME v => SOME v
         | NONE => if !(#closed ch) then raise Closed else NONE)

  (* ---- blocking (future-backed) ---- *)

  fun sendF (ch : 'a chan) v : unit F.future =
    let val sched = #sched ch in
      if !(#closed ch) then F.failed sched Closed
      else if offerToReceiver ch v then F.resolved sched ()
      else if List.length (!(#buf ch)) < #cap ch
      then (pushBack (#buf ch, v); F.resolved sched ())
      else
        let
          val (p, fut) = F.promise sched
          val s = { value = v,
                    accept = fn () => F.fulfil p (),
                    onClose = fn () => F.reject p Closed }
        in pushBack (#senders ch, s); fut end
    end

  fun recvF (ch : 'a chan) : 'a F.future =
    let val sched = #sched ch in
      case !(#buf ch) of
        (x :: rest) => (#buf ch := rest; pullSenderIntoBuffer ch; F.resolved sched x)
      | [] =>
          (case takeSender ch of
             SOME v => F.resolved sched v
           | NONE =>
               if !(#closed ch) then F.failed sched Closed
               else
                 let
                   val (p, fut) = F.promise sched
                   val rcv = { deliver = fn v => (F.fulfil p v; true),
                               onClose = fn () => F.reject p Closed }
                 in pushBack (#receivers ch, rcv); fut end)
    end

  fun send ch v = A.fromFuture (sendF ch v)
  fun recv ch = A.fromFuture (recvF ch)

  fun close (ch : 'a chan) =
    if !(#closed ch) then ()
    else
      ( #closed ch := true;
        List.app (fn s => #onClose s ()) (!(#senders ch));
        List.app (fn r => #onClose r ()) (!(#receivers ch));
        #senders ch := [];
        #receivers ch := [] )

  (* ---- events & select ---- *)

  (* An event yields a 'b. `poll` tries to commit synchronously (returns true on
     success, having fulfilled the result promise); `register` parks a guarded
     handler so the first event to fire commits and the rest decline. *)
  type 'b event = {
    sched    : Scheduler.t,
    poll     : bool ref * 'b F.promise -> bool,
    register : bool ref * 'b F.promise -> unit
  }

  fun recvEvt (ch : 'a chan) (f : 'a -> 'b) : 'b event =
    { sched = #sched ch,
      poll = fn (claimed, p) =>
        if !claimed then false
        else
          (case tryRecv ch of
             SOME v => (claimed := true; F.fulfil p (f v); true)
           | NONE => false),
      register = fn (claimed, p) =>
        let
          val rcv = { deliver = fn v =>
                        if !claimed then false
                        else (claimed := true; F.fulfil p (f v); true),
                      onClose = fn () =>
                        if !claimed then () else (claimed := true; F.reject p Closed) }
        in pushBack (#receivers ch, rcv) end }

  fun sendEvt (ch : 'a chan) (v : 'a) (g : unit -> 'b) : 'b event =
    { sched = #sched ch,
      poll = fn (claimed, p) =>
        if !claimed then false
        else if !(#closed ch) then (claimed := true; F.reject p Closed; true)
        (* can we hand off synchronously? (waiting receiver or buffer room) *)
        else if offerToReceiver ch v
        then (claimed := true; F.fulfil p (g ()); true)
        else if List.length (!(#buf ch)) < #cap ch
        then (claimed := true; pushBack (#buf ch, v); F.fulfil p (g ()); true)
        else false,
      register = fn (claimed, p) =>
        let
          val s = { value = v,
                    accept = fn () =>
                      if !claimed then () else (claimed := true; F.fulfil p (g ())),
                    onClose = fn () =>
                      if !claimed then () else (claimed := true; F.reject p Closed) }
        in pushBack (#senders ch, s) end }

  fun select (evts : 'b event list) : 'b A.async =
    case evts of
      [] => A.fail Empty
    | (e0 :: _) =>
        A.fromFuture
          (let
             val sched = #sched e0
             val (p, fut) = F.promise sched
             val claimed = ref false
             fun tryPoll [] = false
               | tryPoll (e :: es) = if #poll e (claimed, p) then true else tryPoll es
           in
             if tryPoll evts then fut
             else (List.app (fn e => #register e (claimed, p)) evts; fut)
           end)

  (* ---- combinators ---- *)

  infix >>=
  fun a >>= f = A.bind a f

  fun fanIn (ins : 'a chan list) (out : 'a chan) : unit A.async =
    let
      val remaining = ref (length ins)
      fun forwardOne ch =
        A.recover
          (recv ch >>= (fn v => send out v >>= (fn () => forwardOne ch)))
          (fn _ =>
             ( remaining := !remaining - 1;
               if !remaining <= 0 then (close out; A.return ()) else A.return () ))
    in
      case ins of
        [] => (close out; A.return ())
      | _ => A.map (fn _ => ()) (A.all (List.map forwardOne ins))
    end

  fun fanOut (inp : 'a chan) (outs : 'a chan list) : unit A.async =
    case outs of
      [] => A.recover (let fun loop () = recv inp >>= (fn _ => loop ()) in loop () end)
                      (fn _ => A.return ())
    | _ =>
        let
          val v = Vector.fromList outs
          val n = Vector.length v
          fun loop i =
            A.recover
              (recv inp >>= (fn x =>
                 send (Vector.sub (v, i mod n)) x >>= (fn () => loop (i + 1))))
              (fn _ => (List.app close outs; A.return ()))
        in loop 0 end

  (* ---- structured concurrency ---- *)

  type scope = {
    sched     : Scheduler.t,
    cancelled : bool ref,
    closers   : (unit -> unit) list ref,
    tasks     : unit F.future list ref
  }

  fun scope sched =
    { sched = sched, cancelled = ref false, closers = ref [], tasks = ref [] }

  fun scopeSched (sc : scope) = #sched sc
  fun cancelled (sc : scope) = !(#cancelled sc)

  fun scopeChannel (sc : scope) cap =
    let val ch = channel (#sched sc) cap
    in pushBack (#closers sc, fn () => close ch); ch end

  fun fork (sc : scope) (a : unit A.async) =
    let val fut = A.start (#sched sc) a
    in pushBack (#tasks sc, fut) end

  fun runScope (sc : scope) = Scheduler.run (#sched sc)

  fun cancel (sc : scope) =
    ( #cancelled sc := true;
      List.app (fn c => c ()) (!(#closers sc)) )
end
