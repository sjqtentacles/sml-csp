(* csp.sig

   Communicating Sequential Processes - typed channels and structured
   concurrency built on the vendored sml-async deterministic, virtual-time
   Scheduler. Because the scheduler has no wall-clock and no OS threads (it is a
   pure FIFO ready-queue plus logical timers), every interleaving is fully
   reproducible: the same program always yields the same sequence of events
   under both MLton and Poly/ML.

   A channel `'a chan` carries values of type `'a` between cooperating async
   tasks. It has a fixed integer capacity:
     - capacity 0  : an unbuffered, synchronous rendezvous - a `send` blocks
                     until a `recv` is ready, and vice versa.
     - capacity n>0: a bounded buffer - `send` completes immediately while the
                     buffer has room, otherwise it blocks until a `recv` drains
                     space.

   Operations come in two flavours: blocking ones return an `Async.async`
   (compose them with `Async.bind`/`>>=` and run them on a Scheduler), and
   non-blocking `trySend`/`tryRecv` that act synchronously.

   `select` chooses among several ready *events* (a guarded `recvEvt`/`sendEvt`),
   committing to exactly one - the first that can proceed - and abandoning the
   rest. Heterogeneous channels can be mixed in one `select` because each event
   is monomorphic only in its result type.

   Closing a channel wakes every blocked party: pending sends and receives fail
   with `Closed`. A buffered channel still drains already-buffered values to
   receivers before reporting `Closed`. *)

signature CSP =
sig
  exception Closed

  type 'a chan

  (* channel sched capacity : a fresh channel on `sched` with the given
     capacity (>= 0). Raises `Fail` on a negative capacity. *)
  val channel  : Scheduler.t -> int -> 'a chan
  val capacity : 'a chan -> int
  val isClosed : 'a chan -> bool
  val close    : 'a chan -> unit

  (* --- blocking operations (run on the channel's scheduler) --- *)

  (* send ch v : completes once `v` is buffered or handed to a receiver;
     fails with `Closed` if the channel is (or becomes) closed. *)
  val send : 'a chan -> 'a -> unit Async.async
  (* recv ch : completes with the next value; fails with `Closed` when the
     channel is closed and empty. *)
  val recv : 'a chan -> 'a Async.async

  (* --- non-blocking operations (synchronous) --- *)

  (* trySend ch v : true if it could proceed without blocking (delivered to a
     waiting receiver or buffered), false if it would have blocked. Raises
     `Closed` on a closed channel. *)
  val trySend : 'a chan -> 'a -> bool
  (* tryRecv ch : SOME v if a value was immediately available, else NONE.
     Raises `Closed` on a closed, empty channel. *)
  val tryRecv : 'a chan -> 'a option

  (* --- events & select --- *)

  type 'b event

  (* recvEvt ch f : an event that receives from `ch` and yields `f v`. *)
  val recvEvt : 'a chan -> ('a -> 'b) -> 'b event
  (* sendEvt ch v g : an event that sends `v` on `ch` and yields `g ()`. *)
  val sendEvt : 'a chan -> 'a -> (unit -> 'b) -> 'b event

  (* select evts : commit to the first event able to proceed (events are tried
     in list order for a synchronously-ready one; otherwise the first to become
     ready wins). The losing events are abandoned. Fails with `Closed` if a
     chosen channel is closed, with the exception if the winner's `f` or `g`
     raises, and with `Empty` on an empty list. *)
  val select : 'b event list -> 'b Async.async

  (* --- combinators --- *)

  (* fanIn ins out : forward every value from any input channel to `out`,
     finishing (and closing `out`) once all inputs are closed and drained.
     Fails with `Closed` if `out` is closed while values remain to forward. *)
  val fanIn  : 'a chan list -> 'a chan -> unit Async.async
  (* fanOut inp outs : distribute values from `inp` round-robin across `outs`,
     finishing (and closing every output) once `inp` is closed and drained.
     If the output whose turn it is has been closed, closes the others too and
     fails with `Closed`. *)
  val fanOut : 'a chan -> 'a chan list -> unit Async.async

  (* --- structured concurrency / cancellation scopes --- *)

  type scope

  (* A scope groups child tasks and the channels it owns, all bound to one
     scheduler. Cancelling the scope closes every channel it created (waking
     blocked tasks with `Closed`) and sets its cancelled flag. *)
  val scope        : Scheduler.t -> scope
  val scopeSched   : scope -> Scheduler.t
  (* A channel owned by the scope: it is closed automatically on cancel, and
     is already closed if the scope has been cancelled. *)
  val scopeChannel : scope -> int -> 'a chan
  (* Start a child task on the scope's scheduler. Does nothing once the scope
     has been cancelled. *)
  val fork         : scope -> unit Async.async -> unit
  (* Drive the scope's scheduler until all ready work and timers are done. *)
  val runScope     : scope -> unit
  val cancel       : scope -> unit
  val cancelled    : scope -> bool
end
