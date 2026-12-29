# sml-csp

[![CI](https://github.com/sjqtentacles/sml-csp/actions/workflows/ci.yml/badge.svg)](https://github.com/sjqtentacles/sml-csp/actions/workflows/ci.yml)

**Communicating Sequential Processes** in pure Standard ML: typed channels,
guarded `select`, fan-in / fan-out, and structured-concurrency cancellation
scopes, all built on the vendored
[`sml-async`](https://github.com/sjqtentacles/sml-async) deterministic,
virtual-time `Scheduler`.

Because the scheduler has no wall-clock and no OS threads (it is a pure FIFO
ready-queue plus logical timers), every interleaving is fully reproducible: the
same program yields the same sequence of events under **MLton** and **Poly/ML**.
No FFI, no threads, no clock, no randomness.

A `'a chan` carries values of type `'a` with a fixed integer capacity:

- **capacity 0** — an unbuffered, synchronous *rendezvous*: a `send` blocks
  until a `recv` is ready, and vice versa.
- **capacity n>0** — a bounded buffer: `send` completes immediately while the
  buffer has room, otherwise it blocks until a `recv` drains a slot.

Blocking operations return an `Async.async` (compose with `Async.bind`/`>>=`,
then run on a `Scheduler`); `trySend`/`tryRecv` act synchronously. `select`
commits to exactly one of several guarded events; closing a channel wakes every
blocked party with `Closed` (buffered values are drained first).

## API

```sml
signature CSP =
sig
  exception Closed
  type 'a chan

  val channel  : Scheduler.t -> int -> 'a chan
  val capacity : 'a chan -> int
  val isClosed : 'a chan -> bool
  val close    : 'a chan -> unit

  val send : 'a chan -> 'a -> unit Async.async
  val recv : 'a chan -> 'a Async.async
  val trySend : 'a chan -> 'a -> bool
  val tryRecv : 'a chan -> 'a option

  type 'b event
  val recvEvt : 'a chan -> ('a -> 'b) -> 'b event
  val sendEvt : 'a chan -> 'a -> (unit -> 'b) -> 'b event
  val select  : 'b event list -> 'b Async.async

  val fanIn  : 'a chan list -> 'a chan -> unit Async.async
  val fanOut : 'a chan -> 'a chan list -> unit Async.async

  type scope
  val scope        : Scheduler.t -> scope
  val scopeSched   : scope -> Scheduler.t
  val scopeChannel : scope -> int -> 'a chan
  val fork         : scope -> unit Async.async -> unit
  val runScope     : scope -> unit
  val cancel       : scope -> unit
  val cancelled    : scope -> bool
end
```

## Example

```sml
val s = Scheduler.new ()
val ch = Csp.channel s 0                     (* unbuffered rendezvous *)
infix >>= ; fun a >>= f = Async.bind a f
fun consumer n = if n = 0 then Async.return ()
                 else Csp.recv ch >>= (fn v => (print (Int.toString v); consumer (n-1)))
val _ = Async.start s (consumer 3)
val _ = Async.start s (Csp.send ch 1 >>= (fn () => Csp.send ch 2 >>= (fn () => Csp.send ch 3)))
val () = Scheduler.run s
```

Running [`examples/demo.sml`](examples/demo.sml) with `make example` prints:

```
1. unbuffered rendezvous (producer paces with sleeps):
   t=2  recv 10
   t=4  recv 20
   t=6  recv 30

2. fanOut [1..6] round-robin to 2 workers:
   worker0 = [1, 3, 5]
   worker1 = [2, 4, 6]

3. select prefers the synchronously-ready channel:
   selected -> b:7
```

## Build & test

Requires [MLton](http://mlton.org/) and/or [Poly/ML](https://polyml.org/).

```sh
make test        # build + run the suite under MLton
make test-poly   # run the suite under Poly/ML
make all-tests   # both
make example     # build + run the demo
make clean
```

## Installing with smlpkg

```sh
smlpkg add github.com/sjqtentacles/sml-csp
smlpkg sync
```

Reference `src/csp.mlb` from your own `.mlb` (MLton / MLKit), or feed
`test/sources.mlb` to `tools/polybuild` for Poly/ML.

## Vendored dependencies

[`sml-async`](https://github.com/sjqtentacles/sml-async) (scheduler, futures and
the async monad) is vendored under `lib/github.com/sjqtentacles/sml-async` and
loaded first (see `src/sources.mlb`); the copied files are byte-identical to
their upstream canonical sources.

## Layout

```
sml.pkg                                       smlpkg manifest (requires sml-async)
Makefile                                      MLton + Poly/ML targets
.github/workflows/ci.yml                      CI: MLton + Poly/ML (apt)
lib/github.com/sjqtentacles/sml-async/        vendored dependency
src/
  csp.sig    CSP signature
  csp.sml    Csp implementation (channels, select, scopes)
  csp.mlb    public basis (vendored async + csp)
  sources.mlb  dependency-ordered flat source list
examples/
  demo.sml   rendezvous / fanOut / select walkthrough
test/
  harness.sml  shared assertion harness
  test.sml     golden interleaving / channel / select / scope vectors (57 checks)
  entry.sml / main.sml
tools/polybuild  Poly/ML build wrapper
```

## Tests

57 deterministic checks: buffered `trySend`/`tryRecv` capacity behaviour; a
virtual-time golden interleaving `[1,2,3,4]` from two paced producers over an
unbuffered channel; blocking `send`/`recv` rendezvous; `select` on a
synchronously-ready branch and on one that becomes ready later; round-robin
`fanOut` (golden `[1,3,5]`/`[2,4]`); `fanIn` merge; `close` semantics
(error-on-empty, drain-then-error for buffers); a cancellation scope that
closes its channel and unwinds a blocked `recv`; `select` committing to exactly
one branch (send branches, raising wrappers, closed channels); operations that
act only when run; and `fanIn`/`fanOut` failing on a closed output. `make all-tests` verifies
identical output under both compilers.

## License

MIT. See [LICENSE](LICENSE).
