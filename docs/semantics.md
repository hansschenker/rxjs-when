# Reactive control flow — operator semantics

## Intuition

In FRP, a Behavior is a function from time to value. An Event is a discrete sequence of time-value occurrences.

```haskell
Behavior a = Time → a
Event a    = sequence of (Time, a)

when :: Behavior Bool → Event a → Event a
when b e = [(t, a) | (t, a) ∈ e, b(t) = true]
```

An RxJS Observable of Boolean changes approximates a Behavior by retaining its latest value. Before the first Boolean, that value is undefined. Supply an initial condition with startWith or an initialized state source when needed. This is not a continuously evaluable FRP Behavior; sampling uses notification order during the subscription, not historical timestamps inside the packages.

## Compact operator cards (Cω notation)

```text
Operator:      when
Stream shape:  Boolean* → T* → T*
State:         Option<Boolean>
Initial state: None
Trigger:       Event next
Policy:        Propagate iff latest condition = true
Cardinality:   Zero or one per event
Time:          Source-driven; no independent scheduler
Ownership:     One latest-condition state per subscription
```

```text
Operator:      unless
Stream shape:  Boolean* → T* → T*
State:         Option<Boolean>
Initial state: None
Trigger:       Event next
Policy:        Propagate iff latest condition = false
Cardinality:   Zero or one per event
Time:          Source-driven
Ownership:     One latest-condition state per subscription
```

```text
Operator:      choose
Stream shape:  Boolean* → (T* × F*) → (T | F)*
State:         Option<Boolean> × Option<ActiveSubscription>
Trigger:       Condition next; selected branch next
Policy:        Select true/false branch; switch only on a changed condition
Concurrency:   At most one selected branch
Cancellation:  Unsubscribe previous branch on selection change
Time:          Condition/selected-branch-driven
Ownership:     Per downstream subscription
```

```text
Operator:      partitionWhen
Stream shape:  Boolean* → T* → (T* × T*)
State:         Option<Boolean> per shared routing connection
Trigger:       Event next
Policy:        Route to exactly one branch when initialized
Sharing:       One ref-counted routing stream; no replay
Cancellation:  Disconnect on last branch unsubscribe
Time:          Source-driven
```

## Three-layer marble diagram

```text
time           0123456789012
condition$     f--t---f--|
source$        -a--b-c--d--|
               ↓  ↓ ↓  ↓
               [ when(condition$) ]
output$        ----b-c-----|
```

The gate is open from frame 3 until frame 7; only b and c pass. Control changes alone never emit output. The same input with unless propagates a and d. No rejected event is buffered, delayed or replayed.

## Specification: While–When

While a gate is subscribed, remember the latest control value (initially None). When a source value arrives, emit it unchanged if the latest control matches the gate; otherwise discard it. When the control changes, update the memory only.

| Input signal | State transition | Action |
| --- | --- | --- |
| condition next(b) | latest ← Some(b) | none |
| event next(x), latest = matching Boolean | unchanged | next(x) |
| event next(x), latest = None or nonmatching Boolean | unchanged | none |
| condition complete | retain latest | none |
| event complete | terminate | complete |
| error from either input | terminate | error |
| downstream unsubscribe | release both subscriptions | no terminal signal |

For partitionWhen, the gate decision is made once as an immutable pair (event, condition); the two projections use that same decision, even if one consumer changes the condition reentrantly. Routing to a branch with no active subscriber is not buffering. While both branches are active, every initialized event is routed to exactly one branch.

For choose, a new Boolean that differs from the previous Boolean unsubscribes the old branch and subscribes to the new one. A duplicate Boolean does not restart a branch, even if the branch has already completed. Condition completion waits for the current branch to finish; an error from the condition or active branch terminates the result. Downstream cancellation tears down both the condition and active branch. Unsubscription cannot undo a side effect already performed, and external work is aborted only if the source implements teardown.

## Algebra and construction

```text
routeWhen = withLatestFrom(condition)
when      = routeWhen → filter(true)  → project(value)
unless    = routeWhen → filter(false) → project(value)
choose    = distinctUntilChanged → switchMap(select)
partition = routeWhen → share → two complementary projections
```

For an identical initialized control trace, when and unless are complementary subsequences of the source. Running them as two independent subscriptions to a cold source need not produce identical traces. partitionWhen makes one decision per event within a shared connection.

These are reactive control-flow relationships, not domain-specific commands.
