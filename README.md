# rxjs-when

**Reactive control flow — a Behavior controls the propagation of an Event.**

An experimental, class-free TypeScript library of FRP combinators for RxJS 7.

```haskell
shiftClick :: Event (Int, Int)
shiftClick = when (keyHeld shift) click
```

In RxJS:

```ts
const shiftClick$ = click$.pipe(when(shiftHeld$));
```

## Combinator family

| Combinator | Intention | Trigger |
| --- | --- | --- |
| `when(condition$)` | Propagate when the condition is true | Event |
| `unless(condition$)` | Propagate when the condition is false | Event |
| `choose(condition$)(yes$, no$)` | Select an active dataflow | Condition, then selected stream |
| `partitionWhen(condition$)(event$)` | Route each event into its true or false branch | Event |

The condition is not a constant Boolean but a changing Boolean value. Its latest value is sampled on an event for gating and partitioning; choosing instead reacts to condition changes and switches subscriptions.

See [semantics](docs/semantics.md), [examples](docs/examples.md), and [source](src/index.ts).

## Development

```sh
npm install
npm test
npm run typecheck
npm run build
```

This is a source repository, not a claim that a package has been published to npm.

## Contributors

- **Hans Schenker** — project initiator, FRP direction and API ideas.
- **ChatGPT (OpenAI GPT-6.2)** — AI co-author and main contributor to the combinator design, implementation, documentation and test design.

See [CONTRIBUTORS.md](CONTRIBUTORS.md) for attribution.
