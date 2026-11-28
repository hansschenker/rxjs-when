# Examples

The examples assume the exported combinators are imported from the library and the named streams are supplied by the application.

## Shift click

```ts
import { fromEvent, merge, map, startWith, distinctUntilChanged, shareReplay } from 'rxjs';
import { when } from '../src/index';

const shiftHeld$ = merge(
  fromEvent<KeyboardEvent>(window, 'keydown').pipe(map(e => e.shiftKey)),
  fromEvent<KeyboardEvent>(window, 'keyup').pipe(map(e => e.shiftKey)),
  fromEvent(window, 'blur').pipe(map(() => false)),
).pipe(
  startWith(false),
  distinctUntilChanged(),
  shareReplay({ bufferSize: 1, refCount: true }),
);

const click$ = fromEvent<MouseEvent>(document, 'click');

const shiftClick$ = click$.pipe(
  when(shiftHeld$),
  map(({ clientX, clientY }) => [clientX, clientY] as const),
);

const subscription = shiftClick$.subscribe(console.log);
// Dispose on component unmount:
// subscription.unsubscribe();
```

The initial false is an assumption, not a query of the physical keyboard. For an ordinary browser mouse event, its own shiftKey property can be filtered directly; this example illustrates independent Behavior/Event composition.

## Conditional propagation and exclusion

```ts
const validSubmit$ = submit$.pipe(when(formValid$));
const unlockedInput$ = input$.pipe(unless(locked$));
const drag$ = pointerMove$.pipe(when(pointerDown$));

// Function-first form, with generic inference at the source:
const shiftClick$ = when(shiftHeld$)(click$);
```

Control values alone never trigger these outputs. Initialize the condition if early events must be classified.

## Choosing an active dataflow

```ts
const selected$ = choose(online$)(remoteUpdates$, localUpdates$);
```

When online changes, choose unsubscribes the old branch and subscribes to the selected one. A cold branch starts on selection; an already hot branch may have been running independently. The source must implement teardown to abort external work.

## Routing to two live branches

```ts
const [accepted$, rejected$] = partitionWhen(formValid$)(submit$);
const acceptedSub = accepted$.subscribe(renderAccepted);
const rejectedSub = rejected$.subscribe(renderRejected);
// On disposal: acceptedSub.unsubscribe(); rejectedSub.unsubscribe();
```

This is ref-counted sharing, not replay. A late subscriber can miss events. Sequential subscription to a synchronous cold source can cause a separate execution for each branch.

To attach both branches before a synchronous source starts, use RxJS connect:

```ts
import { connect, map, merge, of } from 'rxjs';
import { partitionWhen } from '../src/index';

const condition$ = of(true);

const classified$ = of(1, 2, 3).pipe(
  connect(shared$ => {
    const [yes$, no$] = partitionWhen(condition$)(shared$);
    return merge(
      yes$.pipe(map(value => ({ value, accepted: true }))),
      no$.pipe(map(value => ({ value, accepted: false }))),
    );
  }),
);
```

Alternatively use routeWhen to keep both classifications in one Observable and avoid managing two subscriptions.

```ts
const classified$ = routeWhen(formValid$)(submit$);
```

The outer composition remains lazy; no subscription or scheduler is created merely by declaring any of these pipelines.
