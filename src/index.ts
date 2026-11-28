import {
  type Observable,
  distinctUntilChanged,
  filter,
  map,
  share,
  switchMap,
  withLatestFrom,
} from 'rxjs';

/** Boolean control streams are sampled only when a source event occurs. */
export type Gate = <T>(source$: Observable<T>) => Observable<T>;

export type Routed<T> = readonly [value: T, condition: boolean];
export type Partition<T> = readonly [
  whenTrue$: Observable<T>,
  whenFalse$: Observable<T>,
];

/** Attach one snapshot of the latest condition to each source event.
 *  No output until the condition has emitted. No implicit sharing.
 */
export const routeWhen =
  (condition$: Observable<boolean>) =>
  <T>(source$: Observable<T>): Observable<Routed<T>> =>
    source$.pipe(withLatestFrom(condition$));

/** Propagate a source event iff the latest condition is true. */
export const when = (condition$: Observable<boolean>): Gate =>
  source$ =>
    routeWhen(condition$)(source$).pipe(
      filter(([, condition]) => condition),
      map(([value]) => value),
    );

/** Propagate a source event iff the latest condition is false. */
export const unless = (condition$: Observable<boolean>): Gate =>
  source$ =>
    routeWhen(condition$)(source$).pipe(
      filter(([, condition]) => !condition),
      map(([value]) => value),
    );

/** Select one active dataflow. A changed condition cancels the old branch.
 *  Equal consecutive conditions do not restart the selected branch.
 */
export const choose =
  (condition$: Observable<boolean>) =>
  <T, F>(
    whenTrue$: Observable<T>,
    whenFalse$: Observable<F>,
  ): Observable<T | F> =>
    condition$.pipe(
      distinctUntilChanged(),
      switchMap(condition => condition ? whenTrue$ : whenFalse$),
    );

/** Route each event once; both branches share one active routing subscription.
 *  No replay: attach both consumers before starting a synchronous cold source.
 *  The last branch's unsubscription disconnects source and condition.
 */
export const partitionWhen =
  (condition$: Observable<boolean>) =>
  <T>(source$: Observable<T>): Partition<T> => {
    const routed$ = routeWhen(condition$)(source$).pipe(share());

    return [
      routed$.pipe(
        filter(([, condition]) => condition),
        map(([value]) => value),
      ),
      routed$.pipe(
        filter(([, condition]) => !condition),
        map(([value]) => value),
      ),
    ];
  };
