import { describe, expect, it } from 'vitest';
import { connect, finalize, map, merge, of, Subject } from 'rxjs';
import { TestScheduler } from 'rxjs/testing';
import { choose, partitionWhen, routeWhen, unless, when } from '../src/index';

const scheduler = () => new TestScheduler((actual, expected) => {
  expect(actual).toEqual(expected);
});

describe('when and unless', () => {
  it('sample only at source occurrences; retain time and order', () => {
    scheduler().run(({ hot, expectObservable }) => {
      const condition$ = hot('f--t---f--|', { f: false, t: true });
      const source$ = hot('-a--b-c--d--|');
      expectObservable(source$.pipe(when(condition$))).toBe('----b-c-----|');
      expectObservable(source$.pipe(unless(condition$))).toBe('-a-------d--|');
    });
  });

  it('discard early events; retain the last condition after its completion', () => {
    scheduler().run(({ hot, expectObservable }) => {
      const condition$ = hot('---t-|', { t: true });
      const source$ = hot('-a--b--c--|');
      expectObservable(when(condition$)(source$)).toBe('----b--c--|');
      expectObservable(unless(condition$)(source$)).toBe('----------|');
    });
  });

  it('a control that completes without a value never opens either gate', () => {
    scheduler().run(({ cold, expectObservable }) => {
      const condition$ = cold<boolean>('--|');
      const source$ = cold('-a-b-|');
      expectObservable(source$.pipe(when(condition$))).toBe('-----|');
      expectObservable(source$.pipe(unless(condition$))).toBe('-----|');
    });
  });

  it('propagate a control error and tear down the source', () => {
    scheduler().run(({ cold, expectObservable, expectSubscriptions }) => {
      const condition$ = cold('t---#', { t: true }, 'control failure');
      const source$ = cold('--a----b---|');
      expectObservable(source$.pipe(when(condition$))).toBe('--a-#', undefined, 'control failure');
      expectSubscriptions(source$.subscriptions).toBe('^---!');
    });
  });

  it('propagate source errors and tear down the condition', () => {
    scheduler().run(({ cold, expectObservable, expectSubscriptions }) => {
      const condition$ = cold('t--------|', { t: true });
      const source$ = cold('--a-#', undefined, 'source failure');
      expectObservable(source$.pipe(when(condition$))).toBe('--a-#', undefined, 'source failure');
      expectSubscriptions(condition$.subscriptions).toBe('^---!');
    });
  });

  it('unsubscribe both inputs on downstream cancellation', () => {
    scheduler().run(({ cold, expectObservable, expectSubscriptions }) => {
      const condition$ = cold('t------|', { t: true });
      const source$ = cold('--a-b--|');
      expectObservable(source$.pipe(when(condition$)), '^----!').toBe('--a-b');
      expectSubscriptions(condition$.subscriptions).toBe('^----!');
      expectSubscriptions(source$.subscriptions).toBe('^----!');
    });
  });

  it('keep independent latest-condition state per subscription', () => {
    const condition$ = new Subject<boolean>();
    const source$ = new Subject<number>();
    const a: number[] = [];
    const b: number[] = [];
    const gated$ = source$.pipe(when(condition$));
    const sa = gated$.subscribe(x => a.push(x));
    condition$.next(true);
    const sb = gated$.subscribe(x => b.push(x));
    source$.next(1);
    condition$.next(true);
    source$.next(2);
    expect(a).toEqual([1, 2]);
    expect(b).toEqual([2]);
    sa.unsubscribe();
    sb.unsubscribe();
  });
});

describe('choose', () => {
  it('switches branches, ignores duplicate conditions and cancels the old branch', () => {
    scheduler().run(({ hot, cold, expectObservable, expectSubscriptions }) => {
      const condition$ = hot('-t-t-f----|', { t: true, f: false });
      const yes$ = cold('--a--b--|');
      const no$ = cold('--x--y--|');
      const selected$ = choose(condition$)(yes$, no$);
      expectObservable(selected$).toBe('---a---x--y--|');
      expectSubscriptions(yes$.subscriptions).toBe('-^---!');
      expectSubscriptions(no$.subscriptions).toBe('-----^-------!');
    });
  });

  it('does not restart completed branch for an equal condition', () => {
    const control$ = new Subject<boolean>();
    const values: number[] = [];
    const subscription = choose(control$)(of(1), of(2)).subscribe(x => values.push(x));
    control$.next(true);
    control$.next(true);
    control$.next(false);
    control$.next(false);
    control$.next(true);
    expect(values).toEqual([1, 2, 1]);
    subscription.unsubscribe();
  });

  it('cancels the active branch and the condition on unsubscription', () => {
    const condition$ = new Subject<boolean>();
    const branch$ = new Subject<number>();
    const disposed: string[] = [];
    const sub = choose(condition$.pipe(finalize(() => disposed.push('condition'))))(
      branch$.pipe(finalize(() => disposed.push('branch'))),
      of(0),
    ).subscribe();
    condition$.next(true);
    sub.unsubscribe();
    expect(disposed.sort()).toEqual(['branch', 'condition']);
  });
});

describe('partitionWhen and routeWhen', () => {
  it('routes once to complementary branches with a stable snapshot', () => {
    const condition$ = new Subject<boolean>();
    const source$ = new Subject<number>();
    const [yes$, no$] = partitionWhen(condition$)(source$);
    const yes: number[] = [];
    const no: number[] = [];
    const a = yes$.subscribe(x => {
      yes.push(x);
      condition$.next(false);
    });
    const b = no$.subscribe(x => no.push(x));
    source$.next(0);
    condition$.next(true);
    source$.next(1);
    source$.next(2);
    expect(yes).toEqual([1]);
    expect(no).toEqual([2]);
    a.unsubscribe();
    b.unsubscribe();
  });

  it('shares both input subscriptions and disconnects on the last unsubscribe', () => {
    const condition$ = new Subject<boolean>();
    const source$ = new Subject<number>();
    const disposed: string[] = [];
    const [yes$, no$] = partitionWhen(
      condition$.pipe(finalize(() => disposed.push('condition'))),
    )(source$.pipe(finalize(() => disposed.push('source'))));
    const a = yes$.subscribe();
    const b = no$.subscribe();
    expect(condition$.observers).toHaveLength(1);
    expect(source$.observers).toHaveLength(1);
    a.unsubscribe();
    expect(disposed).toEqual([]);
    b.unsubscribe();
    expect(disposed.sort()).toEqual(['condition', 'source']);
  });

  it('supports coordinated synchronous cold-source routing using connect', () => {
    const values: Array<readonly [number, boolean]> = [];
    of(1, 2, 3).pipe(
      connect(shared$ => {
        const [yes$, no$] = partitionWhen(of(false))(shared$);
        return merge(
          yes$.pipe(map(value => [value, true] as const)),
          no$.pipe(map(value => [value, false] as const)),
        );
      }),
    ).subscribe(x => values.push(x));
    expect(values).toEqual([[1, false], [2, false], [3, false]]);
  });

  it('exposes a one-stream alternative without implicit sharing', () => {
    const values: Array<readonly [number, boolean]> = [];
    routeWhen(of(true))(of(1, 2)).subscribe(x => values.push(x));
    expect(values).toEqual([[1, true], [2, true]]);
  });
});
