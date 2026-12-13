// Integration tests for the declarative view (`ViewAdapter`) through
// the napi boundary. The reducers themselves are covered by the Rust
// unit tests in `src/adapter/net/cortex/view/`; this file holds what
// the binding adds: JSON in and out, key shapes, the watch iterator,
// snapshot round-trip, and error classification.

import { describe, expect, it } from 'vitest';

import { CortexError, Redex, ViewAdapter, type ViewConfig } from '../src/cortex';

const ORIGIN = 0xabcdef01n;

const ORDERS: ViewConfig = {
  key: ['/tenant', '/order'],
  fields: {
    status: { op: 'last', path: '/status' },
    events: { op: 'count' },
    total: { op: 'sum', path: '/amount' },
    history: { op: 'append', path: '/status', cap: 2 },
  },
  delete_when: { path: '/status', equals: 'deleted' },
};

interface OrderRow {
  status?: string;
  events?: number;
  total?: number;
  history?: string[];
}

let channelSeq = 0;
function channel(): string {
  channelSeq += 1;
  return `test/view-${channelSeq}`;
}

async function settle<R>(view: ViewAdapter<R>, seq: bigint): Promise<void> {
  await view.waitForToken(view.token(seq), 5000);
}

describe('ViewAdapter', () => {
  it('folds JSON events into rows', async () => {
    const view = await ViewAdapter.open<OrderRow>(new Redex(), channel(), ORIGIN, ORDERS);
    view.ingest({ tenant: 'a', order: 1, status: 'placed', amount: 40 });
    view.ingest({ tenant: 'a', order: 2, status: 'placed', amount: 5 });
    view.ingest({ tenant: 'b', order: 1, status: 'placed', amount: 7 });
    const seq = view.ingest({ tenant: 'a', order: 1, status: 'paid', amount: 2 });
    await settle(view, seq);

    expect(view.count()).toBe(3);
    // The integer key component 1 is the row key "1".
    expect(view.get(['a', '1'])).toEqual({
      status: 'paid',
      events: 2,
      total: 42,
      history: ['placed', 'paid'],
    });
    expect(view.get(['a', '9'])).toBeNull();

    expect(view.list({ prefix: 'a' }).map((r) => r.key)).toEqual([
      ['a', '1'],
      ['a', '2'],
    ]);
    const first = view.list({ limit: 1 });
    expect(first).toHaveLength(1);
    expect(view.list({ after: first[0].key }).map((r) => r.key.join('/'))).toEqual(['a/2', 'b/1']);
    view.close();
  });

  it('skips and counts bad events instead of stopping', async () => {
    const view = await ViewAdapter.open<OrderRow>(new Redex(), channel(), ORIGIN, ORDERS);
    view.ingest({ tenant: 'a', order: 1, status: 'placed', amount: 1 });
    view.ingest({ order: 1, amount: 1 }); // no tenant: key error
    const seq = view.ingest({ tenant: 'a', order: 1, status: 'paid', amount: 'lots' });
    await settle(view, seq);

    // The bad amount skipped only `total`; the same event still
    // updated the other fields.
    expect(view.get(['a', '1'])).toMatchObject({ status: 'paid', events: 2, total: 1 });
    const stats = view.stats();
    expect(stats.keyErrors).toBe(1n);
    expect(stats.typeErrors).toBe(1n);
    expect(stats.applied).toBe(2n);
    expect(stats.lastErrorSeq).toBe(seq);
    expect(view.isRunning()).toBe(true);
    view.close();
  });

  it('accepts a single-string key and a view with no key', async () => {
    const redex = new Redex();
    const byId = await ViewAdapter.open(redex, channel(), ORIGIN, {
      key: '/id',
      fields: { n: { op: 'count' } },
    });
    await settle(byId, byId.ingest({ id: 'x' }));
    expect(byId.get('x')).toEqual({ n: 1 });
    byId.close();

    const single = await ViewAdapter.open(redex, channel(), ORIGIN, {
      fields: { n: { op: 'count' }, last: { op: 'last', path: '' } },
    });
    await settle(single, single.ingest([1, 'two', null]));
    expect(single.get()).toEqual({ n: 1, last: [1, 'two', null] });
    single.close();
  });

  it('rejects an invalid config with a CortexError', async () => {
    const open = (config: unknown) =>
      ViewAdapter.open(new Redex(), channel(), ORIGIN, config as ViewConfig);
    await expect(open({ fields: { n: { op: 'average', path: '/x' } } })).rejects.toThrow(
      /unknown op/,
    );
    await expect(open({ fields: { n: { op: 'count' } }, extra: 1 })).rejects.toBeInstanceOf(
      CortexError,
    );
    // The terse form from an earlier draft of the design is not accepted.
    await expect(open({ fields: { status: { last: '/status' } } })).rejects.toThrow(/"op"/);
    await expect(ViewAdapter.open(new Redex(), channel(), ORIGIN, '{not json')).rejects.toThrow(
      /not valid JSON/,
    );
  });

  it('reports its config in canonical form', async () => {
    const view = await ViewAdapter.open(new Redex(), channel(), ORIGIN, {
      fields: { n: { op: 'count' } },
    });
    expect(JSON.parse(view.configJson())).toEqual({
      envelope: 'cortex',
      on_error: 'skip',
      fields: { n: { op: 'count' } },
    });
    // The canonical form is itself a valid config that opens the same view.
    const again = await ViewAdapter.open(new Redex(), channel(), ORIGIN, view.configJson());
    expect(again.configJson()).toBe(view.configJson());
    again.close();
    view.close();
  });

  it('close ends a pending watch and releases an idle one', async () => {
    const view = await ViewAdapter.open(new Redex(), channel(), ORIGIN, ORDERS);
    const rows = await view.watch(['a', '1']);
    const it = rows[Symbol.asyncIterator]();
    expect((await it.next()).value).toBeNull();
    // Closing the view stops the fold, which ends the watch rather than
    // leaving the next read hanging.
    const pending = it.next();
    view.close();
    expect((await pending).done).toBe(true);

    // Closing an idle iterator ends it at once.
    const view2 = await ViewAdapter.open(new Redex(), channel(), ORIGIN, ORDERS);
    const idle = await view2.watch(['a', '1']);
    const it2 = idle[Symbol.asyncIterator]();
    expect((await it2.next()).value).toBeNull();
    idle.close();
    expect((await it2.next()).done).toBe(true);
    view2.close();
  });

  it('refuses an event that cannot be serialized', async () => {
    const view = await ViewAdapter.open(new Redex(), channel(), ORIGIN, {
      fields: { n: { op: 'count' } },
    });
    expect(() => view.ingest(undefined)).toThrow(CortexError);
    view.close();
  });

  it('watch yields the current row, changes, and a delete as null', async () => {
    const view = await ViewAdapter.open<OrderRow>(new Redex(), channel(), ORIGIN, ORDERS);
    const rows = await view.watch(['a', '1']);
    const it = rows[Symbol.asyncIterator]();

    expect((await it.next()).value).toBeNull(); // absent to begin with

    await settle(
      view,
      view.ingest({ tenant: 'a', order: 1, status: 'placed', amount: 4 }),
    );
    expect((await it.next()).value).toMatchObject({ status: 'placed', total: 4 });

    await settle(view, view.ingest({ tenant: 'a', order: 1, status: 'deleted' }));
    const deleted = await it.next();
    expect(deleted.done).toBe(false);
    expect(deleted.value).toBeNull();

    rows.close();
    expect((await it.next()).done).toBe(true);
    view.close();
  });

  it('snapshot + restore resumes without double counting', async () => {
    const redex = new Redex();
    const name = channel();
    const view = await ViewAdapter.open<OrderRow>(redex, name, ORIGIN, ORDERS);
    view.ingest({ tenant: 'a', order: 1, status: 'placed', amount: 10 });
    view.ingest({ tenant: 'a', order: 1, amount: 'bad' }); // skipped field, early in the log
    const seq = view.ingest({ tenant: 'a', order: 1, status: 'paid', amount: 5 });
    await settle(view, seq);
    const snapshot = view.snapshot();
    expect(snapshot.lastSeq).toBe(seq);

    // One more event after the snapshot, for the restore to replay.
    await settle(
      view,
      view.ingest({ tenant: 'a', order: 1, status: 'shipped', amount: 1 }),
    );
    view.close();

    const restored = await ViewAdapter.openFromSnapshot<OrderRow>(
      redex,
      name,
      ORIGIN,
      ORDERS,
      snapshot,
    );
    expect(restored.get(['a', '1'])).toMatchObject({ status: 'shipped', events: 4, total: 16 });
    expect(restored.stats().typeErrors).toBe(1n);
    restored.close();

    // The same snapshot under a different config is refused.
    await expect(
      ViewAdapter.openFromSnapshot(
        redex,
        name,
        ORIGIN,
        { key: ['/tenant', '/order'], fields: { events: { op: 'count' } } },
        snapshot,
      ),
    ).rejects.toThrow(/different view config/);
  });

  it('a raw view folds a log written with a plain append', async () => {
    const redex = new Redex();
    const name = channel();
    const file = redex.openFile(name);
    file.append(Buffer.from(JSON.stringify({ id: 'a', n: 2 })));
    file.append(Buffer.from(JSON.stringify({ id: 'a', n: 3 })));

    const view = await ViewAdapter.open(redex, name, ORIGIN, {
      envelope: 'raw',
      key: '/id',
      fields: { total: { op: 'sum', path: '/n' } },
    });
    // No wait: open resolves caught up.
    expect(view.get('a')).toEqual({ total: 5 });
    view.close();
  });

  it("on_error: 'stop' halts the view and waiters reject", async () => {
    const view = await ViewAdapter.open(new Redex(), channel(), ORIGIN, {
      on_error: 'stop',
      key: '/id',
      fields: { total: { op: 'sum', path: '/x' } },
    });
    await settle(view, view.ingest({ id: 'a', x: 1 }));
    view.ingest({ id: 'a', x: 'oops' });
    const after = view.ingest({ id: 'a', x: 1 });
    await expect(view.waitForSeq(after)).rejects.toBeInstanceOf(CortexError);
    expect(view.isRunning()).toBe(false);
    expect(view.get('a')).toEqual({ total: 1 });
  });
});
