// What the drop counters actually tell you (Node / TypeScript).
//
// Run: npx tsx observe.ts
//
// THE POINT OF THIS FILE, AND IT IS NOT WHAT YOU EXPECT.
//
// The usual advice — "backpressure is silent, so watch eventsDropped" — is
// wrong for the one mode where it matters most, and that mode is the default.
//
// `eventsDropped` sits at the **producer boundary**: it counts what the bus
// refused from you, not what was lost after it was accepted.
//
//   - drop_oldest (the default) evicts to make room, so publish always
//     succeeds and eventsDropped never moves. The loss shows only in
//     eventsEvicted.
//   - drop_newest and fail_producer refuse the producer instead, so the
//     count publishBatch() returns and eventsDropped both see it.
//
// The exact counts vary between runs and between bindings — the drain worker
// races the producer. The shape is what matters, not the numbers. One publish()
// at a time is slower than the drain worker, so nothing is lost that way; it
// takes a batch to overrun the buffer.
//
// A TYPESCRIPT-SPECIFIC TRAP ALONG THE WAY: counters are `bigint`, not
// `number`. Compare against `0n`; `stats.eventsDropped + 1` is a TypeError and
// `JSON.stringify(stats)` throws.

import { NetNode } from '@net-mesh/sdk';

interface Tick {
  seq: number;
}

type Mode = 'drop_oldest' | 'drop_newest' | 'fail_producer';

async function measure(mode: Mode): Promise<void> {
  // bufferCapacity must be a power of two and >= 1024 — both enforced at
  // construction, and neither is caught by the type checker.
  const node = await NetNode.create({ shards: 1, bufferCapacity: 1024, backpressure: mode });
  const ticks = node.channel<Tick>('ticks');

  // `publishBatch` returns how many the bus took; it never throws for a refusal.
  const batch = Array.from({ length: 20000 }, (_, seq) => ({ seq }));
  const rejected = batch.length - ticks.publishBatch(batch);

  const stats = node.stats();
  console.log(
    `${mode.padEnd(14)} ingested=${stats.eventsIngested} dropped=${stats.eventsDropped} evicted=${stats.eventsEvicted} rejected=${rejected}`,
  );

  await node.shutdown();
}

async function main(): Promise<void> {
  console.log('20,000 events into a 1024-slot buffer, nothing consuming:\n');
  await measure('drop_oldest');
  await measure('drop_newest');
  await measure('fail_producer');
  console.log('\ndrop_oldest tells the producer nothing — and it is the default.');
  console.log('Watch evicted. The other two refuse, so the producer sees it too.');
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
