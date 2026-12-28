# Vehicle testbed: scenarios and calls under load

Measured for slice 3 of [`VEHICLE_TESTBED_PLAN.md`](../plans/VEHICLE_TESTBED_PLAN.md)
on 2026-12-28, at `03c18b576`.

**Machine:** MacBook Pro 16", M1 Max, macOS 13.5. All nodes run in one process and
talk over loopback UDP. The build is `release` without LTO and with 16 codegen
units. These numbers compare runs. They say nothing about a car's hardware.

## How to run it

From `net/crates/net`, with `--car g90` or `--car w214`:

```bash
cargo run --release -p net-mesh-sdk --features net,cortex --example vehicle -- \
  --car g90 --seed 1 --skew --scenario all --tape g90.tape.jsonl
# Decide everything on a tape again:
cargo run --release -p net-mesh-sdk --features net,cortex --example vehicle -- \
  --car g90 --replay ../../../docs/internal/performance/vehicle/g90.seed1.tape.jsonl
# Call matrix, call paths and loads:
cargo run --release -p net-mesh-sdk --features net,cortex --example vehicle -- --car g90 --skew
```

`--skew` sets the clocks of the nodes up to 50 ms wrong either way. The tapes of the
runs with seed 1 are in [`vehicle/`](vehicle). A tape replays to the same decisions.
Running a seed again is the same experiment, not the same run.

## Scenarios

Three runs per car, seeds 1 to 3. Every outcome was as declared, and nothing was
later than its limit.

| | G90 | W214 |
|---|---|---|
| **Corner:** the higher unit takes the brakes over | 1.2 to 4.2 ms | 3.2 to 4.5 ms |
| It dies: the next one holds them | 83 to 88 ms | 81 to 84 ms |
| Nobody asks: declared mode | 102 to 104 ms | 95 to 103 ms |
| **Regeneration:** motor refused, friction does it all | 1 ms | 1 ms |
| Motor's node dies, friction does it all | 27 to 36 ms | 21 to 50 ms |
| One split after that (10 ms before) | 24 ms | 44 ms |
| **Cockpit:** back in the car after it starts | 51 to 83 ms | 72 to 82 ms |
| Longest gap, beyond the 200 ms it was off | 72 to 100 ms | 91 to 100 ms |
| **Key:** from the key's arrival to the start | 151 to 175 ms | 204 to 224 ms |
| A call to a unit that sleeps fails after | 24 to 77 us | 30 to 68 us |
| **Parked:** nodes restarted one by one | 9 in 0.39 to 0.40 s | 11 in 0.51 to 0.53 s |
| Longest absence of one | 67 ms | 69 ms |
| **Workshop:** a right taken back at every node | 87 to 97 ms | 102 to 109 ms |

- **Limits.** Handover: the actuator's 5 ms cycle. Death and silence: 100 ms for
  which a request counts, plus the cycle. The testbed adds 20 ms for the host. They
  are this testbed's numbers, not a maker's.
- **The time to a safe state is the policy's, not Net's.** The brake unit sees that a
  request is too old, whatever the network knows by then.
- **Data age.** The decisions used data up to 4.7 ms old. The bound that needs no
  common clock was never below the true age, and at most 1.2 ms above it at its
  largest. The age by the nodes' own clocks was wrong by up to 95 ms.
- **Workshop.** The proof of another call and a new call on the old grant were
  refused at once, after the tester reconnected, and after the provider restarted.
  The handler did not run, and the tester's other rights still worked.
- **Restart times are for a process that is loaded already.** A real unit also boots
  its operating system.

### Between two software levels

A node takes calls from its own level and the one before, and half the nodes are
updated:

| Calls between nodes | G90 | W214 |
|---|---|---|
| Levels 1 and 2: answered at once | 159 | 145 |
| Answered when the caller tried its older level | 61 | 118 |
| Levels 1 and 3: no level in common | 121 of 220 | 157 of 263 |

A caller learns a provider's level only from its refusal, because the version of a
protected service is not announced. Each such pair costs one wasted call.

## Calls one after another

| Median, p99, p99.9, maximum | G90 | W214 |
|---|---|---|
| Public | 40, 106, 214, 3,060 us | 36, 97, 150, 321 us |
| Protected by a grant | 112, 201, 385, 2,605 us | 110, 179, 244, 1,111 us |
| By a grant and a subnet | 112, 201, 387, 2,982 us | 111, 182, 246, 1,628 us |
| Whole car, 10 at once | 33,300 calls/s | 31,700 calls/s |
| Whole car, 100 at once | 45,200 calls/s | 43,700 calls/s |

## While driving

Every unit reads each sensor it may read, once per period, for 5 s: about 11,000 to
13,000 control reads a second (sensors with a period of 10 ms or less). A read is
late if its answer comes after the sensor's next value. "Without Net" is a bare UDP
ping in the same process at the same time.

| Control reads, median / p99 | G90 | W214 | Without Net |
|---|---|---|---|
| Nothing beside them | 438 us / 4.0 ms | 332 us / 6.0 ms | 75 to 93 us / 0.4 to 3.1 ms |
| Six cameras | 386 us / 6.7 ms | 379 us / 6.4 ms | 64 to 89 us / 1.8 to 3.6 ms |
| And an update, 117 MB/s | 484 us / 7.8 ms | 454 us / 5.9 ms | 67 to 69 us / 2.4 to 2.5 ms |
| And a flood, 0.9 to 1.0 GB/s | 594 us / 2.1 ms | 651 us / 2.1 ms | 74 to 84 us / 0.9 to 1.0 ms |

No call failed, and all 918 pictures arrived whole in every run. Between 0.1 % and
2.8 % of the control reads were late.

**Do not read the tails as Net's.** macOS wakes threads late when the machine has
little to do: the bare ping has the same tail, and the tail is shortest under the
heaviest load. Honest tails need Linux (slice 5). The medians say that the heaviest
load costs a control read 0.15 to 0.3 ms.
