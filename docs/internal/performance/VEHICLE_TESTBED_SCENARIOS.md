# Vehicle testbed: scenarios and calls under load

Measured for slices 3 to 5 of
[`VEHICLE_TESTBED_PLAN.md`](../plans/VEHICLE_TESTBED_PLAN.md) on 2026-12-28. The
scenarios and loads on macOS are from `03c18b576`, the faults from `882805bee`, and
everything under "On Linux" from `57761b720`. "A network for each domain" is of
2026-12-29, from `d5f561f41`, `48f32fbda` and the commits between them.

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
heaviest load. The medians say that the heaviest load costs a control read 0.15 to
0.3 ms. For the tails see "On Linux".

## Faults

Each node is a process of its own (`--fault all`, or one by name). Every outcome was as
declared.

| | G90, macOS | W214, macOS | Linux, both |
|---|---|---|---|
| **Start:** every service found | 185 to 205 ms | 185 to 205 ms | 69 to 760 ms |
| **Holder of the brakes killed:** the next one holds them | 83 to 104 ms | 83 to 104 ms | 106, 108 ms |
| That one killed too: only the driver brakes | 97 to 99 ms | 97 to 99 ms | 98, 87 ms |
| **Brake unit killed:** its callers know | 108 to 115 ms | 108 to 115 ms | 107 to 112 ms |
| Answers again after its restart | 42 to 64 ms | 42 to 64 ms | 36 to 59 ms |
| **Flooding sensor:** values sent in 2 s, let through | 37,000 to 38,000, 401 | the same | 35,160 and 37,280, 402 |
| **Cockpit killed and restarted:** callers without an answer | about 60 ms | about 60 ms | 41 to 221 ms |
| **Link cut for 1 s:** back after it is mended | 5 to 10 ms | 5 to 10 ms | 3, 8 ms |
| **Right taken back during a call:** gone everywhere | 100 to 108 ms | 100 to 108 ms | 10, 7 ms |

- **Nothing else fails.** In each fault, no call that does not need the broken node
  failed: between 576 and 33,888 of them in a run.
- **The flood check can fail.** With the bridge's limit removed, 38,621 values go on Net
  and the run is wrong.
- **A unit that is busy** for 5, 20 or 100 ms at a time answers in 3, 11 and 42 to 44 ms
  at the median. At 100 ms about 45 % of the calls to it get no answer in their 50 ms.

### How fast Net can notice a death

Heartbeat and timeout set to the same time. The node is idle, then busy for 100 ms at a
time, then killed:

| | Busy node declared dead | Death known to all after |
|---|---|---|
| 500 ms | never | 1.3 to 1.4 s |
| 200 ms | never | 0.5 to 0.8 s |
| 100 ms | never | 0.27 to 0.35 s |
| 50 ms | in all but one run | 0.1 to 0.2 s |
| 20 ms | always | 55 to 79 ms |

### A wrong clock

One node's whole process has another clock (Linux with `libfaketime`). Both cars, calls
from that node and to it:

| Its clock is off by | Tolerance 0 (default), before | Tolerance 0, now | Tolerance 300 s |
|---|---|---|---|
| 20 ms, 1 s or 10 s | all refused in one direction | all answered | all answered |
| 45 s or 250 s | all refused | all refused | all answered |
| 400 s | all refused | all refused | all refused |
| 56 years behind | does not start | does not start | does not start |

### Upgrades with the released programs

Four nodes of one organization, upgraded one at a time, with real 0.50.0, 0.51.0 and
current programs (`--example release_mix`). Small calls, large replies and large
requests, both ways, at every step:

| | Result |
|---|---|
| 0.51 to current | every call is answered |
| 0.50 to 0.51 or current, default | nothing passes between the releases |
| The same with `--accept-non-members` | small calls pass, over about 8 KB do not |

When a large call fails there, a request to a 0.50 node and a reply to one end as a bare
timeout. Only a current caller that wants a large reply from a 0.50 node is told why.

## On Linux

The same M1 Max, in Docker Desktop's virtual machine with all 10 processors. Its sockets
hold 208 KiB, where macOS gives 4 MiB. That is the main difference, and it is what most
Linux systems start with. Three runs per car, all as declared:

| | G90 | W214 |
|---|---|---|
| Next unit holds the brakes | 81 to 83 ms | 80 to 84 ms |
| Nobody asks: declared mode | 79 to 103 ms | 82 to 98 ms |
| Cockpit back after it starts | 36 to 48 ms | 50 to 230 ms |
| All nodes restarted one by one | 0.27 to 0.30 s | 0.8 to about 2 s |
| Right taken back at every node | 9 to 10 ms | 10 to 11 ms |
| Public call, median and p99.9 | 76, 187 to 207 us | 78, 200 to 216 us |
| Protected by a grant and a subnet | 155, 295 to 337 us | 162, 333 to 449 us |
| Whole car, 100 at once | 48,100 to 53,900 calls/s | 59,600 to 60,500 calls/s |

| Control reads, median / p99 / p99.9 | G90 | W214 |
|---|---|---|
| Nothing beside them | 0.7 / 3.5 to 4.1 / 5.5 to 6.4 ms | 0.5 / 3.3 to 3.8 / 5.6 to 7.1 ms |
| Six cameras | 0.7 / 3.0 to 3.7 / 5.1 to 7.8 ms | 0.5 / 3.5 / 5.7 to 6.1 ms |
| And an update, 117 MB/s | 0.7 / 4.2 to 4.4 / 5.9 to 23 ms | 0.5 / 2.2 to 3.7 / 4.7 to 5.8 ms |
| And a flood, 2.1 to 2.3 GB/s | 0.6 / 12 / 33 to 43 ms | 0.6 / 12 / 21 to 53 ms |

- **The flood's tail is Net's own.** The bare ping beside it has a p99 of 0.6 to 1.0 ms.
  Before a sender noticed its queue on a short path (`bbc3d4898`) and the last packet of
  a burst stopped waiting for a timeout (`8796bb6ab`), this p99 was 48 to 66 ms.
- **In the other rows most of the tail is the machine's.** The ping alone has a p99 of 1.1
  to 3.4 ms there.
- **A flood starves the cameras.** They send without asking for a repair, and beside the
  flood they got off 113 to 254 of 918 pictures, of which 100 to 180 arrived whole.
  Beside the update it was 748 to 918, and all but 4 to 8 arrived.
- **A start loses 3 to 16 % of its packets**, and Net repairs that. If the lost packet is
  part of a handshake, a node connects about 180 ms later. That is why a few restarts of
  the W214 take 200 ms and not 30.

## A network for each domain

The same Linux. Every node has a network namespace and one cable to the switch of its
domain, and only the gateway has one to each. *Clean* cables have no limits. *Rough* ones
carry 100 Mbit/s (the gateway's 1 Gbit/s) and lose one frame in 200. From
`net/crates/net`:

```bash
sdk/examples/vehicle/linux.sh --car g90 --cables
sdk/examples/vehicle/linux.sh --car g90 --cables --mbit 100 --loss 0.5 --scenario all
sdk/examples/vehicle/linux.sh --car g90 --cables --mbit 100 --loss 0.5 --cpu 25 --fault all
```

One run each. The matrix has 0 wrong answers in all four, and all scenarios end as
declared.

| | G90 clean | G90 rough | W214 clean | W214 rough |
|---|---|---|---|---|
| Public call, median and p99 | 91, 158 us | 93 us, 1.5 ms | 105, 180 us | 114 us, 9.0 ms |
| Grant and subnet | 166, 250 us | 173 us, 6.1 ms | 201, 295 us | 217 us, 9.1 ms |
| The same through the gateway | 198, 309 us | 210 us, 9.5 ms | 200, 297 us | 217 us, 9.6 ms |
| Whole car, 100 at once | 56,600 calls/s | 48,800 calls/s | 48,900 calls/s | 44,700 calls/s |
| Calls that failed | 0 | 0 | 0 | 0 |

A lost packet costs a call 10 to 25 ms, and does not make it fail.

| Control reads on clean cables, median / p99 | G90 | W214 |
|---|---|---|
| Nothing beside them | 0.7 / 2.2 ms | 0.5 / 3.2 ms |
| Six cameras | 0.7 / 4.6 ms | 0.5 / 2.6 ms |
| And an update, 117 MB/s | 0.6 / 2.1 ms | 0.5 / 2.2 ms |
| And a flood, 0.6 GB/s | 0.5 / 10.7 ms | 7.4 / 11.2 ms |

### Restarts

One node starts again 30 times. Median, nine in ten, and worst, from its start until
everything is found both ways:

| | G90 | W214 |
|---|---|---|
| Clean, two runs | 45 to 47, 50 to 51, 52 to 53 ms | 44 to 47, 49 to 52, 55 to 56 ms |
| One frame in 200 lost, before `7b34e1c42` | 291, 749, 972 ms | 295, 473, 673 ms |
| The same, now | 107, 309, 623 ms | 133, 219, 565 ms |
| Rough and a quarter of a core per node, 120 starts | 0.33, 0.59, 0.71 s | 0.36, 0.73, 2 s |

The last row has the median of four runs' medians, and the worst of the rest.

### Faults

All eleven on both cars, clean, and rough with a quarter of a core per node. Each was run
twice, before and after `48f32fbda`. In the first round one rough run reported a wrong
clock as breaking the car: the unit worked and had not found everything within 4 s. That
led to the fix. In the second round nothing was wrong. The rough G90 was late twice: one
call beside the flood had no answer within 50 ms, and calls past the cut cable had none for
147 ms where 120 are allowed.

| | Clean | Rough, a quarter of a core |
|---|---|---|
| Next unit holds the brakes | 83 to 105 ms | 83 to 103 ms |
| Nobody asks: declared mode | 93 to 105 ms | 92 to 102 ms |
| The gateway dies: its callers know | 59 to 62 ms | 60 to 63 ms |
| And get through again after it starts | 40 to 58 ms | 0.3 to 0.7 s |
| A cable is cut: first call fails | 7 to 8 ms | 5 to 8 ms |
| And gets through again | 5 to 10 ms | 4 to 8 ms |
| Heartbeat of 100 ms: death known, no false alarm | 283 to 314 ms | 308 to 361 ms, once 2.2 s |

With a heartbeat of 50 ms a busy node is declared dead, also on clean cables, and on the
rough W214 an idle one was too.

### A clock 250 s off, and lost packets

A node of an organization that allows for 300 s starts again and again, with its clock
250 s ahead and 250 s behind in turn, on rough cables with a quarter of a core:

| | Found everything | Slowest |
|---|---|---|
| Before `48f32fbda`, W214 | 15 of 22 | the others not within 20 s |
| Now, both cars | 160 of 160 | 0.6 s |

On clean cables all 40 of 40 did before as well.

### An update over cables that lose packets

The G90's update, 117 MB/s from the telematics unit through the gateway to every node,
for 5 s. "Fragments" is what the kernel does with datagrams that lost one:

| Packets of the update | Frames lost | Fragments | Update | Longest wait of a sender |
|---|---|---|---|---|
| 8 KB | none | default: 30 s, 4 MiB | 117 MB/s | 4 ms |
| 8 KB | 0.1 % or 0.5 % | default | **its streams fail** | |
| 8 KB | 0.5 % | 1 s, 4 MiB | 92 MB/s | 1 s |
| 8 KB | 0.5 % | 1 s, 64 MiB | 117 MB/s | 49 ms |
| 1.3 KB | 0.5 % | default | 117 MB/s | 27 ms |
| 1.3 KB | 2 % | default | 117 MB/s | 52 ms |

When the streams fail, the gateway holds 364 broken datagrams in 4,194,912 bytes, the most
it may. The rows with 1.3 KB are from a testbed that hands Net one event of 1,300 bytes at
a time; that change is not committed. Since then Net does the same by itself, with nothing
set ([measured](../plans/PATH_SIZED_PACKETS_PLAN.md#with-nothing-configured)).
`VEHICLE_DATAGRAM=8210` brings the 8 KB packets back.

### Cameras over cables that lose packets

The G90's six cameras for 5 s, with nothing else but the calls. 918 pictures are due, of
100 KB each, on streams without repair. Before and after a lossy stream writes off at once
what it lost (31 December 2026, MacBook Pro M1 Max, Docker with 8 cores). Four runs each,
in turn:

| Cables | | Pictures sent | Arrived whole | Oldest on arrival | Other calls, p99 |
|---|---|---|---|---|---|
| 1 Gbit/s, 0.5 % lost | before | 406 to 469 | 171 to 207 | 0.05 to 3.0 s | 9 to 12 ms |
| | after | 912 to 918 | 379 to 448 | 0.02 to 0.10 s | 9 to 12 ms |
| 1 Gbit/s, 2 % lost | before | 125 to 247 | 2 to 6 | under 5 ms | 14 to 17 ms |
| | after | 914 to 918 | 37 to 44 | 0.01 to 0.04 s | 14 to 15 ms |
| 50 Mbit/s, overloaded | before | 529 to 577 | 262 to 266 | 0.2 to 4.2 s | 6 to 8 ms |
| | after | 541 to 587 | 249 to 258 | 0.2 to 2.3 s | 8 to 29 ms |

- **All pictures are sent.** That most of them still lose a packet on the way is what a
  stream without repair does. A picture is some 78 packets, and each crosses two cables that
  lose some, to the gateway and from it. The 4 to 5 % that arrive whole at 2 % loss, and 41
  to 49 % at 0.5 %, are what chance leaves of twice that many.
- **A busy computer can still look like a queue.** With a compiler running beside it, one
  more run at 0.5 % loss sent 816 pictures, and the oldest was 0.3 s on arrival.
- **The overloaded cable is a little worse for the others.** The cameras ask for three times
  what it carries. The old flaw stopped them for seconds, and that kept the queue short.
  Writing off everything at once put the p99 of the other calls at 50 to 63 ms. So while the
  round trips show a queue, lost bytes stay charged. How long that holds after the last sign
  of a queue is a choice between them and a false alarm, which stops a camera for as long:
  0.25 s gave 14 to 46 ms, 0.5 s 28 to 41 ms, 1 s 8 to 28 ms and 2 s 8 to 29 ms, three runs
  each. It is 1 s.
- **Going on with a part of the window** while there is a queue does not work: a quarter or
  less of it kept the p99 at 7 to 48 ms.

## An hour, and what it found

Run on 31 December 2026 on another machine than the rest of this page: Windows, Docker
Desktop with 32 processors. Compare these numbers with each other only.

**A long drive needs minutes to show anything.** The default of 5 s is too short. With
`--driving nothing --seconds 600` for example, and a call that fails makes the run fail:

| Ten minutes | Before | Now |
|---|---|---|
| First call refused after | 94 to 109 s | none |
| Calls refused, G90 and W214 | 31 %, 21 % (beside the update) | none (nothing beside them) |
| Memory of the whole car at the end | 1.4, 1.6 GB | 0.57, 0.74 GB |

The provider's replay guard was full. It holds 30 s of calls now, where it held 330. Part of
the memory was a table that only builds for tests have.

**Rough cables, a quarter of a core per node.** Five seeds, median and worst. "Before" is
24d99f2ba, and "calls skipped" has the fixes of 31 December, but announces in both formats:

| | Before | Calls skipped | Now | Limit |
|---|---|---|---|---|
| Calls cross the gateway again after it starts, G90 | 2.40 s, never | 0.62, 0.71 s | 0.52, 0.53 s | 1 s |
| The same, W214 | 2.57, 3.06 s | 0.54, 0.73 s | 0.43, 0.52 s | 1 s |
| Calls past a cockpit that restarts, longest gap, G90 | 78, 233 ms | 52, 121 ms | 60, 60 ms | 120 ms |
| The same, W214 | 351, 542 ms | 309, 410 ms | 80, 100 ms | 120 ms |

- **The old announcement format was the rest of it.** Beside its parts each node sent its
  whole set and its sealed services once more, and a node that starts makes all others do so.
- **With a short heartbeat a car did not start**, as nodes that had taken each other for
  failed did not find each other again. Of eight starts each, all succeed now with 200, 100
  and 50 ms, and four with 20 ms. Before, 17 of 18 failed with 50 ms. Three things were lost
  for good: who a peer is if only one side had failed it, the same if a relayed copy of its
  announcement came first, and a gateway's route to a neighbour that was quiet for just too
  long.
- **A busy node is still taken for failed with a heartbeat of 100 ms or less here**, in five
  of eight runs. The test keeps it busy for 100 ms of computing at a time. With a quarter of a
  core that takes 400 ms, and the verdict comes after 300. With 200 ms it does not happen.
