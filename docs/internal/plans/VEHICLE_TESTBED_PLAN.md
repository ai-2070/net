# Vehicle testbed: W214 and G90 profiles on Net

## Status

**In progress** (2026-12-29, revision 8). Slices 1 to 4 are reviewed. Slice 5 is built
and waits for review; see "What slice 5 found". What it fixes in Net goes out with
0.52.

Revision 8, 2026-12-29: slice 5's results. Every domain has a network of its own, and
cables that lose packets.

Revision 7, 2026-12-28: slice 4's results. A process for each node, nine faults, real
0.50 and 0.51 nodes, and the first runs on Linux.

Revision 6, same day: slice 3's results. All seven scenarios run on both cars.

Revision 5, same day: slice 2's results. A service can name the subnets it takes
calls from, both layouts run, and announcements take the direct path.

Revision 4, same day, after approval: protocol fixes and performance work are now
part of this plan. See "Protocol and performance".

Revision 2, same day, after a review: adds data age as a metric of every scenario,
declared arbitration with handover times, time to a safe state, a flooding
endpoint, a half-updated car, seeded replay, and a retry after revocation.

Revision 3, same day, after a search for real ECU lists: corrects the node layout,
bases the endpoints on named BMW units, replaces an invented degraded mode with the
documented one, and adds failures that these cars and their relatives have had. The
search also covered the BMW G09 and G65 and the Mercedes W223 facelift, X254 and
X540. That adds a second layout, central computers with zone controllers. See "What
the public record shows".

**Goal:** one organization, one vehicle, built like a modern car: a few powerful
computers that host many services, smaller controllers behind them, and functions
that cut across domains. The testbed shows what subnet boundaries stop, how fast
nRPC calls are under load, and what happens when parts fail.

The two profiles are the Mercedes-Benz W214 (E-Class) and the BMW G90 (M5).

## The gap

Read at `c5abfec4c`, before any slice. Paths are under `net/crates/net/`. Nothing
here was run. Slice 2 closed the first point for unary services inside an
organization.

- **Subnets do not limit who can make an nRPC call.** Nothing in
  `src/adapter/net/mesh_rpc.rs` reads a caller's subnet admission. Its hot-path
  reader is the protected relay in `src/adapter/net/mesh.rs`. A node with a
  direct session to a provider is not stopped by its subnet.
- **A subnet export checks the provider, not the caller.** `verify_subnet_export`
  (`src/adapter/net/org_admission_gate.rs:358`) checks the provider's `EXPORT`
  right. Exported services are unary only and publicly discoverable.
- **nRPC cannot cross a credentialed gateway.** Such a gateway refuses untagged
  routed packets (`mesh.rs:36596`). The relay re-tags envelopes it receives, but
  the only function that lets a sender create one, `seal_route_hop_to_peer`
  (`mesh.rs:25991`), is compiled for tests and `fixtures` only.
- **What limits calls inside one organization today** is current membership, which
  is needed to connect, and a dispatcher grant, which can name one exact
  capability.
- **Existing vehicle tests are about authority.** `tests/subnet_auth_e2e.rs`
  models two BMW vehicles and covers grants, revocation, epochs, replay and
  export. It has no in-vehicle call matrix, load or timing.
- **`CallOptions` has no priority field** (`mesh_rpc.rs:118`), so how control calls
  fare beside bulk traffic has to be measured.
- **A half-updated car already splits by default.** A 0.51 node that belongs to an
  organization refuses 0.50 nodes, members too, and calls over about 8 KB do not
  cross between the two versions
  (`docs/releases/RELEASE_v0.51_DOOM_DANCE.md`, "Breaking changes").
- **Protected services do not announce their contract version.** A description is
  sent only for a service that is served publicly
  (`sdk/src/service_descriptor.rs`), so a caller cannot discover a schema mismatch
  on an organization's own services.
- **Net's wall clock cannot be injected.** Admission reads `SystemTime` directly
  (`src/adapter/net/behavior/admission_clock.rs`), so skewing it takes a separate
  process.

## The design

### What a modern car changes

- **One computer hosts many services.** Mercedes says the W214's screens and
  infotainment, previously separate domains, share one processor. That is the
  cockpit only, not the whole car, but it puts the driver's instruments and
  third-party apps on one node. One node must therefore host services with
  different trust levels.
- **Functions cut across domains.** BMW says the M5's all-wheel drive, rear
  differential and steering are networked with one central transverse dynamics
  manager. Several requesters compete for the same actuators.
- **The car is not always on, and no two are the same.** It has options, sleep and
  wake, charging, updates and workshop modes.

### What the public record shows

No wiring diagram, bus matrix or service catalog for either car was found in public.
What was found, strongest first:

- **Filings with NHTSA, by the makers.** They name units and describe failures:
  - **G60 brakes.** One Integrated Brake unit carries power assist. When it fails,
    ABS and stability control may go too. Mechanical braking stays, the parking
    brake is applied automatically, and emergency brake force distribution remains
    (24V-739). NHTSA's lookup lists the related 24V-104 for the 2025 M5; BMW's own
    bulletin tables do not list the G90.
  - **W214 cockpit.** The infotainment unit can reset "as part of an intended
    fallback behavior", and the instrument cluster briefly goes without driving
    information (26V-281). About 62% of the affected cars had the over-the-air fix
    eight months after its rollout began.
  - **W214 cockpit and brakes.** Faulty MBUX software could permanently disable
    assistance functions, so that braking for cross traffic did not trigger
    (24V-688).
  - **G60 sleep and update.** A roof unit (FZD) that fails to sleep drains the
    battery, can abort a remote update, and can be left degraded (SIB 61 15 26).
  - **G60 fuel pump unit.** It can fall asleep at the wrong time and stop
    communicating, so the engine cranks but does not start (SIB 16 01 24).
  - **C-Class and GLC (206, 254), not the W214.** The central gateway is reported as
    part of the electronic ignition lock, and one door unit can keep the interior
    CAN bus awake. A 2024 campaign covers the same ignition lock unit, N73/3, on the
    206, 223 and 254, so three relatives of the W214 share it.
  - **XM (G09), the G90's nearest relative.** It is in the same brake recalls as the
    G60 (24V-104, 24V-739). A fault in its charging unit's software can stop the car
    restarting after it has been parked, or cost it drive (MC-10235193).
  - **AMG GLC and S-Class (254, 223).** The starter-alternator's control unit can
    overload its processor. Its own monitoring then sees a fault that is not there
    and switches the unit off, and the car can lose drive (25V-129).
- **Press releases, by the makers.** They describe two different layouts:
  - **Specialized control units.** BMW says the combustion and plug-in 2027 X5 (G65)
    has a Lateral Dynamics Management that coordinates agility and all-wheel drive,
    while stabilization and engine management "remain part of BMW's proven network
    of specialized control units". That matches our G90.
  - **Central computers.** The electric iX5, the same G65 generation, adds the
    "Heart of Joy", one computer for drive, brakes, part of the steering, charging
    and recuperation. In the Neue Klasse, BMW has four such computers, joined by
    fast links to zone controllers at the front, centre, rear and roof.
  - **Mercedes MB.OS**, in the W223 facelift and the electric GLC (X540). Mercedes
    describes the W223's as a "network of powerful computers connected by high-speed
    ethernet". It gives no count and no zone layout for either car.
  - **Both makers name nearly the same four domains:** infotainment, automated
    driving, body and comfort, and driving (Mercedes adds charging to the last).
  - **The brake stays its own unit in both layouts.** The X540 has a "One-Box" module
    joining booster, master cylinder and ESP, and works out for each stop how much
    the motors can recover, up to 300 kW. A 2026 recall names a separate integrated
    brake unit on the Neue Klasse iX3 (26V-808).
  - **Scale:** Mercedes said in 2022 that the S-Class had more than 80 control units.
- **An index of BMW's G70 function descriptions**, republished by a third party. It
  is titles only, and cut short. It names about 30 units, among them the Basic
  Central Platform (BCP), head unit (HU-H), telematics box (TCB), two automated
  driving cameras (ADCAML, ADCAMM), a driving platform (MPAD), an ultrasonic and
  camera parking unit (UCAP), a radar control unit (RSNECU), the vertical dynamics
  platform (VDP), rear steering (HSR), the integrated brake, the combined charging
  unit (CCU), the roof centre (FZD), and door and seat modules. It also has
  documents on FlexRay, Ethernet, CAN and LIN, so all four are in the car. The G60
  and G70 share one family of software levels (`G070`). The G90 appears to be in it
  too: SIB 12 04 25 covers all three and lists no separate family for the G90. That
  makes the G70 a fair stand-in, not proof.
- **A 2020 analysis of an unnamed BMW**, by a trade writer. FlexRay joins the engine,
  body, brakes, steering, roll bars, rear differential, rear steering and driver
  assistance. Ethernet joins the head unit, telematics and cameras.
- **COVESA's Vehicle Signal Specification**, an open catalog: 646 signals in the
  source files at `8967129`, before repeats per seat, door and wheel. It is generic,
  and gives no message rates. Its licence is MPL-2.0.
- **A published engine-control benchmark.** Its tasks run at periods of 1, 2, 5, 10,
  20, 50, 100, 200 and 1000 ms. These are software tasks, not bus messages.

**Still assumed:** which unit hosts which service, who sits on which bus, every
message rate, the number of services, and nearly all of the W214 beyond its cockpit.
No source for STAR3, the architecture before MB.OS, named the W214. For the central
layout, how services divide between the computers and the zone controllers is
assumed too.

### Structure of both profiles

- **Net nodes, G90:** head unit, driver assistance, parking, vehicle dynamics,
  integrated brake, powertrain, charging and high-voltage energy, central body
  platform (BCP), telematics, and a diagnostic tester that is only there in the
  workshop.
- **Net nodes, W214:** the same roles, except that the cockpit is one computer for
  instruments and infotainment, and the gateway is part of the ignition lock, as on
  the related C-Class. It has a 48 V starter-generator in place of the high-voltage
  nodes.
- **The brake is its own node.** The earlier draft put it under vehicle dynamics. It
  is a separate unit with its own fallback, so it can outlive the dynamics manager.
- **Endpoints behind them:** simulated sensors and actuators on CAN, FlexRay and
  LIN-style links with fixed cycle times. They are not Net nodes; their
  controller bridges them. Doors, seats, roof and radars take their names from the
  G70 index. Signals take their names from COVESA's catalog, by reference, without
  copying its files. Cycle times come from the benchmark's set of periods.
- **A second layout for the G90's functions: central computers.** Four computers, one
  for each domain above, plus four zone controllers and the brake unit. The services,
  policy and scenarios are the same and only the placement changes. This is a
  what-if, not a claim about the G90: it is modelled on the iX5 and X540.
- **Every topology entry says where it came from:** maker, third party, related
  model, or assumed. The test prints how many there are of each.
- **Scale:** about 10 nodes, 100 or more endpoints and 150 or more services,
  generated from one topology file per car.
- **Fast control loops stay inside a controller.** Net carries requests,
  coordination and state between controllers.

### Profiles

- **W214:** a shared cockpit computer (displays, MBUX, third-party apps,
  routines), a mild-hybrid starter-generator, optional AIRMATIC and rear-axle
  steering, 5G, over-the-air updates and a phone key.
- **G90:** a V8 with an e-motor in the gearbox, a high-voltage battery and charging
  unit, M xDrive, Active M Differential, rear steering and single-module
  integrated brakes. The dynamics manager coordinates the driven and steered
  systems, and sends requests to the brake unit.

### Scenarios

1. **Corner exit (G90).** The dynamics manager coordinates all-wheel drive,
   differential, steering and brakes while driver assistance also requests
   braking. Who wins, and how old is the data?
2. **Regenerative braking.** A brake request is split between the e-motor and the
   friction brakes, then the battery refuses charge in the middle of the stop. The
   brake unit makes the split, as in the X540.
3. **Cockpit routine (W214).** A user routine sets seat, light and climate. A
   third-party app on the same computer tries the same, then tries the brakes. The
   computer then resets while driving, as in 26V-281: how long are the instruments
   without data, and does any braking function depend on the cockpit (24V-688)?
4. **Phone key to drive.** The car is asleep, the key arrives, the body wakes, the
   nodes join in waves, and driving is authorized. In one variant a unit the start
   depends on is still asleep, as in SIB 16 01 24, and the start has to fail with a
   named cause.
5. **Parked.** Remote climate over 5G, charging, then an update that restarts nodes
   one at a time. In one variant a roof endpoint never sleeps and the update is
   aborted, as in SIB 61 15 26.
6. **Workshop.** A diagnostic session gets temporary rights, which are revoked
   while it is open. It then tries again: the captured proof resent, a new call on
   the old grant, and both once more after reconnecting and after the provider has
   restarted. All must be refused.
7. **Half-updated car.** Scenario 5 stopped in the middle: some nodes run the new
   version and some the old, for as long as the run is told to (an hour in a soak,
   seconds in the test). BMW versions the whole car as one integration level, so this
   is a car between two levels, which an aborted update can leave behind. It runs in
   two forms:
   - **Service versions:** the same Net build with two contract versions of a
     service.
   - **Net versions:** real 0.50 and 0.51 processes, with the default settings and
     then with `SessionMembership::Anyone`, the documented upgrade path.

### What every scenario reports

- **Data age, for every decision.** Each decision lists its inputs with three
  numbers:
  - **Claimed age**, from the sender's timestamp and the receiver's clock. This is
    what a real car would believe, and it is wrong when clocks disagree.
  - **Bounded age**, which needs no shared clock: the age when sent, plus the round
    trip of the call that fetched it, plus the time held since. Data that is pushed
    has no round trip of its own, so its age is an estimate and is labelled as one.
  - **True age**, from the host's monotonic clock, which all nodes share here and
    real ECUs would not. It is the reference for the other two.
  - The headline is how far the claimed age is from the true one, and whether the
    bound held. Runs repeat with clocks in step and skewed.
- **The winner and the rule.** Every arbitration names the requests it saw, the
  rule that decided, and the policy file's hash.

### Arbitration

- **The policy is a file**, one per car, beside the topology: for each actuator, who
  may request it, their precedence, how long a request stays valid, and what
  happens when none is.
- **The arbiter runs in the controller that owns the actuator**, so it outlives the
  dynamics manager. It is a pure function of its recorded inputs and the policy.
- **Handover is measured on its own.** Driver assistance holds the brakes and the
  dynamics manager preempts it in the middle of the actuation. The handover time
  runs from the arrival of the preempting request to the first setpoint applied for
  the new holder. Any gap with no holder, or stale setpoint from the old one, is
  reported beside it.

### Replay

- **Every run has a seed and writes a tape.** The seed fixes the inputs, load,
  faults, skew and their schedule. The tape records what each arbiter and bridge
  received, in order.
- **Replaying a tape is bit-identical:** the same decisions, winners and ages from
  the recorded inputs. A race seen once can be examined as often as needed.
- **Running a seed again is not.** Net runs on real sockets and threads with random
  keys, so packets interleave differently each time. A seed gives the same
  experiment and a tape gives the same result, and the reports say which one they
  used. A bit-identical live run would need a simulated clock, network and
  random source inside Net, which is out of scope.

### Questions to answer

- **Can subnets separate services that share one computer?** Answered in slice 2: no.
  A node per partition does.
- **Does it matter which layout the car has?** With four computers, most calls stay
  inside one node and a single failure takes out a whole domain. With specialized
  units it is the other way round. Slice 2 compares who can call whom; the
  scenarios compare the rest.
- Do capability grants stay manageable at 150 services, and does a missing option
  fail cleanly?
- Does control traffic hold its latency under camera, app and update load?
- How long from wake to the first good call when everything joins at once?
- How far from the truth does data age get when clocks disagree?
- After the dynamics manager dies in a corner, how long until the car is in a
  defined degraded mode, and who noticed?
- Does a flooding endpoint stay behind its bridge?
- Does a half-updated car keep working, degrade in a defined way, or split?

### Protocol and performance

- **A protocol problem the testbed finds is fixed here**, in the core, with its own
  test and commit. A wire change is allowed, and is wanted where it makes Net faster
  or its code simpler. It keeps the rules for wire changes: headers, bindings and
  shared fixtures move in the same commit.
- **Performance is improved throughout, not at the end.** Each slice leaves a
  benchmark behind. A change is kept when that benchmark shows a gain larger than
  the spread between repeated runs.
- **Known candidates:** packets that fit the path
  ([`PATH_SIZED_PACKETS_PLAN.md`](PATH_SIZED_PACKETS_PLAN.md)), route-hop envelopes made
  by senders (see "What slice 5 found"), and dropping the old announcement format (see
  "What slice 4 found"). Announcing the contract version of protected services was
  looked at and is not planned.

### What slice 1 found

Both cars run from `sdk/examples/vehicle/`, and `sdk/tests/vehicle.rs` checks them.

| | G90 | W214 |
|---|---|---|
| Computers, units | 10, 12 | 12, 14 |
| Endpoints, services | 143, 188 | 150, 202 |
| Evidence: maker, related, assumed | 32, 46, 77 | 71, 9, 84 |
| Calls answered as declared | 316 | 352 |
| Undeclared calls refused | 1,621 | 2,114 |
| Undeclared, let through by a shared computer | 115 | 134 |
| Undeclared, let through by a broad grant | 1,736 | 2,248 |
| Answers that differ from the topology | 0 | 0 |

- **The two known gaps are real and large.** Exact grants hold: every undeclared
  call without the right grant is refused. But a unit can use the rights of any
  other on its computer, and one grant for everything opens every service. In the
  W214 the shared computer is the cockpit, with third-party apps on it. Slice 2 is
  about these two.
- **Fixed: services were not found for 10 s after a start.** A node with more than a
  few services announced the first ones and then waited out the announcement window
  (`186159b52`). Now all are found within about 15 to 40 ms.
- **Changed: a provider verifies a caller's credentials once** (`db267400e`). It is
  step CC1 of [`ORG_CALL_CREDENTIAL_CACHE_PLAN.md`](ORG_CALL_CREDENTIAL_CACHE_PLAN.md),
  which requires an independent review before it merges.
- **Tried and dropped, no measurable gain:** skipping idle streams in the retransmit
  timer, and a shortcut in the revocation store's poison check. The first may still
  matter for a parked car's idle load (slice 4).

G90 on an M1 Max over loopback, built with optimization but without LTO, three runs.
These compare runs and say nothing about a car's hardware:

| | Before | After |
|---|---|---|
| Every service found after a start | 10.0 s | 14 ms |
| Public call, median | 45 us | 45 us |
| Protected call, median | about 320 us | 115 us |
| Protected call, p99.9 | about 1,100 us | about 460 us |
| Whole car, 100 calls at once | not comparable | 48,000 calls/s |

The load figure from before is not comparable: the measurement itself was the limit
until each caller got its own task.

What is left of a protected call's extra cost is mostly one signature by the caller
and its check by the provider. Removing those would change what a call proves, which
that plan rules out, so it needs a decision and not a patch.

### What slice 2 found

A service can now name the subnets it takes calls from (`serve_org_from`,
`e9485dd60`). The provider goes by the subnet that the caller has proven to it, not
by what the caller says. There is no wire change. It covers unary calls.

Every service in both cars uses it, in five layouts:

| | Nodes | As declared | Refused | Let through by a shared computer |
|---|---|---|---|---|
| G90, specialized units | 10 | 316 | 1,621 | 115 |
| G90, central computers | 10 | 363 | 1,355 | 255 |
| G90, central, one node per partition | 16 | 386 | 1,752 | 0 |
| W214, specialized units | 12 | 352 | 2,114 | 134 |
| W214, cockpit partitioned | 14 | 352 | 2,274 | 0 |

No answer differed from the topology. The layouts differ in how many calls cross
between nodes, and so in how many are counted.

- **Closed: the broad grant.** A grant for everything opens nothing from outside a
  service's subnets. In slice 1 it opened all of them.
- **A subnet cannot divide one computer.** Its units share an identity and an
  attachment. Central computers make that worse: 255 such calls and not 115. One
  node per partition closes it, in the W214's cockpit with two more nodes.
- **A shared computer needs a subnet of its own.** Attached where its units' subnets
  meet, it cannot be told apart from what lies in between, and at the root it would
  let everybody in. The topology check refuses that.
- **The check costs nothing measurable**: medians are the same with and without it.
  Attaching all nodes takes 3 to 10 ms.
- **After a reconnect a node was refused until it attached again**, and nothing did
  that for it. Fixed in slice 4.
- **Fixed: relayed announcements slowed discovery down.** Every node relayed every
  announcement to all its peers, so their number grew with the cube of the node
  count. Now each node tells its peers whom it reaches directly (`0x0C07`), and a
  relay leaves out those with a direct link to the origin (`427dd21d2`). Relaying
  stays on everywhere, and two relays always send. This resolves most of issue 121
  in the failure-mode audit.

| M1 Max, loopback | Services found | Packets, start and one round of calls |
|---|---|---|
| 16 nodes, before | about 220 ms | about 100,000 |
| 16 nodes, after | 14 to 20 ms | about 47,000 |
| 16 nodes, no relaying (experiment) | 15 to 19 ms | about 35,000 |
| 10 nodes, before | about 15 ms | about 40,000 |
| 10 nodes, after | 12 to 22 ms | about 29,000 |

**Not covered:** nodes with more than 128 direct links get every copy. An older
version should ignore `0x0C07`, which has not been run; scenario 7 will.

### What slice 3 found

All seven scenarios end as declared on both cars, with clocks up to 50 ms wrong.
The numbers, commands and tapes are in
[`VEHICLE_TESTBED_SCENARIOS.md`](../performance/VEHICLE_TESTBED_SCENARIOS.md).

- **The brakes always have a holder.** A higher unit takes them over in 1 to 5 ms.
  If it dies, the next one holds them after 81 to 88 ms, and if nobody asks they are
  in the declared mode after about 100 ms. That is the 100 ms the policy gives a
  request, so a shorter time is a change of policy and not of Net.
- **Clocks cannot be trusted, and need not be.** By the nodes' own clocks the age of
  data was wrong by up to 95 ms. The bound that needs no common clock always held and
  was at most about 1 ms above the oldest data.
- **Fixed: a node that restarted at once found its own port taken**, for up to 2.25 s
  (`74a924b1f`). Tasks of a new session held the socket past the shutdown.
- **Fixed: a node that shuts down did not say so** (`03c18b576`). Calls to a sleeping
  unit ran into their deadline. They now fail in under 0.1 ms, and one that was
  waiting ends after 4 ms. The message for it was there since 0.51, for expelled
  members only.
- **A node needs a boot counter to come back fast.** With one
  (`sensing_incarnation` or `peer_store`) its peers take it back at once, and a reset
  cockpit is back 51 to 83 ms after it starts. The testbed had none at first, and
  reconnecting took about 2 s.
- **Changed: an acknowledgement shares the datagram of the next packet**
  (`71e391bc4`). A call takes 2.1 datagrams and not 3.6, and 10 calls at once run
  about 22 % faster.
- **A priority for control calls is not justified yet.** A flood of 0.9 to 1.0 GB/s
  adds 0.15 to 0.3 ms to the median of a control read. The tails measured on macOS are
  the machine's. Slice 4 looked again on Linux: the flood did cost control reads up to
  66 ms there, and the cure was a sender that notices its queue, not a priority.
- **A node that dies without a word still costs each caller its patience**, on every
  call. In regenerative braking a split took 24 or 44 ms and not 10.
- **Open: the version of a protected service is not announced.** Between two software
  levels, 61 of 220 calls in the G90 and 118 of 263 in the W214 needed a second try,
  because only a refusal tells a caller the provider's level. If the levels have none in
  common, more than half of the calls have no answer. The plan for it is
  [`ORG_SERVICE_VERSION_ANNOUNCEMENT_PLAN.md`](ORG_SERVICE_VERSION_ANNOUNCEMENT_PLAN.md).

**Not covered:** the aborted update because of an endpoint that never sleeps, of which
only the result, a car between two levels, was run.

### What slice 4 found

Each node is a process of its own, and nine faults end as declared on both cars, on
macOS and on Linux. The numbers are in
[`VEHICLE_TESTBED_SCENARIOS.md`](../performance/VEHICLE_TESTBED_SCENARIOS.md).

- **The car reaches its safe state without Net's help.** The unit that holds the
  brakes is killed, and the next one holds them after 83 to 108 ms. If that one dies
  too, only the driver brakes, after 87 to 99 ms. Net itself suspects nobody by then.
- **A flooding sensor stays behind its bridge.** Of about 37,000 values in 2 s, 401
  go on Net, and no other path loses a call. Without the bridge's limit all of them do,
  and the check fails as it should.
- **Net can notice a death in 0.3 s without false alarms.** With a heartbeat and
  timeout of 100 ms, a node that is busy for 100 ms at a time stays alive to all. At
  50 ms it is declared dead while it still answers. The default takes about 90 s.
- **Upgrades from 0.51 work call by call**, with the released programs. Between 0.50
  and later ones nothing passes unless non-members are accepted, and then calls over
  about 8 KB do not. Some of those fail as a bare timeout and do not say why.

**Fixed in Net.** Most of these showed only on Linux, whose socket buffers are 20 times
smaller than those of macOS, so a start loses packets there:

- **A lost announcement stayed lost**, for up to 150 s (`807715fdd`). About one start
  in ten left a node without some service. Now 90 starts of 90 find everything.
- **Asking for a service too early locked the caller out for 30 s** (`4fd0bcb19`). It
  hit callers of a node that restarts: 2 of about 120 restarts of the W214's
  cockpit. Now none of 100.
- **A clock 20 ms ahead had every protected call refused** (`c4f3fa80a`), with the default
  settings. Clocks may now be up to 15 s apart. A tolerance set at adoption still adds
  to that, up to 5 minutes.
- **A node attaches to its subnet again by itself** (`1af01a3ee`, `98cb1127a`).
- **A flood filled the queue ahead of small calls** (`bbc3d4898`, `8796bb6ab`). On Linux
  the p99 of a control read beside it went from 48 to 66 ms down to 12 ms.

**A dead clock battery still stops a node.** At 56 years behind, its own certificate is
not valid yet and it does not start. That is the right answer for Net. A car needs a
time source before it turns the node on.

**Open: a start sends about 9,000 packets, and about half carry announcements**, in the
old whole-set format as well as in parts. On Linux 3 to 16 % of a start's packets are
lost, and are repaired. Removing the old format is planned already, as slice 10 of
[`CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md`](CAPABILITY_ANNOUNCEMENT_FRAGMENTATION_DESIGN.md),
for the next breaking release. The testbed is a reason not to put it off.

A lost handshake packet delayed a restart by about 180 ms. Slice 5 brought that down to
about 50 ms.

**Not covered:** the idle load of a parked car.

### What slice 5 found

Each node has a network namespace of its own and one cable to the switch of its domain.
Only the gateway has one to each. `sdk/examples/vehicle/linux.sh` runs it in Docker. The
call matrix, the seven scenarios and the eleven faults end as declared on both cars, on
clean cables and on ones of 100 Mbit/s that lose one packet in 200 (the faults also
with a quarter of a processor core for each node). The numbers are in
[`VEHICLE_TESTBED_SCENARIOS.md`](../performance/VEHICLE_TESTBED_SCENARIOS.md#a-network-for-each-domain).

On clean cables, on an M1 Max and in Docker's virtual machine:

| | G90 | W214 |
|---|---|---|
| Call matrix: wrong answers | 0 | 0 |
| Public call, median / p99 | 91 / 158 us | 105 / 180 us |
| Protected by a grant and a subnet | 166 / 250 us | 201 / 295 us |
| The same through the gateway | 198 / 309 us | 200 / 297 us |
| Whole car, 100 calls at once | 56,600 calls/s | 48,900 calls/s |
| Control reads beside cameras and an update | 0.6 / 2.1 ms | 0.5 / 2.2 ms |
| Pictures that arrive whole beside the update | 918 of 918 | 918 of 918 |
| A node starts again and finds everything, median / worst | 47 / 53 ms | 44 / 55 ms |
| Next unit holds the brakes | 102 ms | 83 ms |
| Nobody asks: declared mode | 96 ms | 98 ms |
| The gateway starts again: calls cross it after | 58 ms | 43 ms |
| Death known with a heartbeat of 100 ms | 296 ms | 286 ms |

The last five rows are from the final code (`0e9dc20d9`), the others from `d5f561f41`.

**Fixed in Net.** Until this slice every node had a direct path to every other, so nothing
had tested a peer that is only reachable through a relay:

- **Announcements, streams and heartbeats did not all reach a peer behind a relay**
  (`8c4290476`, `a3c914df0`, `9a8e2d02e`). Repairs and stream packets were dropped by the
  relay, and an idle peer behind it was declared dead.
- **The gateway lost 6 % of its packets beside cameras and an update** (`f738ed6a3`). A
  node with the right to do so now has the receive buffer it asks for. The p99 of
  a control read went from 12.2 to 2.4 ms, and all pictures arrive.
- **One lost packet while joining cost up to seconds** (`7b34e1c42`). A restart with one
  packet in 200 lost takes 107 ms in the median where it took 291.
- **Discovery did not allow for the clocks that admission allows for** (`48f32fbda`). With
  a clock 250 s off and a tolerance of 300 s, one lost packet hid a service for good:
  7 of 22 restarts never found everything. Now 160 of 160 do.

**Open: a cable that loses packets stops large transfers on Linux.** A full packet of Net
is 8 KB, which is six fragments on Ethernet. Linux keeps the rest of a broken one for
30 s in 4 MiB, and once some 360 are in there it drops every larger datagram to that
host. In the testbed that takes less than a second at a loss of 0.5 %. The update's streams
then fail, and small calls go on. With packets that fit the cable the same update runs at
its full 117 MB/s with 2 % lost. A setting of the kernel helps
([`TRANSFER.md`](../../../net/crates/net/docs/cli/TRANSFER.md)); the fix is
[`PATH_SIZED_PACKETS_PLAN.md`](PATH_SIZED_PACKETS_PLAN.md), whose first two phases are
built. The testbed uses them with `VEHICLE_DATAGRAM=1232`.

**Not done: a gateway with subnet credentials.** The gateway here is a plain relay, and
the testbed says so when it runs. A credentialed one forwards only route-hop envelopes,
which no sender makes and no endpoint takes, handshakes included. So a node behind the
gateway can reach any node beyond it, and what stops it is the provider's own check of
the caller's subnet. Subnet boundaries hold for calls, not for packets.

**Found by a review of the branch, and fixed.** It named fifteen points:

- **Leaving a subnet, and going to another, did not always end the old attachment**
  (`b375d5fda`). A presentation under way could bring the node back in.
- **A revocation locked out members it was not about** (`b6b9ff37c`). A floor for one
  scope drops everybody's attachment under the authority, and nobody told them. They
  are told now, and are back on the same session.
- **Smaller ones about subnets:** a verifier that is full said it knew no authority
  (`c48520a22`), waiting to be inside ended with a spent challenge (`2d5c5535c`), and
  calls to browsers waited for nothing (`8bd5632bd`) or could not be cancelled while
  they waited (`7e5ab0053`).
- **Loss recovery could pause for a second** after one slow look at the streams
  (`d9ac68bf1`), and an announce interval of `Duration::MAX` panicked (`9857d0490`).
- **Slow start ended while next to nothing was sent** (`5c517df72`). Confirmed, and on
  loopback it costs nothing that can be measured.
- **Asking for channels that are not there had no limit** (`c081939d9`). It has one of
  its own now, which slows the asker down and does not lock it out.
- **The testbed:** a comment (`fe923b97d`), and options about cables that were ignored
  without `--cables` (`258b13300`).

Two needed no fix. The library's tests compile since `dd19ce00a`, and a test already runs
the faults with separate domains (`f56482221` makes sure that the gateway's fault is not
skipped there).

**Not covered:** delays below 2 ms, because the kernel of Docker Desktop has no timer for
them, and the idle load of a parked car.

### Alternatives considered

- **One node per function, 12 in all.** The first draft. Rejected: it hides the
  shared-computer problem and has no cross-domain coordination.
- **Every ECU as a Net node.** Rejected: small controllers sit on CAN or LIN, and
  the microcontroller leaf has no subnet support
  ([`ESP32_LEAF_PROFILE_PLAN.md`](ESP32_LEAF_PROFILE_PLAN.md), E11).

### Decisions to make

1. **Which profile first?** Decided: the G90, because its cross-domain coordination
   is the harder test.
2. **What hardware and worst-case latency is slice 3 judged against?** The hardware
   is decided: a 16" MacBook Pro with an M1 Max. No worst case is set, so the limits
   in the scenarios are the testbed's own: the policy's times plus 20 ms for the host.
3. **Can we get service information for a real car?** A public search is done and
   leaves the gaps listed above. BMW's and Mercedes' paid workshop portals, or a
   module scan of a real G90 or W214, would close most of them. Neither blocks
   slice 1, because the topology is data.
4. **When does the central-computer layout come in?** Decided: in slice 2. It is
   where one node hosting many trust levels is tested, and this layout is that
   case at its most extreme. The format in slice 1 has to be able to express it.

## The slices

1. **Topology and call matrix.** The topology and policy formats, both profiles, the
   bridged endpoints, and the seed and tape, in `sdk/examples/vehicle/` with
   `sdk/tests/vehicle.rs`, following `agent_swarm`. All nodes run in one process over
   loopback UDP.
   - **Proof:** a test tries every caller and service pair and fails on any result
     that differs from the topology file. Known gaps are listed there as today's
     behaviour, so closing one also fails the test until the list is updated.
     Replaying a tape twice gives identical bytes.
   - **Stop here for review.**
2. **The caller's subnet.** A provider policy that also checks
   `subnet_context_for`, and one shared node against one node per partition. The
   central-computer layout is added here.
   - **Proof:** the same matrix with the policy on. A node that lies about its tags,
     a member with no subnet admission and a grant that is too broad are each
     refused, and each is admitted with the policy off. Both layouts give the same
     answer for every caller and service pair, or the difference is listed.
3. **Scenarios 1 to 6, and 7 with service versions.** p50, p99, p99.9 and maximum
   for each call path, idle and under load, with public and protected calls
   reported separately. Data age is reported with the testbed's own timestamps
   skewed per node.
   - **Proof:** each scenario asserts its outcome and its winner. For fetched data
     the bounded age is never below the true age. In scenario 6 every retry is
     refused and the handler does not run. The numbers are recorded in
     `docs/internal/performance/` with the command, seed and tape that produced them.
4. **Faults.** One process per node: kill, restart, cut a link, skew Net's own
   clock, and revoke during a call. Five faults have their own report:
   - **Time to a safe state.** Kill the dynamics manager in the corner exit. Report
     who noticed, by which signal, the fallback taken, and the time from the kill to
     the degraded mode that the policy file defines. Net marks a silent peer failed
     only after about 90 s by default, so the actuator's controller has to notice
     by the age of its last valid request. Then kill the brake node instead. Its
     degraded mode is the documented one: mechanical braking only, parking brake
     applied, no ABS or stability control.
   - **A flooding endpoint.** One simulated CAN sensor sends as fast as it can.
     Report what the bridge dropped, what reached Net, and every other path's
     latency against the same seed without the flood.
   - **A cockpit reset.** Restart the cockpit process while driving. Report how long
     the instruments had no data, and which calls elsewhere failed because of it.
   - **A false alarm under load.** Overload one node's processor, as in 25V-129, and
     report whether anything declares it failed while it is still answering, and
     what is switched off as a result.
   - **A half-updated car** with real 0.50 and 0.51 processes (scenario 7).
   - **Proof:** each fault reports the time to detect it and the time to the first
     good call, and no call outlives its deadline. A killed manager always ends in
     the declared degraded mode. The flood's traffic on Net stays within the rate
     declared for that endpoint, and a run with the bridge's limit removed fails
     that check. The mixed car matches the outcomes declared for it, call by call.
5. **A realistic network.** Docker, with one network per domain joined at the
   gateway, CPU limits, delay and loss.
   - **Proof:** nodes in different domains have no direct path, and the matrix and
     scenarios give the same outcomes as in slices 1 to 3.

## Risks

- **The assumed topology is wrong.** It lives in data files, so a correction changes
  no code. Much of the G90 is inferred from the G60 and G70, and the W214 is thinner
  still.
- **Laptop numbers are mistaken for vehicle numbers.** They only compare runs. Every
  report names the machine.
- **150 services make the test slow or flaky.** The test uses a small cut of the
  profile; the example runs the full one.
- **Skewing Net's clock may not work everywhere.** It needs `libfaketime` or
  similar around a process. Where that fails, the skew runs only in slice 5's Linux
  containers, and slice 4 says it was skipped.
- **Measuring changes the timing.** The tape is written off the call path, and one
  run without it shows what it costs.
- **Slice 5 does not use a credentialed gateway** (see "What slice 5 found"). Until
  senders can make route-hop envelopes it uses a plain relay, and says so in its output.

## Not in scope

- Real CAN, FlexRay, LIN or SOME/IP stacks, and real actuators.
- Hard real-time control, and evidence for safety certification. "Safe state" and
  "degraded mode" are used here as engineering terms; the times are measurements on
  a test machine, not a safety claim.
- A bit-identical live run of Net itself (see "Replay").
- Traffic between vehicles, which `tests/subnet_auth_e2e.rs` already models.

## Sources

- [Mercedes-Benz E-Class (W214) press kit](https://media.mercedes-benz.ch/download/cdb90c9e-ecf5-4101-bb8a-fb0aec411d30/230425-pi-en-mercedes-benze-klasse.pdf)
- [BMW M5 (G90) press release](https://www.press.bmwgroup.com/usa/article/detail/T0443395EN_US/the-all-new-2025-bmw-m5?language=en_US)
- NHTSA filings, BMW: [24V-739](https://static.nhtsa.gov/odi/rcl/2024/RCRIT-24V739-5275.pdf),
  [24V-104](https://static.nhtsa.gov/odi/rcl/2024/RCRIT-24V104-5064.pdf),
  [SIB 12 04 25](https://static.nhtsa.gov/odi/tsbs/2025/MC-11017273-0001.pdf),
  [SIB 61 15 26](https://static.nhtsa.gov/odi/tsbs/2026/MC-11036455-0001.pdf),
  [SIB 16 01 24](https://static.nhtsa.gov/odi/tsbs/2025/MC-11025670-0001.pdf),
  [G09 charging unit](https://static.nhtsa.gov/odi/tsbs/2023/MC-10235193-9999.pdf),
  [iX3 brake unit, 26V-808](https://static.nhtsa.gov/odi/rcl/2026/RCLRPT-26V808-0784.pdf)
- NHTSA filings, Mercedes-Benz:
  [26V-281](https://static.nhtsa.gov/odi/rcl/2026/RCLRPT-26V281-1694.pdf),
  [24V-688](https://static.nhtsa.gov/odi/rcl/2024/RCMN-24V688-8818.pdf),
  [bus kept awake, 206 and 254](https://static.nhtsa.gov/odi/tsbs/2023/MC-10241510-0001.pdf),
  [ignition lock, 206, 223 and 254](https://static.nhtsa.gov/odi/tsbs/2024/MC-10252710-0001.pdf),
  [starter-alternator, 25V-129](https://static.nhtsa.gov/odi/rcl/2025/RCMN-25V129-7138.pdf)
- BMW press: [X5 and iX5 (G65)](https://newsroom.bmwgroup.com/americas/the-new-bmw-x5-and-ix5),
  [four superbrains](https://www.press.bmwgroup.com/global/article/detail/T0448372EN)
- Mercedes-Benz press: [S-Class facelift (W223)](https://media.mbusa.com/download-media/7434),
  [electric GLC (X540)](https://media.mbusa.com/download-media/8653),
  [MB.OS domains](https://group.mercedes-benz.com/technology/digitalisation/operating-system/mb-os.html)
- [Index of G70 function descriptions](https://www.sohu.com/a/773529510_121124478)
  (Chinese, third party)
- [Analysis of BMW's architecture, 2020](https://www.sohu.com/a/402394635_391994)
  (Chinese, trade writer)
- [COVESA Vehicle Signal Specification](https://github.com/COVESA/vehicle_signal_specification)
- [Communication Centric Design in Complex Automotive Embedded Systems, ECRTS 2017](https://drops.dagstuhl.de/entities/document/10.4230/LIPIcs.ECRTS.2017.10)
