# Vehicle testbed: W214 and G90 profiles on Net

## Status

**Planned** (2026-12-28). No target release. Nothing is built yet.

**Goal:** one organization, one vehicle, built like a modern car: a few powerful
computers that host many services, smaller controllers behind them, and functions
that cut across domains. The testbed shows what subnet boundaries stop, how fast
nRPC calls are under load, and what happens when parts fail.

The two profiles are the Mercedes-Benz W214 (E-Class) and the BMW G90 (M5).

## The gap

Read at `c5abfec4c`. Paths are under `net/crates/net/`. Nothing here was run.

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

## The design

### What a modern car changes

- **One computer hosts many services.** Mercedes says the W214 moves the computing
  of previously separate domains onto a single processor. One node must therefore
  host services with different trust levels.
- **Functions cut across domains.** BMW says the M5's all-wheel drive, rear
  differential and steering are networked with one central transverse dynamics
  manager. Several requesters compete for the same actuators.
- **The car is not always on, and no two are the same.** It has options, sleep and
  wake, charging, updates and workshop modes.

### Structure of both profiles

- **Net nodes:** cockpit computer, driver assistance, vehicle dynamics,
  powertrain and energy, body and access, telematics, central gateway,
  diagnostics.
- **Endpoints behind them:** simulated sensors and actuators on CAN, FlexRay and
  LIN-style links with fixed cycle times. They are not Net nodes; their
  controller bridges them.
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
  integrated brakes, all under one dynamics manager.

**Public sources give features, not wiring.** No bus diagram was found for either
car. Node placement, cycle times and counts are assumptions, and the topology
files mark them as such.

### Scenarios

1. **Corner exit (G90).** The dynamics manager coordinates all-wheel drive,
   differential, steering and brakes while driver assistance also requests
   braking. Who wins, and how old is the data?
2. **Regenerative braking.** A brake request is split between the e-motor and the
   friction brakes, then the battery refuses charge in the middle of the stop.
3. **Cockpit routine (W214).** A user routine sets seat, light and climate. A
   third-party app on the same computer tries the same, then tries the brakes.
4. **Phone key to drive.** The car is asleep, the key arrives, the body wakes, the
   nodes join in waves, and driving is authorized.
5. **Parked.** Remote climate over 5G, charging, then an update that restarts nodes
   one at a time.
6. **Workshop.** A diagnostic session gets temporary rights, which are revoked
   while it is open.

### Questions to answer

- **Can subnets separate services that share one computer?** Probably not: a node
  has one active attachment at a verifier. Slice 2 compares one shared node with
  one node per partition.
- Do capability grants stay manageable at 150 services, and does a missing option
  fail cleanly?
- Does control traffic hold its latency under camera, app and update load?
- How long from wake to the first good call when everything joins at once?

### Alternatives considered

- **One node per function, 12 in all.** The first draft. Rejected: it hides the
  shared-computer problem and has no cross-domain coordination.
- **Every ECU as a Net node.** Rejected: small controllers sit on CAN or LIN, and
  the microcontroller leaf has no subnet support
  ([`ESP32_LEAF_PROFILE_PLAN.md`](ESP32_LEAF_PROFILE_PLAN.md), E11).

### Decisions to make

1. **Which profile first?** Recommendation: the G90, because its cross-domain
   coordination is the harder test.
2. **What hardware and worst-case latency is slice 3 judged against?** Open. Until
   it is set, slice 3 reports numbers without a pass or fail.
3. **Real ECU lists, wiring diagrams or service catalogs?** If any are available,
   they replace the assumptions in the topology files.

## The slices

1. **Topology and call matrix.** The topology format, both profiles and the bridged
   endpoints, in `sdk/examples/vehicle/` with `sdk/tests/vehicle.rs`, following
   `agent_swarm`. All nodes run in one process over loopback UDP.
   - **Proof:** a test tries every caller and service pair and fails on any result
     that differs from the topology file. Known gaps are listed there as today's
     behaviour, so closing one also fails the test until the list is updated.
   - **Stop here for review.**
2. **The caller's subnet.** A provider policy that also checks
   `subnet_context_for`, and one shared node against one node per partition.
   - **Proof:** the same matrix with the policy on. A node that lies about its tags,
     a member with no subnet admission and a grant that is too broad are each
     refused, and each is admitted with the policy off.
3. **The six scenarios.** p50, p99, p99.9 and maximum for each call path, idle and
   under load, with public and protected calls reported separately.
   - **Proof:** each scenario asserts its outcome, and the numbers are recorded in
     `docs/internal/performance/` with the command that produced them.
4. **Faults.** One process per node: kill, restart, cut a link, skew a clock, and
   revoke during a call.
   - **Proof:** each fault reports the time to detect it and the time to the first
     good call, and no call outlives its deadline.
5. **A realistic network.** Docker, with one network per domain joined at the
   gateway, CPU limits, delay and loss.
   - **Proof:** nodes in different domains have no direct path, and the matrix and
     scenarios give the same outcomes as in slices 1 to 3.

## Risks

- **The assumed topology is wrong.** It lives in data files, so a correction changes
  no code.
- **Laptop numbers are mistaken for vehicle numbers.** They only compare runs. Every
  report names the machine.
- **150 services make the test slow or flaky.** The test uses a small cut of the
  profile; the example runs the full one.
- **Slice 5 cannot use a credentialed gateway** (see "The gap"). It uses a plain
  relay, and says so in its output.

## Not in scope

- Core changes. If slice 2 shows that providers need a built-in check of the
  caller's subnet, or slice 5 that senders need route-hop envelopes, each gets its
  own plan.
- Real CAN, FlexRay, LIN or SOME/IP stacks, and real actuators.
- Hard real-time control, and evidence for safety certification.
- Traffic between vehicles, which `tests/subnet_auth_e2e.rs` already models.

## Sources

- [Mercedes-Benz E-Class (W214) press kit](https://media.mercedes-benz.ch/download/cdb90c9e-ecf5-4101-bb8a-fb0aec411d30/230425-pi-en-mercedes-benze-klasse.pdf)
- [BMW M5 (G90) press release](https://www.press.bmwgroup.com/usa/article/detail/T0443395EN_US/the-all-new-2025-bmw-m5?language=en_US)
