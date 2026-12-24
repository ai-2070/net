#!/usr/bin/env python3
# SPDX-License-Identifier: MIT OR Apache-2.0
"""A virtual-time model of GPU federation, for comparing routing policies.

The live demo (`../main.rs`) needs 40 s per seed and its tail is noisy. This
runs a seed in milliseconds, so a policy can be judged over hundreds. Use it to
find what is worth trying, then confirm the winner live.

    model.py latency  [--workload chat|single] [--uniform] [--seeds N]
    model.py capacity [--workload chat|single] [--uniform] [--slo MS]

What it copies, and from where. Change them together:
  * the sites and the single-request load: `../main.rs`
  * the site's FIFO scheduler: `Scheduler` in `../federation.rs`
  * when a readiness change is delivered: `DeliveredReadiness::is_edge_after`
    and `ESTIMATE_EDGE` in `src/adapter/net/behavior/sensing/delivery.rs`
  * near-ties: `OrgSensedProjection::viable_for_call`
  * what the shipped ingress charges, and when it stays: `Ingress::client` in
    `../federation.rs`, `OrgClient::insisting`
  * the unsensed spread: `p2c_spread_choice` in `sdk/src/org/call.rs`

What it simplifies:
  * A site knows how long each request will take, so its estimates are right
    when it makes them. Real ones guess the length of an answer.
  * Prompt processing holds a slot and shares nothing with other requests.
    Real servers batch.
  * A cache holds whole conversations and evicts the least recently used.
  * The central and regional baselines know every site's size and speed, which
    Net does not use.
"""

import argparse
import heapq
import itertools
import random
from collections import OrderedDict
from dataclasses import dataclass, field, replace
from multiprocessing import Pool
from statistics import mean

EDGE = 0.050  # ESTIMATE_EDGE, and the attestation cadence floor
SAMPLE = 2.0  # the sample interval an estimate that hardly moved waits for
START_BOUND = 2.0  # a longer wait than this reads as not ready
NEAR_TIE = 0.050  # SENSED_NEAR_TIE
HOP = 0.002  # delivery inside a region
BACKOFF, ATTEMPTS = 0.050, 5
WORTH_INSISTING = 0.5  # seconds of reading


@dataclass(frozen=True)
class Site:
    name: str
    region: int
    slots: int
    tokens_per_sec: int
    models: str  # "s"mall, "l"arge
    cold_load: float = 0.0  # seconds to load the large model

    @property
    def prompt_speed(self):
        """Prompt tokens per second. Reading is far faster than writing."""
        return 25 * self.tokens_per_sec

    @property
    def cache_tokens(self):
        """Conversations held besides the running ones, in tokens."""
        return 25_000 * self.slots


UNEVEN = [
    Site("us-a", 0, 8, 200, "sl"),
    Site("us-b", 0, 4, 120, "s"),
    Site("us-c", 0, 2, 60, "s"),
    Site("eu-a", 1, 6, 200, "sl"),
    Site("eu-b", 1, 4, 120, "sl", 3.0),
    Site("eu-c", 1, 3, 60, "s"),
]
UNIFORM = [Site(f"{'us' if i < 3 else 'eu'}-{i}", i // 3, 5, 135, "sl") for i in range(6)]


@dataclass
class Request:
    at: float
    region: int
    model: str
    answer: int
    prompt: int = 0  # tokens, the conversation so far included
    conversation: int = -1  # -1: none
    think: float = 0.0
    turns_left: int = 0
    busy: int = 0
    seen: int = 0  # prompt tokens the last turn left in a cache


def single_load(rng, seconds, scale):
    """Unrelated requests with a flat 20 ms prompt, as in `main.rs`."""
    t, out = 0.0, []
    while True:
        burst = seconds / 3 <= t < 2 * seconds / 3
        t += rng.expovariate(scale * (45 if burst else 25))
        if t >= seconds:
            return out
        out.append(
            Request(t, int(rng.randrange(3) == 0), "sl"[rng.randrange(4) == 0], rng.randint(32, 128))
        )


def chat_load(rng, seconds, scale):
    """Conversations: three chats to one agent session. A chat starts short and
    waits for its reader. An agent starts with a long context and answers at
    once. Every turn repeats all that came before."""
    t, out = 0.0, []
    for conversation in itertools.count():
        t += rng.expovariate(scale * 3.0)
        if t >= seconds:
            return out
        agent = rng.random() < 0.25
        prompt = rng.randint(6_000, 24_000) if agent else rng.randint(200, 2_000)
        out.append(
            Request(
                t,
                int(rng.randrange(3) == 0),
                "sl"[rng.randrange(4) == 0],
                rng.randint(32, 128),
                prompt,
                conversation,
                0.5 if agent else 4.0,
                rng.randint(5, 14) if agent else rng.randint(2, 8),
            )
        )


class Cluster:
    """One site at run time: FIFO over fixed slots, plus a prompt cache."""

    def __init__(self, spec):
        self.spec = spec
        self.free = [0.0] * spec.slots
        self.waiting = []
        self.ready = {m: 0.0 for m in spec.models}
        self.cold = {"l": spec.cold_load} if spec.cold_load else {}
        self.cache = OrderedDict()  # conversation -> tokens

    def plan(self, model, now):
        """`(start, slot)` of a request admitted now; None when full."""
        self.waiting = [start for start in self.waiting if start > now]
        ready = now + self.cold[model] if model in self.cold else self.ready[model]
        slot = min(range(len(self.free)), key=self.free.__getitem__)
        start = max(self.free[slot], ready, now)
        if start > now and len(self.waiting) >= self.spec.slots:
            return None
        return start, slot

    def wait(self, model, now):
        planned = self.plan(model, now)
        return None if planned is None else planned[0] - now

    def prompt_time(self, request):
        if request.conversation < 0:
            return 0.020
        cached = min(self.cache.get(request.conversation, 0), request.prompt)
        return 0.010 + (request.prompt - cached) / self.spec.prompt_speed

    def admit(self, request, now):
        """`(first token, end)`, or None when full."""
        planned = self.plan(request.model, now)
        if planned is None:
            return None
        start, slot = planned
        first = start + self.prompt_time(request)
        end = self.free[slot] = first + request.answer / self.spec.tokens_per_sec
        if request.model in self.cold:
            self.ready[request.model] = now + self.cold.pop(request.model)
        if start > now:
            self.waiting.append(start)
        if request.conversation >= 0:
            self.cache.pop(request.conversation, None)
            self.cache[request.conversation] = request.prompt + request.answer
            while sum(self.cache.values()) > self.spec.cache_tokens and len(self.cache) > 1:
                self.cache.popitem(last=False)
        return first, end


@dataclass(frozen=True)
class Policy:
    name: str
    kind: str  # net, spread, near, weighted, polled, perfect
    prefer: float = 0.0  # head start of the last site, as a share of the prompt's cost
    pin: bool = False  # always the last site
    poll: float = 0.0
    central: bool = False
    speed: float = 3_000.0  # the prompt speed an ingress assumes
    places: bool = False  # a new conversation: the idle site that reads it first
    shipped: bool = False  # `Ingress::client` in `../federation.rs`


@dataclass
class Result:
    first_token: list = field(default_factory=list)
    unanswered: int = 0
    busy: int = 0
    prompt: int = 0
    reused: int = 0
    updates: int = 0


class Run:
    def __init__(self, sites, load, policy, apart, seed):
        self.rng = random.Random(seed * 7 + 1)
        sites = sites[:]
        self.rng.shuffle(sites)  # call order is by random entity id
        self.sites = [Cluster(site) for site in sites]
        self.policy, self.apart = policy, apart
        self.sensing = policy.kind == "net"
        self.open = [[0] * len(sites) for _ in range(2)]
        self.last = {}  # (ingress, conversation) -> site
        self.result = Result()
        self.queue, self.count = [], itertools.count()
        for request in load:
            self.push(request.at, self.place, request)
        # What each ingress was last told: (ready, wait), and when.
        self.view, self.told, self.held, self.emitted, self.due = {}, {}, {}, {}, set()
        if self.sensing:
            for i, site in enumerate(self.sites):
                for model in site.spec.models:
                    answer = self.answer(i, model, 0.0)
                    for ingress in range(2):
                        self.view[ingress, i, model] = answer
                        self.told[ingress, i, model] = (answer, -self.rng.random() * SAMPLE)
                    self.push(self.rng.random() * SAMPLE, self.beat, i, model)
        self.snapshot, self.sent = {}, [0.0] * len(sites)
        if policy.poll:
            self.poll(0.0)
        self.end = 1e9
        if load:
            self.end = max(r.at for r in load) + 90

    def push(self, at, action, *args):
        heapq.heappush(self.queue, (at, next(self.count), action, args))

    def run(self):
        live = True
        while self.queue and live:
            at, _, action, args = heapq.heappop(self.queue)
            action(at, *args)
            live = at < self.end and self.pending()
        return self.result

    def pending(self):
        # Beats and polls go on for ever; stop when only they are left.
        self.result_checks = getattr(self, "result_checks", 0) + 1
        if self.result_checks % 256:
            return True
        return any(a.__name__ not in ("beat", "poll", "emit") for _, _, a, _ in self.queue)

    def one_way(self, ingress, i):
        return self.apart / 2 if self.sites[i].spec.region != ingress else 0.0

    # --- readiness -------------------------------------------------------

    def answer(self, i, model, now):
        wait = self.sites[i].wait(model, now)
        return (False, 0.0) if wait is None or wait > START_BOUND else (True, wait)

    def beat(self, now, i, model):
        self.push(now + SAMPLE, self.beat, i, model)
        self.changed(now, i)

    def changed(self, now, i):
        if not self.sensing:
            return
        for model in self.sites[i].spec.models:
            if (i, model) not in self.due:
                self.due.add((i, model))
                at = max(now, self.emitted.get((i, model), -9.0) + EDGE)
                self.push(at, self.emit, i, model)

    def emit(self, now, i, model):
        self.due.discard((i, model))
        self.emitted[i, model] = now
        self.result.updates += 1
        answer = self.answer(i, model, now)
        for ingress in range(2):
            self.push(now + HOP + self.one_way(ingress, i), self.hear, (ingress, i, model), answer)

    def hear(self, now, key, answer):
        told, at = self.told[key]
        if answer[0] != told[0] or abs(answer[1] - told[1]) >= EDGE or now - at >= SAMPLE:
            self.told[key] = (answer, now)
            self.view[key] = answer

    # --- choosing a site -------------------------------------------------

    def choose(self, now, request, ingress):
        policy, spec = self.policy, lambda i: self.sites[i].spec
        able = [i for i in range(len(self.sites)) if request.model in spec(i).models]
        calls = self.open[ingress]
        busy_share = lambda i: (calls[i] / spec(i).slots, i)
        last = self.last.get((ingress, request.conversation))
        if policy.pin and last in able:
            return last
        if policy.kind == "perfect":
            def first_token(i):
                trip = self.one_way(ingress, i)
                planned = self.sites[i].plan(request.model, now + trip)
                if planned is None:
                    return (9e9, i)
                return (planned[0] + trip + self.sites[i].prompt_time(request), i)
            return min(able, key=first_token)
        if policy.kind == "near":
            return min((i for i in able if spec(i).region == request.region), key=busy_share)
        if policy.kind == "weighted":
            return self.rng.choices(able, [spec(i).slots * spec(i).tokens_per_sec for i in able])[0]
        if policy.kind == "polled":
            def cost(i):
                return self.snapshot[i, request.model] + self.sent[i] + 2 * self.one_way(ingress, i)
            best = min(map(cost, able))
            i = min((i for i in able if cost(i) <= best + NEAR_TIE), key=busy_share)
            self.sent[i] += (0.02 + 80 / spec(i).tokens_per_sec) / spec(i).slots
            return i
        if policy.kind == "spread":
            return self.spread(able, calls)
        ready = [i for i in able if self.view[ingress, i, request.model][0]]
        told = lambda i: self.view[ingress, i, request.model][1]
        if policy.shipped and last in able and last not in ready:
            idle = any(told(i) == 0 for i in ready)
            if not idle and request.prompt / policy.speed >= WORTH_INSISTING:
                return last
        if not ready:
            return able[0]
        if policy.shipped and request.prompt:
            # Reading time at an idle site, the slowest one's at a busy site,
            # nothing at the site that has the conversation.
            reading = {i: request.prompt / spec(i).prompt_speed for i in able}
            slowest = max(reading.values())

            def cost(i):
                read = 0.0 if i == last else reading[i] if told(i) == 0 else slowest
                return told(i) + 2 * self.one_way(ingress, i) + read

            best = min(map(cost, ready))
            near = [i for i in ready if cost(i) <= best + NEAR_TIE]
            return min(near, key=lambda i: (calls[i], cost(i), i))
        if policy.places and last is None and request.prompt:
            idle = [i for i in ready if self.view[ingress, i, request.model][1] == 0]
            if idle:
                def read(i):
                    return 2 * self.one_way(ingress, i) + request.prompt / spec(i).prompt_speed
                return min(idle, key=lambda i: (read(i), i))
        # The head start: what reading the known part of the prompt again costs.
        head_start = policy.prefer * request.seen / policy.speed

        def cost(i):
            wait = self.view[ingress, i, request.model][1]
            return wait + 2 * self.one_way(ingress, i) - (head_start if i == last else 0.0)

        best = min(map(cost, ready))
        near = [i for i in ready if cost(i) <= best + NEAR_TIE]
        return min(near, key=lambda i: (calls[i], cost(i), i))

    def spread(self, able, calls):
        if len({calls[i] for i in able}) == 1:
            return able[0]
        low, high = sorted(self.rng.sample(range(len(able)), 2))
        return able[high] if calls[able[high]] < calls[able[low]] else able[low]

    def poll(self, now):
        for i, site in enumerate(self.sites):
            self.sent[i] = 0.0
            for model in site.spec.models:
                wait = site.wait(model, now)
                self.snapshot[i, model] = 9.0 if wait is None else wait
        self.push(now + self.policy.poll, self.poll)

    # --- a request's way -------------------------------------------------

    def place(self, now, request):
        ingress = 0 if self.policy.central else request.region
        detour = self.apart / 2 if ingress != request.region else 0.0
        self.push(now + detour, self.route, request, ingress, detour)

    def route(self, now, request, ingress, detour):
        i = self.choose(now, request, ingress)
        self.open[ingress][i] += 1
        self.push(now + self.one_way(ingress, i), self.land, request, ingress, i, detour)

    def land(self, now, request, ingress, i, detour):
        site, back = self.sites[i], self.one_way(ingress, i)
        reused = min(site.cache.get(request.conversation, 0), request.prompt)
        times = site.admit(request, now)
        if times is None:
            self.result.busy += 1
            request.busy += 1
            self.push(now + back, self.close, ingress, i)
            if request.busy < ATTEMPTS:
                self.push(now + back + BACKOFF, self.route, request, ingress, detour)
            else:
                self.result.unanswered += 1
            return
        first, end = times
        self.result.first_token.append(first + HOP + back + detour - request.at)
        self.result.prompt += request.prompt
        self.result.reused += reused
        self.changed(now, i)
        self.push(first, lambda t: self.changed(t, i))
        self.push(end, lambda t: self.changed(t, i))
        self.push(end + back, self.close, ingress, i)
        if request.conversation >= 0:
            self.last[ingress, request.conversation] = i
            if request.turns_left:
                done = end + back + detour
                at = done + self.rng.expovariate(1 / request.think)
                context = request.prompt + request.answer
                follow_up = replace(
                    request,
                    at=at,
                    prompt=context + self.rng.randint(20, 300),
                    answer=self.rng.randint(32, 128),
                    turns_left=request.turns_left - 1,
                    busy=0,
                    seen=context,
                )
                self.push(at, self.place, follow_up)

    def close(self, _, ingress, i):
        self.open[ingress][i] -= 1


POLICIES = [
    Policy("nearest region", "near"),
    Policy("nearest region, sticky", "near", pin=True),
    Policy("all regions, weighted", "weighted"),
    Policy("regional LBs, 1 s polls", "polled", poll=1.0),
    Policy("regional LBs, sticky", "polled", poll=1.0, pin=True),
    Policy("Net, sensing off", "spread"),
    Policy("Net", "net"),
    Policy("Net, prefer 0.1", "net", prefer=0.1),
    Policy("Net, prefer 0.25", "net", prefer=0.25),
    Policy("Net, prefer 0.5", "net", prefer=0.5),
    Policy("Net, prefer 1", "net", prefer=1.0),
    Policy("Net, prefer 1, places", "net", prefer=1.0, places=True),
    Policy("Net, prefer 4", "net", prefer=4.0),
    Policy("Net, as shipped", "net", shipped=True),
    Policy("Net, pinned", "net", pin=True),
    Policy("perfect router", "perfect"),
]


def percentile(values, p):
    return 1000 * values[round((len(values) - 1) * p)] if values else float("nan")


def one(job):
    sites, workload, seconds, scale, policy, apart, seed = job
    load = {"chat": chat_load, "single": single_load}[workload]
    result = Run(sites, load(random.Random(seed), seconds, scale), policy, apart, seed).run()
    times = sorted(result.first_token)
    asked = len(times) + result.unanswered
    return (
        percentile(times, 0.5),
        percentile(times, 0.95),
        percentile(times, 0.99),
        100 * result.unanswered / max(asked, 1),
        100 * result.reused / max(result.prompt, 1),
        asked / seconds,
    )


def table(pool, args, scales):
    sites = UNIFORM if args.uniform else UNEVEN
    policies = [p for p in POLICIES if args.workload == "chat" or not (p.prefer or p.pin)]
    seeds = range(1, args.seeds + 1)
    jobs = [
        (sites, args.workload, args.seconds, scale, policy, args.apart / 1000, seed)
        for policy in policies
        for scale in scales
        for seed in seeds
    ]
    rows = iter(pool.map(one, jobs, chunksize=8))
    for policy in policies:
        yield policy, [
            [mean(column) for column in zip(*(next(rows) for _ in seeds))] for _ in scales
        ]


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("mode", choices=["latency", "capacity"])
    parser.add_argument("--workload", choices=["chat", "single"], default="chat")
    parser.add_argument("--uniform", action="store_true", help="six identical, warm sites")
    parser.add_argument("--apart", type=float, default=80, help="ms of round trip between regions")
    parser.add_argument("--seconds", type=float, default=60, help="length of the arrivals")
    parser.add_argument("--scale", type=float, default=1.0, help="load, 1 being the demo's")
    parser.add_argument("--slo", type=float, default=1000, help="capacity: highest p95 in ms")
    parser.add_argument("--seeds", type=int, default=24)
    parser.add_argument("--jobs", type=int, default=6)
    args = parser.parse_args()
    with Pool(args.jobs) as pool:
        if args.mode == "latency":
            print(f"{'':27}{'p50':>7}{'p95':>7}{'p99':>7}{'unanswered':>12}{'reused':>8}{'req/s':>7}")
            for policy, [row] in table(pool, args, [args.scale]):
                p50, p95, p99, lost, reused, rate = row
                print(
                    f"{policy.name:27}{p50:7.0f}{p95:7.0f}{p99:7.0f}{lost:11.1f}%{reused:7.0f}%{rate:7.1f}"
                )
        else:
            scales = [0.2 * step for step in range(1, 13)]
            print(f"p95 in ms by load; the last column holds p95 <= {args.slo:.0f} ms, 0.5% unanswered")
            print(f"{'':27}" + "".join(f"{scale:7.1f}" for scale in scales))
            for policy, rows in table(pool, args, scales):
                holds = 0.0
                for scale, row in zip(scales, rows):
                    if row[1] > args.slo or row[3] > 0.5:
                        break
                    holds = scale
                cells = "".join(f"{row[1]:7.0f}" for row in rows)
                print(f"{policy.name:27}{cells}   {holds:.1f}")


if __name__ == "__main__":
    main()
