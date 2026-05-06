# magpie

An implementation of [SWIM](https://www.cs.cornell.edu/projects/Quicksilver/public_pdfs/SWIM.pdf) in Go.

Every node keeps its own list of who's in the cluster. There's no leader or central registry. Nodes check on each other with pings and spread changes by gossip, and the lists converge.

## How it works

Each node pings one member per round. If there's no reply, it asks a few other members to try, and only then marks the member as suspect. A suspect that's still alive hears about it through gossip and clears its name by bumping its incarnation number. One that stays quiet gets declared dead. Membership changes ride along on the pings and acks instead of being broadcast separately.

## Results

All numbers come from the simulation harness in `sim/`, which runs clusters on an in-memory network and knows which nodes are really alive. Each point is the median of 5 runs. The raw data is in `results/`.

### Suspicion keeps false positives down

![false positives](docs/charts/false_positives.png)

50 healthy nodes with random packet loss. At 10% loss SWIM made 1.8 wrong "dead" verdicts per node per minute. With the suspect state turned off it made 89.5, and all-to-all heartbeats made 23.8. That's 98% and 92% fewer.

SWIM without suspicion is worse than heartbeats once loss passes 5%. With heartbeats each node only makes its own mistakes. With gossip, one node's mistake reaches all the others, so one false death turns into 49 wrong views. That's the reason the suspect state exists.

### Detection scales with log N

![detection](docs/charts/detection.png)

A crash is first suspected about 2 protocol periods later at any size. The first dead verdict waits out the suspicion timeout, which grows with log N, and the rest of the cluster hears within a few more periods. At 1000 nodes it takes 18.3 periods from the crash until every node knows.

### Probing costs the same at any size

![traffic](docs/charts/traffic.png)

Probing is 2 packets per node per period whether the cluster has 10 nodes or 1000. Heartbeats cost N−1. The full-state sync does grow with the cluster, since it sends the whole member list, and at 1000 nodes it's 2.8 packets per node per period.

## Differences from the paper

Straight from the paper: probing one member per period, ping-req through k other members, the suspect state, incarnation numbers that only the node itself can raise, probing in a shuffled round-robin order, and piggybacking updates on probe traffic with each one sent about λ·log N times.

Added on top, mostly following HashiCorp's memberlist:

| Addition                                                                         | Why                                                                       |
| -------------------------------------------------------------------------------- | ------------------------------------------------------------------------- |
| A `left` state                                                                   | A clean shutdown shouldn't look like a crash                              |
| Joining through seed nodes                                                       | The paper doesn't say how a new node gets the member list                 |
| A periodic two-way full-state sync                                               | Gossip alone missed a crash in about 12% of runs in one test              |
| Syncing with members believed dead, and treating "dead" from a sync as "suspect" | Without them the cluster never healed after a network partition           |
| Refuting "dead" and stale "left" records about yourself                          | So a restarted node can rejoin under the same ID                          |
| Suspicion timeout of `multiplier × log10(N) × period`                            | The paper leaves the timeout as a parameter; this is memberlist's formula |

One real difference: the paper removes a member as soon as it's declared dead. magpie keeps dead and left members for 2 minutes (`ReapAfter`) first, because healing a partition depends on remembering who's dead.

## Design decisions

**The protocol never touches the network directly.** It talks to a small `Transport` interface. Tests and experiments use an in-memory network with seeded packet loss, latency and partitions, so a failing run replays exactly, and the same code runs over UDP in Docker. Bugs found on the real cluster, like a partition that never healed, were reproduced as tests on the in-memory network before being fixed.

**Merge rules first, as pure functions.** The rules for applying an update (state, incarnation, whether it's about yourself) live in one place with no I/O, and 39 table-driven cases pin them down. Every later bug fix that touched them, like a restarted node not clearing a stale `left` record, started as a new row in that table.

**The codec reports how many updates it packed.** Updates are packed until the packet would pass 1400 bytes, and the encoder returns the count, so the gossip queue only counts an update as sent if it actually went out. The decoder is fuzzed and re-encoding a decoded packet has to give back the same bytes.

**The gossip queue is bucketed by send count.** The first version sorted the whole queue on every message, which a profile of a 1000-node run showed taking a third of the CPU. Now updates sit in buckets by how many times they've been sent, newest first, so the next batch is read straight off the front. The live member count is kept as a running total for the same reason. Both are checked against the naive version over 5000 random operations.

**Events never block the protocol.** Joins, suspicions and deaths go out on a buffered channel, and if nobody is reading, they're dropped rather than stalling the probe loop. A slow consumer can lose events but can't make a healthy node miss its pings.

**Results are in protocol periods.** A single process can't run 1000 nodes at a 200 ms period without falling behind and accusing healthy nodes, so the scale runs use 1 s. Reporting in periods keeps the numbers comparable across both.

## Running a cluster

```
cd deploy
docker compose up -d --build
```

This starts 10 nodes, `n1` to `n10`. For a different size, set `NODES`:

```
NODES=25 docker compose up -d
```

Running it again with a new number grows or shrinks the cluster in place.

Open [localhost:53000](http://localhost:53000) to watch the cluster:

![magpie ui](docs/ui.png)

Each row is one node's view of everyone else. In the screenshot `n4` has just crashed. Most nodes have marked it suspect and two have already declared it dead.

The buttons on each row crash a node, cut it off from the network for 5 seconds, make it leave, or drop some of its packets. A crashed node keeps its process and API running but stops taking part in the cluster, so its row gets a Start button. Starting it again rejoins the cluster, and it clears its name with a higher incarnation.

The page comes from a separate dashboard container that isn't part of the cluster, so it keeps working whichever nodes you crash.

The whole cluster view is also available as JSON:

```
curl localhost:53000/api/cluster
```

Or from the command line:

```
docker kill deploy-node-5     # crash: n5 goes suspect, then dead
docker stop deploy-node-6     # clean shutdown: n6 shows up as left
docker start deploy-node-5    # n5 comes back with a higher incarnation
./netem.sh loss 3 30          # drop 30% of n3's packets
./netem.sh clear 3
```

`docker compose logs -f node` shows every node's view changing as it happens.

## Running the experiments

```
go build -o bin/sim ./cmd/sim
./bin/sim -exp fp -out results
./bin/sim -exp scale -period 1s -probe-timeout 400ms -window 20s -out results
./bin/sim -exp heartbeat -period 1s -probe-timeout 400ms -window 20s -out results
```

The whole set takes about an hour and a half. The scale runs use a 1 s period because a single process can't keep up with 1000 nodes at 200 ms, and results are reported in periods either way.

Then make the charts:

```
python3 -m venv analysis/.venv
analysis/.venv/bin/pip install -r analysis/requirements.txt
analysis/.venv/bin/python analysis/plot.py results docs/charts
```

## Working on the UI

The UI is React and TypeScript, in `ui/`. With the cluster running:

```
cd ui
npm install
npm run dev
```

The dev server proxies `/api` to the dashboard on `53000`. `make ui` builds it into `ui/dist`, which gets embedded in the Go binary.

## Tests

```
make test     # everything, including a 200-node cluster
make race     # with the race detector (the 200-node test is skipped)
make check    # lint, race and govulncheck
```

## References

- Das, Gupta, Motivala. [SWIM: Scalable Weakly-consistent Infection-style Process Group Membership Protocol](https://www.cs.cornell.edu/projects/Quicksilver/public_pdfs/SWIM.pdf). DSN 2002.
- [hashicorp/memberlist](https://github.com/hashicorp/memberlist), the source for most of the additions above.
