# magpie journal

Notes I kept while building magpie, mostly so I remember why things are the way they are. Roughly in the order it happened.

The paper is "SWIM: Scalable Weakly-consistent Infection-style Process Group Membership Protocol" (Das, Gupta, Motivala, DSN 2002). The two ideas that make it work are separating failure detection from spreading the news, and the suspect state.

## Starting with the merge rules

I wrote the membership table and the merge rules before any networking. Everything else depends on them, and they're easy to get subtly wrong, so I wanted them pinned down with table tests first.

Each member has a state (alive, suspect, dead, left) and an incarnation number. The incarnation number comes from the paper: only the node itself can raise it, which lets a node say "I'm not dead" without anyone needing synced clocks. It bumps its number and the newer number wins everywhere. My job here was turning that into exact rules for every combination of state and incarnation.

A few decisions I made here:

- An update about a node I've never seen only counts if it says `alive`. Hearing "X is dead" about an unknown X doesn't add it.
- `left` isn't in the paper. I added it, the way memberlist has it, so a clean shutdown doesn't look like a crash.
- A node that left can come back with a higher incarnation.

32 table cases ended up covering every combination.

## Codec and a fake network

Messages are hand-encoded with `encoding/binary`: a version byte, length-prefixed strings, big-endian numbers. The encoder packs as many gossip updates as fit under 1400 bytes so a packet stays under a normal MTU, and it reports how many it packed so the gossip queue only counts what actually went out.

I fuzzed the decoder (`go test -fuzz`) for 30 seconds, about 4.7 million inputs, no crashes. The fuzz test also checks that decoding and re-encoding gives back the exact same bytes, which caught nothing but makes me trust the format.

For testing I built an in-memory network with seeded packet loss, latency, and partitions. Seeding matters: the same seed drops the same packets, so a failing test replays exactly.

## Probing and ping-req

This part is the paper's protocol as written. Each round a node pings one member. If no ack comes back within the probe timeout, it asks k other members to ping the target for it (ping-req) and waits out the rest of the round. I used k=3. The detail I had to work out was matching acks: a helper pings with its own sequence number and forwards the ack back under the original one.

The test I like here: cut the direct link between two nodes. With ping-req, nobody gets suspected because the indirect path works. With ping-req turned off, the same setup gets the peer suspected. That's the whole argument for indirect probing in two tests.

The paper also probes members in a shuffled round-robin order rather than at random, because random picks only bound the average detection time while round-robin bounds the worst case. New members go in at a random spot in the current round.

## Suspicion

The suspect state is the paper's other big idea: a member that fails a probe becomes suspect instead of dead, and gets some time to refute. The paper leaves that timeout as a parameter. I used memberlist's formula, `SuspicionMult × max(1, log10 N) × probe interval`.

What I had to get right was the timers. An `alive` with a higher incarnation cancels one, and a timer that fires late can't undo a recovery, because the dead update it applies carries the old incarnation and gets rejected.

At this point every node was detecting failures on its own, and a wrongly suspected node had no way to find out it was suspected. That needed gossip.

## Gossip, and finding out it's only probabilistic

Piggybacking updates on probe traffic, with each one sent about λ·log N times, is from the paper. Sending the least-sent updates first follows memberlist. My queue also lets a newer update about the same member replace the old one. One detail that turned out to matter: incoming updates are applied before the message is handled, so a suspected node's ack already carries its refutation.

Then a test surprised me. I made a node that never probes (probe interval of an hour) and checked it still hears about a crash. It failed about 12% of the time (5 of 40 runs). The maths explains it: with λ=4 and 10 nodes each update goes out about 4 times per node, and since the silent node only hears gossip when someone pings it, on average only ~2 copies reach it. e^-2.25 is about 10%.

So pure piggybacked gossip is "with high probability", not "always". memberlist fixes this with a periodic full-state sync, so I added one. With it, 40 of 40.

I also committed that failing test at first, because my test command was piped through `tail` and the exit code got swallowed. Now everything runs with `set -o pipefail`.

## Join and leave

Joining sends my own entry to the seed nodes and gets their full member list back, retrying until one answers. A node restarting with the same ID sees its old "dead" record in that list, refutes it, and comes back with a higher incarnation.

Leaving gossips `left`, waits until the update has gone out enough times, then stops.

Small bug later on: every node lists the seeds, including itself, so a seed could "join" by syncing with itself and think it was done. Now a sync reply from yourself doesn't count.

## 200 nodes and the race detector

I added a test with 200 nodes joining, then 5 crashing and 5 leaving. Without the race detector it passes in about 1.4 seconds. With it, it never converged.

First I thought it was slow convergence, so I made counting live members cheaper (it was copying and sorting the whole table on every message). That wasn't it. Logging the disagreement over time showed thousands of nodes suspecting and killing each other. The race detector makes code 5 to 10 times slower, all 8 cores were pinned, and nodes couldn't answer pings inside the 20ms timeout, so they kept accusing healthy nodes.

That's exactly the problem the Lifeguard paper (HashiCorp, 2017) is about: a slow node causes false suspicions. That one test is skipped under the race detector, and CI also runs the tests without it.

## Real network

UDP transport, a `cmd/magpie` binary, a Docker image, and a compose cluster. `docker compose stop` sends SIGTERM, so the node leaves cleanly and shows up as `left`. `docker compose kill` is a real crash and goes suspect, then dead, in about 1.5 seconds. 30% packet loss on one node (with `tc netem`) for 15 seconds caused no suspicions at all, because ping-req routes around the loss.

## The partition bug

Once I could isolate a node from the network for a few seconds, I found that the cluster never healed. The isolated node thought everyone was dead, everyone thought it was dead, and both stayed that way.

The reason: probes skip dead members, and the sync only picked alive members. So after the split, neither side ever talked to the other again. The paper doesn't really cover this.

I wrote a test that partitions one node away until both sides declare each other dead, heals it, and expects everyone alive again. It failed. The fix follows memberlist and Serf:

1. The sync is two-way now. The request carries my full state, not just my own entry, so the other side learns it's been declared dead and can refute.
2. Every sync round also contacts one random member I think is dead.
3. If a sync says someone is dead, I treat it as suspect instead. Otherwise a stale view from the other side of a partition would instantly kill healthy nodes. Suspect gives them time to refute.

On the real cluster it now heals about 8 seconds after the isolation ends. Every node ends up one incarnation higher, because each one had to refute being called dead by the other side.

## A test that was testing the wrong thing

After that change, the "node that never probes" test started failing about 1 in 10 runs. Not a bug: the node now often heard about the crash through a sync, which arrives as suspect, and its own suspicion timer scales with its probe interval, which the test had set to an hour. The point of the test was that the news reaches it, so it now checks the node no longer sees the crashed one as alive.

## Scaling the cluster

The compose file started as 10 copy-pasted services. Now it's one `node` service and `NODES=25 docker compose up -d` picks the size. Nodes take their ID from the container name (`deploy-node-3` becomes `n3`) and join through the service name, which resolves to every replica.

Getting the name was annoying: Docker's DNS returns the right name for a reverse lookup, but Go checks `/etc/hosts` first, and inside the container that file maps the IP to the container ID. Mounting an `nsswitch.conf` with `hosts: dns files` fixed it.

## Crash and start through the API

I wanted to bring nodes back without going to Docker, so "crash" now stops the node's part in the cluster but keeps the process and its API alive. While crashed it refuses everything except `start`, which rejoins with the same ID.

A test caught a race: leave marked the node as left immediately, but the old node was still sending its goodbye and holding the socket, so an immediate start failed to bind. There's a `leaving` state now that blocks start until the goodbye is done.

## Coming back after leaving

Leave then start left the node grey forever. Before leaving it was at incarnation 3, so everyone recorded `left #3`. The restarted node begins at 0 and announces `alive #0`, which can't beat 3. It does hear "you left at #3" during its sync, but I'd only made nodes refute being called suspect or dead, not left.

Crash then start worked only because a crash is recorded as `dead`, which does get refuted. Now a running node treats a `left` about itself as left over from a previous run and refutes it too. A node that's actually leaving still doesn't.

## The UI

There's a small React dashboard that shows every node's view of the cluster as a grid and lets you crash, isolate, start, or add packet loss to nodes. It runs as its own container outside the cluster so crashing nodes doesn't take it down. It's there to make the protocol visible; the protocol doesn't know it exists. Its biggest contribution was helping me find the partition bug and the rejoin-after-leave bug.

## Where I differ from the paper

The core is the paper: probing, ping-req, suspicion, incarnation numbers, round-robin order, piggybacked gossip with a λ log N limit.

On top of it, mostly borrowed from memberlist: the `left` state, joining through seeds, the two-way full-state sync, reconnecting to dead members, treating dead-from-sync as suspect, and refuting dead and stale left records about yourself. My suspicion timeout formula is memberlist's too.

One real difference: the paper removes a member as soon as it's declared dead. I keep dead members for a couple of minutes first, because partition healing and the UI both need them.

## Forgetting dead members

Since I'd kept dead members around, the list only ever grew. Now a member that's been dead or left for longer than `ReapAfter` (2 minutes by default) gets removed, with a `remove` event. The timing matters because healing a partition relies on remembering who's dead, so this can't be too short. If a removed node comes back, it just joins as new, which the merge rules already allowed.

## Measuring it

I wrote a harness (`sim/`) that runs clusters on the in-memory network and knows which nodes are really alive, plus an all-to-all heartbeat baseline to compare against. Every setting runs 5 times. The raw CSVs are in `results/` and `analysis/plot.py` turns them into the charts.

The first attempt at 1000 nodes ran for 10 minutes and got nowhere. Profiling showed a third of the CPU going into sorting the gossip queue: every single message sorted the whole queue, even though a packet only fits about 120 updates. Another 10% was recounting live members on every send. I changed the queue to keep updates grouped by how many times they've been sent, newest first, so taking the next batch only reads the front. The live count is now kept as a running total. Both are checked against the naive version over 5000 random operations.

That still wasn't enough at a 200ms period. 1000 nodes in one process means ~10,000 packets a second on 8 cores, nodes fall behind, miss the 80ms timeout, and start accusing each other, the same overload as the race detector run. Since I report everything in protocol periods anyway, the scale runs use a 1s period (close to memberlist's LAN default). At that speed 1000 nodes run on less than one core.

What came out:

- **Probe traffic is flat.** Exactly 2.0 packets per node per period at every size from 10 to 1000 nodes (a ping and an ack). Heartbeats measured N−1, about 249 at 250 nodes. I didn't run heartbeats at 1000 because that's a million packets per period, but N−1 means 999.
- **The full-state sync is the part that grows.** It's 0.2 packets per node per period at 10 nodes and 2.8 at 1000, more than the probing. Every sync sends the whole member list, so its cost grows with the cluster.
- **Detection scales the way the paper says.** A crash is first suspected about 2 periods later at any size. The first node declares it dead after the suspicion timeout, which grows with log N (6 periods at 10 nodes, 13.6 at 1000), and everyone knows about 2 to 5 periods after that. At 1000 nodes it's 18.3 periods from crash to the last node knowing.
- **Suspicion is what makes it work under loss.** At 10% packet loss, SWIM gave 1.8 wrong "dead" verdicts per node per minute, against 89.5 with suspicion turned off (98% fewer) and 23.8 for heartbeats (92% fewer). At 5% loss SWIM had none at all.

The surprise: SWIM without suspicion is worse than plain heartbeats once loss passes 5%. At 20% loss it's 721 against 122. It makes sense once I thought about it. With heartbeats each node makes its own mistakes. With SWIM one node's mistake gets gossiped to all 49 others, so a single false death becomes 49 wrong views. Gossip spreads wrong answers just as well as right ones, which is exactly why the paper adds the suspect state.
