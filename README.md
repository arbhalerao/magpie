# magpie

An implementation of [SWIM](https://www.cs.cornell.edu/projects/Quicksilver/public_pdfs/SWIM.pdf) in Go.

Each node pings one member per round. If there's no reply, it asks a few other members to try, and only then marks the member as suspect. A suspect that's still alive hears about it through gossip and clears its name. One that stays quiet gets declared dead. Membership changes ride along on the pings and acks instead of being broadcast separately.

On top of the paper:

- a `left` state, so a node that shuts down cleanly isn't treated as crashed
- joining through seed nodes
- a periodic two-way full-state sync with a random member, to catch anything gossip missed
- recovery from network partitions: nodes keep trying members they think are dead, so both sides of a split find each other again

## Running a cluster

```
cd deploy
docker compose up -d --build
```

This starts 10 nodes, `n1` to `n10`. Open [localhost:53000](http://localhost:53000) to watch the cluster:

![magpie ui](docs/ui.png)

Each row is one node's view of everyone else. In the screenshot `n4` has just crashed, and every other node has marked it suspect. The buttons on each row crash a node, cut it off from the network for 5 seconds, make it leave, or drop some of its packets. The page comes from a separate dashboard container that isn't part of the cluster, so it keeps working whichever nodes you crash.

Each node also serves its own view as JSON, on ports `53001` (`n1`) to `53010` (`n10`):

```
curl localhost:53001/api/members
```

Or from the command line:

```
docker compose kill n5        # crash: n5 goes suspect, then dead
docker compose stop n6        # clean shutdown: n6 shows up as left
docker compose start n5       # n5 comes back with a higher incarnation
./netem.sh loss n3 30         # drop 30% of n3's packets
./netem.sh clear n3
```

`docker compose logs -f` shows every node's view changing as it happens.

## Tests

```
make test
```
