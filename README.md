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
make test
```
