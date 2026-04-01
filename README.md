# magpie

An implementation of [SWIM](https://www.cs.cornell.edu/projects/Quicksilver/public_pdfs/SWIM.pdf) in Go.

Each node pings one member per round. If there's no reply, it asks a few other members to try, and only then marks the member as suspect. A suspect that's still alive hears about it through gossip and clears its name. One that stays quiet gets declared dead. Membership changes ride along on the pings and acks instead of being broadcast separately.

On top of the paper:

- a `left` state, so a node that shuts down cleanly isn't treated as crashed
- joining through seed nodes
- a periodic full-state sync with a random member, to catch anything gossip missed

Work in progress.

```
make test
```
