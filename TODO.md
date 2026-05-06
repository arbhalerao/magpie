# TODO

- [ ] Lifeguard ([paper](https://arxiv.org/abs/1707.00788)). A node that's slow itself shouldn't accuse others. Under heavy CPU load (200 nodes under the race detector) healthy nodes start suspecting each other, which is what Lifeguard's local health awareness fixes.
- [ ] Stretch the full-state sync interval as the cluster grows, the way memberlist does. Right now sync traffic grows with N and passes probe traffic at 1000 nodes.
