# magpie

An implementation of [SWIM](https://www.cs.cornell.edu/projects/Quicksilver/public_pdfs/SWIM.pdf) in Go.

On top of the paper:

- a `left` state, so a node that shuts down cleanly isn't treated as crashed

Work in progress.

```
make test
```
