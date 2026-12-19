# Contributing to dqlite

The dqlite team welcomes contributions via GitHub pull requests. To get your PR
merged, you need to sign [Canonical's contributor license agreement
(CLA)][cla]. This is straightforward to do once you have an account on
[Launchpad][lp]; if you don't, you can create one [here][signup].

[cla]: https://ubuntu.com/legal/contributors
[lp]: https://launchpad.net
[signup]: https://launchpad.net/+login

### Follower apply benchmark

After building, run the optional microbenchmark with a padding schema size and
number of applies (defaults: 50 tables and 200 applies):

```sh
make follower-apply-benchmark
./follower-apply-benchmark 1 200
./follower-apply-benchmark 250 200
```

Each table adds two indexes and a trigger. The benchmark compares the former
open/apply/close follower path with connectionless apply, replaying the same
transaction into separate in-memory VFS instances. It excludes checkpoints and
does not measure Raft, network, or end-to-end cluster throughput.
