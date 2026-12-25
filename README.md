# bheader

A small daemon that keeps a network's block headers and answers two
questions for anything on the same machine: **what is the merkle root at
this height**, and **what is the tip**. It does nothing else: no
transactions, no keys, no accounts.

Every program that verifies a payment by SPV needs block headers from
somewhere, and wherever they come from is something that program trusts.
`bheaderd` makes that one decision a host makes once: it takes headers from
the sources it is given, **checks every one itself**, keeps the chain with
the most work, and serves it to the overlay host, the wallet and the
commands beside it, each in the dialect it already speaks.

![Header sources propose, bheaderd checks every header and keeps the chain with the most work, and the programs on the same machine read it](docs/figures/header-daemon.svg)

```text
   bulk header files     ─┐                      ┌─▶ an overlay host's chain tracker
   a chaintracks service ─┼─▶ bheaderd ───────────┼─▶ a BRC-100 wallet ("ChainTracks URL")
   another bheaderd       ─┤   check the work,    ├─▶ a wallet in a browser (CORS)
   the WhatsOnChain API   ─┤   keep the most,     └─▶ any command (plain GET routes)
   nodes, over p2p        ─┘
                              store, answer
```

## What it checks, and what it trusts

A source only proposes. A header is stored when, and only when:

- it is 80 bytes and links to a header already held;
- its hash is at or below the target its bits encode, and that target is one
  the network allows;
- above the height where the current difficulty rule took force (504,032 on
  mainnet), its target is **exactly** the one the rule gives from the
  headers before it;
- it does not contradict a checkpoint the release was built with;
- its time is after the median of the eleven headers before it, and not
  more than two hours ahead of this clock.

The chain with the most cumulative work is the chain. A change that removes
headers from it is an event, counted and pushed to whoever listens.

**What you trust, in one sentence:** the release's last checkpoint and
minimum chain work, and that the chain with the most work among the sources you gave
it is the chain. A source that lies is refused, counted and shown; a source
that withholds can delay `bheaderd`, and cannot make it hold a header without
the work. A tracker that was fed another chain while catching up finds out
at the next checkpoint and follows an honest source back; nothing is
answered before the last one. More kinds of source make withholding harder.
[docs/trust.md](docs/trust.md) has the detail, and what is not checked.

## Run it

```sh
go install github.com/lightwebinc/bheader/cmd/bheaderd@latest

bheaderd -network main -dir /var/lib/bheader \
    -source bulk=https://bulk.example.net/blockheaders \
    -source chaintracks=https://headers.example.net/chaintracks/v2
```

`bheaderd` names no source of its own: where your headers come from is your
decision, and it is the only egress the process has. From nothing, it reads
the whole of mainnet from bulk files and checks every header in about
fifteen seconds; a restart loads and checks the 78 MB it kept in about one.

```sh
curl -s http://127.0.0.1:8090/v1/tip
curl -s http://127.0.0.1:8090/v1/root/940000
curl -s http://127.0.0.1:8090/v1/sources     # who offered what, and what was refused
```

It listens on loopback, and on a Unix socket when asked. It has no
authentication because it has nothing private: no key, no account, no log of
who asked what. Which height a program asks about is that program's
business.

## Who can use it without a change

| Consumer | Setting |
| --- | --- |
| overlay-engine, overlay-bridge, the b-apps (through bcommon `headers`) | the native kind: `http://127.0.0.1:8090` |
| BSV Desktop | "ChainTracks URL": `http://127.0.0.1:8090` |
| go-wallet-toolbox, the TypeScript wallet toolbox | the chaintracks remote URL: `http://127.0.0.1:8090/chaintracks/v2` |
| A wallet in a browser | the same, with `-cors '*'` |
| Another `bheaderd` | `-source chaintracks=http://that-host:8090/chaintracks/v2` |

The routes, their exact answers and what is frozen:
[docs/interface.md](docs/interface.md).

## Documentation

| To | Read |
| --- | --- |
| Know what is checked, what is trusted and what is not | [docs/trust.md](docs/trust.md) |
| Call it, or write a service it can follow | [docs/interface.md](docs/interface.md) |
| Run it: flags, a private chain's profile, a service unit, metrics | [docs/operations.md](docs/operations.md) |
| Use the tracker as a Go package instead of a daemon | [docs/package.md](docs/package.md) |
| See what changed | [CHANGELOG.md](CHANGELOG.md) |

## Build and test

```sh
make verify     # gofmt, vet, the dependency set (none), tests
make bheaderd    # bin/bheaderd, one static binary
```

`bheaderd` imports only the Go standard library, and CI holds it to that. It
builds for Linux, FreeBSD and macOS without cgo.

The difficulty rule is held to the chain itself: with the public bulk files
in a directory, `HEADERD_BULK=<dir> go test ./chain ./tracker -run TestBulk`
checks every mainnet header (and with `HEADERD_BULK_NET=test`, every test
network header) against this code.

## Status

Built: the checks, most-work selection and reorganization, storage, the
`bulk`, `chaintracks`, `woc`, `teranode`, `lane` and `p2p` sources, the three
route families with their event streams, the daemon. Not built yet, and said
so where it matters: a window
mode that keeps only recent headers, and the difficulty rules that were
retired before height 504,032 (the checkpoint stands in for them).

## Security

Report a vulnerability privately: [SECURITY.md](SECURITY.md).

## License

Apache 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
