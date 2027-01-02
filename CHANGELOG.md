# Changelog

All notable changes. Versions follow [semantic versioning](https://semver.org);
until 1.0, a minor release may change the flags.

## 0.5.1 - 2027-01-02

### Changed

- Dependency, toolchain and CI updates, and documentation brought current
  with the code.

## 0.5.0 - 2026-12-20

### Added

- A source kind, `p2p`: a node of the network over the node protocol
  itself (`-source p2p=node.example.net:8333`, repeatable, one source per
  peer), so a host can follow any listening node with no HTTP service in
  between. It asks with `getheaders` and the tracker's block locator, takes
  new tips as `headers` or `inv`, and closes a connection on a message over
  1 MiB, an answer of more than 2,000 headers, another network's message or
  a refused header, opening it again after a wait that doubles. A peer that
  another source has overtaken asks on from the tracker's tip. Proven
  against two mainnet nodes: from nothing to the tip, each peer on its own.
  A peer is alive only while it answers pings or brings headers; the
  handshake has one 30 s clock; a peer below protocol 70012, a headers
  message with transactions and a malformed inv are refused; the requests a
  peer can cause are capped per minute.
- A profile says its node protocol's message start and port (`magic`,
  `port`); `main` and `test` have theirs.

## 0.4.0 - 2026-12-19

### Added

- A source kind, `lane`: headers pushed by the network
  (`-source lane=127.0.0.1:8091`). A loopback listener that the delivery
  edge's header lane dials; each new header arrives as 80 bare bytes and is
  checked like any other. It brings new headers only, so it is paired with a
  source that catches up; a header whose parent is not held yet is counted
  as `orphan` and skipped.

## 0.3.0 - 2026-12-17

### Added

- A source kind, `teranode`: a Teranode node's asset service
  (`-source teranode=http://<node>:8090/api/v1`). It asks the node for its
  best header and, while the tracker does not hold it, for the headers from
  the common ancestor of the two chains up to it, naming the tracker's chain
  by a block locator, so a tracker behind the node and one on a branch are
  both brought onto the node's chain. Proven against the lab's Teranode
  (v0.16.1): from nothing to the regtest chain's 15,186 headers, then each
  new block, with the same tip as a daemon following the broadcaster.

## 0.2.1 - 2026-12-17

### Fixed

- A `chaintracks` source of a tracker that another source has brought
  past it asks on from the tip, where it asked through every header the
  tracker already held: on mainnet, from an empty directory, each such
  source read the whole chain (about 980,000 headers, 1,000 to 2,000 a
  request) after the bulk files had brought every one, and showed a
  claimed height of 0 until it was done. It now skips only where the last
  header it read is on the tracker's best chain; a service on a branch is
  walked as before.

## 0.2.0 - 2026-12-15

### Added

- A source kind, `woc`: the WhatsOnChain API for one network
  (`-source woc=https://api.whatsonchain.com/v1/bsv/main`). Its operator
  runs nodes of its own and serves no chaintracks routes, so a host can now
  follow one more independent party. It is polled for the newest headers
  and catches up from the API's listed header files when it is further
  behind than they reach, reading no more files and bytes than the
  heights it can be missing need, and asking for the file list less
  often after a catch-up that failed.

## 0.1.3 - 2026-12-15

### Fixed

- A chaintracks service that refuses a request for 2,000 headers (some
  answer `400` past 1,000) is asked for half, down to 100, and the count it
  took is kept for an hour, then the full count is tried again; such a
  service was never followed. The height it claims is also read when
  `/height` answers inside a `{"status", "value"}` envelope, the value an
  object or a number.
- A follower that holds the height its service claims asks for no headers:
  a round is one `/height` request.

## 0.1.1 - 2026-12-08

### Fixed

- A binary made by `go install` says its release in `-version`, the log and
  `/healthz`; it said `dev`.

## 0.1.0 - 2026-12-08

### Added

- The tracker: every header checked (work, the difficulty rule above height
  504,031 on mainnet and 1,188,697 on the test network, the checkpoints, the
  median of the eleven headers before, the two-hour rule), the chain with
  the most work kept, a reorganization as an event, headers on disk checked
  again at every start.
- Checkpoints at every 100,000th height, at the two fork heights (478,559
  and 556,767 on mainnet) and at one recent height. A source that follows
  another chain is refused at the fork; a tracker that was fed a wrong chain
  while catching up follows an honest source back at the next checkpoint.
- A storage failure stops the tracker: no header taken, `503` on every
  route, and the daemon exits to be started again.
- Sources `bulk` (static header files) and `chaintracks` (the chaintracks v2
  routes, with the tip stream).
- The routes: native `/v1`, chaintracks v2 with its event streams and binary
  routes, and the legacy chaintracks routes; `404` kept apart from `503`.
- The daemon: profiles `main`, `test` and a private chain from a file; a
  TCP address and a Unix socket (mode `0660`); CORS on request; metrics.
- What a source failed with names the source's host and never its URL, so
  nothing an operator put in a URL to be let in is shown by `/v1/sources`.
- A caller that does not read its answer, or sits idle, is let go.
