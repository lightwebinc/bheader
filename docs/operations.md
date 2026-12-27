# Running bheaderd

## Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `-network` | `main` | `main`, `test`, or the path of a private chain's profile |
| `-dir` | none | where the headers are kept, in `<dir>/<network>.headers`. Without it they are kept in memory and fetched again at the next start |
| `-listen` | `127.0.0.1:8090` | the TCP address; empty serves none |
| `-socket` | none | a Unix socket to serve on as well. A socket left there by a stopped process is replaced; a file that is not a socket, or a socket a running process answers on, stops the start. Its mode is `0660`: the owner and the group of the process may ask |
| `-source` | none | `kind=URL` (`lane=ADDR`, `p2p=HOST[:PORT]`), repeated for more. Without one the process serves what it holds and learns nothing new |
| `-cors` | none | sent as `Access-Control-Allow-Origin`, usually `*`, for a wallet in a browser |
| `-version` | | print the version |

One directory belongs to one process: a second `bheaderd` on it refuses to
start. One directory also belongs to one network: `bheaderd` refuses to start
on a file that begins at another network's genesis, and leaves the file as
it is.

## Sources

| Kind | URL | What it is |
| --- | --- | --- |
| `bulk` | a folder | an index, `<network>NetBlockHeaders.json`, and the header files it lists. Read once at start: a tracker with nothing catches up in seconds. The services are followed beside it from the start, so a bulk source that is slow or down holds nothing back |
| `chaintracks` | the base of the chaintracks v2 routes | another `bheaderd`, a chaintracks server, or a broadcaster that serves them. Followed for as long as the process runs: its tip stream, and a poll every 30 seconds. Headers are asked for 2,000 at a time; a service that refuses that count is asked for half, down to 100, and for the full count again an hour later |
| `woc` | the WhatsOnChain API's base for one network, `https://api.whatsonchain.com/v1/bsv/main` (or `.../test`) | the API of an operator that runs nodes of its own and serves no chaintracks routes. Polled every 30 seconds for its newest 100 headers; when those do not connect to what is held, its listed header files (`/block/headers/resources`) are read from the tip up, one request each 400 ms, within the API's limit for callers without a key; a file answered `429` is asked again after a wait that doubles, six times at most. A catch-up reads at most the files and bytes the heights it can be missing need (four times the blocks ten-minute spacing gives since the time in the tip, plus 4,000 headers; 8 files more), so a broken file list cannot make the host download without end. A catch-up that fails (the files do not connect, as on a branch deeper than the newest 100 headers) asks for the file list again after a minute, then twice as long each time up to 16 minutes; the newest headers are still asked for at every poll. Spell the base as the API spells its own file URLs (scheme, host and path): a listed file is fetched only from that folder, compared as text, and with another spelling every file is refused as outside it. The file requests follow redirects as every source's requests do; the folder check applies to the URL the list names. A file named outside the API's own folder is not fetched |
| `teranode` | a Teranode node's asset service API base, `http://<node>:8090/api/v1` | the node itself, not a service that follows one. Polled every 10 seconds for its best header (`/bestblockheader/json`); while the tracker does not hold that header, the headers from the common ancestor up to it are asked for (`/headers_from_common_ancestor/<hash>`), 2,000 a request (half, down to 100, when the node refuses the count), naming the tracker's chain by a block locator: its ten newest hashes, then hashes twice as far apart, down to genesis. A tracker on a branch is brought onto the node's chain from the ancestor the locator finds. On a private chain, such as a lab's regtest chain beside a broadcaster, it is the source that does not read the chain through the broadcaster |
| `lane` | a loopback address and port, `127.0.0.1:8091` (not a URL) | headers pushed by the network: the delivery edge, which derives each header from the block announce it receives and checks its work, dials this listener (its `-header-local`) and writes each new header as 80 bare bytes. Nothing is asked of anyone, so a lane alone never catches up: pair it with a source that does (`teranode`, `chaintracks`). A header whose parent is not held yet is refused as `orphan` and arrives again through that source; the lane's status shows no error for it. Loopback only |
| `p2p` | a node's `host:port`, or `host` for the network's usual port (not a URL) | a node of the network, over the node protocol itself: no HTTP service in between, so any listening node is a source. One connection per peer: `version` and `verack`, then `sendheaders`, and `getheaders` with the same block locator as `teranode`; the node answers up to 2,000 headers a message from the common ancestor on, and a full answer is asked on from its last header. New tips arrive as `headers` or as an `inv`, answered with `getheaders`; the peer is pinged and asked again every 2 minutes. Only a pong to that ping, headers or a block `inv` count as the peer being alive: one that brings none of them for 6 minutes is closed, whatever else it sends. The handshake (`version`, `verack`) has 30 seconds in all. A peer may cause at most 30 `getheaders` a minute by announcing, and 1,200 in all; past that the request waits for the next poll. No transactions are relayed to it (`relay` is off) and it is told no address. A message over 1 MiB, an answer of more than 2,000 headers or with a transaction count other than 0, a message of another network or with a wrong checksum, a peer below protocol 70012 or whose `verack` comes before its `version`, and a header refused for anything but a missing parent close the connection; it is opened again after 5 seconds, then twice as long each time up to 10 minutes. Each peer is a source of its own (`p2p`, `p2p-2`, ...), so a peer that lies is counted and refused on its own. The network's message start and usual port come from its profile: `main` and `test` have them, a private chain's profile names them (`magic`, `port`) |

**Any one source can move the tip.** `bheaderd` takes the chain with the
most work from whichever source offers it: a single source, one `p2p` peer
included, that has (or makes) more work on another branch moves the tip
within the branch window, and every answer follows. What stops this is not
a vote among sources but the work itself and the checkpoints; on a private
chain at the easiest difficulty, work costs nothing. Configure several
independent sources, and treat a source you do not trust as able to move
the tip.

Give more than one, of more than one kind, run by different parties.
A party is independent of another when its headers reach it by another
path: from nodes of its own, not from the same service relabeled. A
source is named in `/v1/sources` and the metrics by its kind; a second of
the same kind is `chaintracks-2`, and so on.

`bheaderd` has no default source. The requests to the sources you give are
the only traffic it sends.

## A service unit

```ini
[Unit]
Description=bheaderd block header tracker
After=network-online.target
Wants=network-online.target

[Service]
ExecStart=/usr/local/bin/bheaderd -network main -dir /var/lib/bheader \
    -source bulk=https://bulk.example.net/blockheaders \
    -source chaintracks=https://headers.example.net/chaintracks/v2
DynamicUser=yes
StateDirectory=bheader
Restart=always
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes

[Install]
WantedBy=multi-user.target
```

It needs no privilege, about 80 MB of disk for mainnet, and about 100 MB of
memory.

## A private chain

A regression-test chain, a lab chain or a development chain is a profile, a
JSON file given to `-network`:

```json
{
  "name": "lab",
  "genesis": "<the genesis header, 160 hex characters>",
  "pow_limit": "207fffff",
  "retarget": false,
  "min_bits": "207fffff"
}
```

| Field | Meaning |
| --- | --- |
| `name` | the profile's name: lower-case letters, digits and hyphens, 32 at most, not `main` or `test`. The file kept is `<name>.headers`, and it is what `/network` and `/getChain` answer. A wallet checks that answer against the chain it was set to: name a regression-test chain `regtest` when a wallet built on the TypeScript wallet toolbox is to use it |
| `genesis` | the header at height 0 |
| `pow_limit` | the easiest target allowed, compact, in hex. Default `207fffff` |
| `retarget` | hold headers above `daa_height` to the difficulty rule. Default false |
| `daa_height` | the last height before the rule applies |
| `min_difficulty_gap` | seconds after which a header may be mined at the limit, as the public test network allows after 1200 |
| `min_bits` | without the rule: refuse a header that declares an easier target than this |
| `magic` | the node protocol's message start, 8 hex characters in the order sent (a regression-test chain: `dab5bffa`). Needed only by a `p2p` source |
| `port` | the node protocol's usual port, for a `p2p` peer given without one (a regression-test chain: `18444`) |

A private chain has no compiled checkpoints, so its tracker answers from the
first header. Anyone who can mine at its difficulty can extend it: that is
what a private chain is.

## Metrics

`/metrics`, Prometheus text.

| Metric | Labels | Meaning |
| --- | --- | --- |
| `bheader_ready` | | 1 when the chain has passed the last checkpoint and answers |
| `bheader_storage_failed` | | 1 when a write or a read failed: nothing is taken or answered, and the process exits to be started again |
| `bheader_tip_height` | | the tip's height |
| `bheader_tip_time_seconds` | | the time in the tip's header; `time() - bheader_tip_time_seconds` is how old the tip is |
| `bheader_reorgs_total` | | changes of the best chain that removed headers |
| `bheader_branch_headers` | | headers kept on branches with less work |
| `bheader_source_headers_total` | `source`, `result` | what each source offered: `extended`, `branched`, `known`, or `refused_<reason>` |
| `bheader_source_claimed_height` | `source` | the tip height the source last said it has |
| `bheader_source_up` | `source` | 1 when the source last worked |

Worth an alert: `bheader_ready == 0` for longer than a start takes;
`bheader_storage_failed == 1`; a tip older than an hour or two; any
`refused_work`, `refused_rule`, `refused_time` or `refused_checkpoint` (a
source offered a header that breaks a rule or belongs to another chain,
which an honest source never does); any `refused_full` (a source is filling
the branch store); a source whose claimed height is well ahead of
the tip (it claims a chain it does not deliver) or well behind the others.

## What the log says

At every start, one line states what the process trusts: the network, the
last checkpoint, how many checkpoints the release has, and the minimum
work. A change of the best chain is a warning
with the height the chains share and how many headers left. A header on
disk that fails its check is a warning, and it and what follows are fetched
again. A storage failure is an error, and the process exits. Requests are
not logged.
