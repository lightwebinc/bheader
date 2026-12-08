# The interface

Three families of routes, all `GET`, all answering the same chain. Hashes
and merkle roots are display hex (64 characters, as a block explorer shows
them); callers compare them as strings.

Two statuses mean different things everywhere:

| Status | Meaning |
| --- | --- |
| `404` | the chain has no such header or height |
| `503` with `Retry-After` | `bheaderd` cannot say: it has not passed its last checkpoint yet, or its storage failed |

## Native: `/v1`

| Route | 200 | 404 |
| --- | --- | --- |
| `/v1/tip` | `{"hash", "height", "known": true}` | |
| `/v1/root/{height}` | `{"height", "merkleRoot", "known": true}` | `{"height"}` |
| `/v1/header/{hash}` | `{"hash", "height", "merkleRoot", "known": true, "header"}` | `{"hash"}` |
| `/v1/header/height/{height}` | the same | `{"height"}` |
| `/v1/tip/stream` | server-sent events, below | |
| `/v1/sources` | the tracker's state, below | |

`header` is the 80 bytes in hex. `known` is always true: it is kept because
the consumers that exist read it.

`/v1/tip/stream` sends the tip when a listener connects, then each new tip,
one `data:` line of JSON each: `{"hash", "height", "known": true}`. When the
change removed headers from the chain the event also carries `"ancestor"`
(the height both chains share) and `"removed"` (the hashes that left, lowest
first). An idle stream is sent a comment every 15 seconds. A listener that
falls behind loses the oldest events, never the newest.

`/v1/sources` is for an operator: the network, whether the tracker is ready,
the tip, the cumulative work, the last checkpoint, how many checkpoints the
release has and how many the chain has passed, whether storage failed, and
for each source what it offered, what was refused and why, the height it
claims, and its last error.

At most 256 event streams are served at once; one more is answered `503`. A
listener that does not read for ten seconds is disconnected.

## chaintracks v2

Served at three prefixes, the same routes at each: `/chaintracks/v2`, `/v2`
and `/chaintracks`.

| Route | Answer |
| --- | --- |
| `/network` | `{"network"}`: `main`, `test`, or a private chain's name |
| `/height` | `{"height"}` |
| `/tip` | a header object; `X-Block-Height` |
| `/header/height/{height}` | a header object |
| `/header/hash/{hash}` | a header object |
| `/headers?height=H&count=N` | `application/octet-stream`: up to N headers from H, 80 bytes each, at most 10,000 |
| `/tip.bin`, `/header/height/{height}.bin`, `/header/hash/{hash}.bin` | the same as one 80-byte header, the height in `X-Block-Height` |
| `/headers.bin` | the same as `/headers` |
| `/tip/stream` | server-sent events: the tip as a header object, then each new one |
| `/reorg/stream` | server-sent events: `{"orphanedHashes", "commonAncestor", "newTip", "depth"}` |

A header object is
`{"version", "previousHash", "merkleRoot", "time", "bits", "nonce", "height", "hash"}`,
numbers as numbers.

## chaintracks legacy

What a wallet's "ChainTracks URL" setting calls. Every answer is
`{"status": "success", "value": ...}` or
`{"status": "error", "code", "description"}`.

| Route | `value` |
| --- | --- |
| `/getChain` | the network's name |
| `/getInfo` | `{"chain", "heightBulk", "heightLive", "storage", "bulkIngestors", "liveIngestors", "packages"}`: both heights are the tip's, `liveIngestors` names the sources |
| `/getPresentHeight` | the tip's height |
| `/findChainTipHashHex` | the tip's hash |
| `/findChainTipHeaderHex` | the tip as a header object |
| `/findHeaderHexForHeight?height=H` | a header object |
| `/findHeaderHexForBlockHash?hash=X` | a header object |
| `/getHeaders?height=H&count=N` | the headers, concatenated, in hex |

## For an operator

| Route | Answer |
| --- | --- |
| `/healthz` | `{"network", "ready", "height", "version", "storage_failed"}`, always 200 while the process serves |
| `/readyz` | 200 once the chain has passed the last checkpoint, else 503 |
| `/metrics` | Prometheus text: [operations.md](operations.md#metrics) |

## What is frozen

From the first release: the native routes and their field names, the
storage file's layout (`<network>.headers`: 80-byte headers by height,
nothing else), and the profile names `main` and `test`. The chaintracks
routes were frozen already, by the programs that call them.

A new field may be added to a native answer. No field is removed or changes
meaning.

## Following bheaderd from a service of your own

`bheaderd` follows any service that answers `/height` and
`/headers?height=H&count=N` in the chaintracks v2 shapes; `/tip/stream`
makes a new tip arrive at once instead of at the next poll. Nothing else is
called. The service needs no honesty: every header it sends is checked.
