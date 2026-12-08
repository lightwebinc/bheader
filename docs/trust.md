# What bheaderd checks, and what it trusts

## The checks

Every header, from every source, at every start:

| Check | Refusal label | What it stops |
| --- | --- | --- |
| The header is 80 bytes and its parent is held | `orphan` | a header that connects to nothing |
| Its hash is at or below the target its bits encode; the target is not easier than the network's limit | `work` | a header nobody did the work for |
| Above the height the difficulty rule took force, its bits are exactly what the rule gives | `rule` | a header mined at a difficulty of its maker's choosing |
| On a chain without the rule, its target is not easier than the profile's floor | `floor` | the same, on a private chain |
| It is not another header at a checkpoint's height, and does not branch from below a checkpoint the chain has passed | `checkpoint` | a long-range rewrite, and another chain's headers |
| Its time is after the median of the eleven headers before it | `time` | a header stamped back to move the rule |
| Its time is not more than two hours ahead of this clock | `future` | a header stamped ahead to move the rule |
| Past the last checkpoint, a branch does not leave the chain further back than `bheaderd` follows (4,096 headers) | `deep` | unbounded work on old branches |
| No more than 131,072 headers are kept on branches | `full` | a source that fills memory with branches |

The bound on branches is a bound on memory, not on time. Below the last
checkpoint a header needs only the network's easiest target, so a source
you gave `bheaderd` that mines such headers can keep it busy checking
branches, and can fill the branch store until the chain passes the next
checkpoint, which empties it. It delays catching up; it does not change what
is held. `refused_full` in the metrics is that source.

A header offered after storage failed is refused as `storage`: see
[below](#when-storage-fails).

A refused header is not stored. It is counted against the source that
offered it (`/v1/sources`, `bheader_source_headers_total`).

Headers are checked again when the process starts: it does not trust its own
disk. A header that fails, and everything after it, is dropped and fetched
again. A header is written when it is taken and the file is not flushed to
the disk at every one, so a power loss can cost the newest headers: the next
start finds a shorter chain, checks it, and fetches the rest.

## The difficulty rule

Since height 504,032 on mainnet, a header's target is set from the work done
and the time taken over 144 blocks ending at its parent, each end of that
window being the median by time of three consecutive headers. The rule needs
headers only, so `bheaderd` computes it and requires the header's bits to
equal the result.

This is held to the chain itself. The tests run every mainnet header above
504,031 (438,729 of them when this was written) and every test network
header above 1,188,697 (539,432, of which 83,510 use the test network's
twenty-minute exception) through this code, and every one matches. The
cumulative work computed at the checkpoints equals what independent public
services report.

Below that height the rules changed several times. `bheaderd` does not
re-implement retired rules: there it checks work, linkage and the time
rule, and the checkpoints fix the rest, because every header below a
checkpoint is linked to it by hash.

## Checkpoints

A release is built knowing the chain's hash at every 100,000th height, at
the first header of each of the two forks BSV's chain came through (478,559
and 556,767 on mainnet), and at one recent height. Only the last is
something you trust: every earlier one is its ancestor by hash, which the
`TestBulk` test proves from any full copy of the chain. The earlier ones are
there for a tracker that is still catching up:

- **A source that follows another chain is found out at once.** The chains
  that share BSV's early history give a different header at 478,559 or at
  556,767. That header is refused, and nothing after it connects.
- **A tracker that was fed a wrong chain is not stuck on it.** Below the
  retired-rule height a header's difficulty cannot be checked, so a chain
  can be made cheaply there that shows more work than the real one. While
  there are checkpoints ahead, `bheaderd` keeps a branch from anywhere above
  the last checkpoint it passed, and the branch that reaches the next
  checkpoint becomes the chain, however much work the other shows. An honest
  source is enough to bring it back; nothing has to be deleted by hand.
- **Nothing is answered meanwhile.** Until the chain has passed the last
  checkpoint every route answers `503`.

Once past the last checkpoint the chain with the most work is the chain, and
nothing at or below a checkpoint is ever replaced.

## What is trusted

| Trusted | Why it cannot be avoided | How it is kept small |
| --- | --- | --- |
| The last checkpoint and the minimum work compiled into the release | a program that starts with nothing cannot tell a long cheap chain from the real one by arithmetic alone | one hash, stated in the log at every start and at `/v1/sources`; it and its ancestors in the release are reproducible from any full copy of the chain with the `TestBulk` test |
| That the best chain is among the sources | a source can withhold | any number of sources of more than one kind; each source's claimed height and lag are shown; a source behind the others is visible |
| This machine's clock, within two hours | the future-time rule needs one | a header refused as `future` is offered again later and accepted then |

`bheaderd` answers nothing until the chain has passed the last checkpoint
and carries the minimum work: until then every route answers `503`, never a
header and never `404`.

## When storage fails

A write or a read that fails (a full disk, a bad block) leaves `bheaderd`
unable to say what it holds. From that moment it takes no header, every
route answers `503`, `/healthz` and the metrics say `storage_failed`, and
the process exits with an error so that whatever runs it starts it again. A
start reads the file and checks every header in it, so what comes back is a
chain that passed every check or nothing. A header that could not be read is
never answered as "no such header".

## What is not checked

- **Transactions.** `bheaderd` sees headers only. Whether a block's
  transactions are valid is what the proof of work is evidence of, not
  something a header tracker can check.
- **Version rules.** A header's version field is not held to anything.
- **Retired difficulty rules**, as above.

## What a caller should do with the answers

- `404` means the chain has no such header or height. A proof that names it
  does not verify.
- `503` means `bheaderd` cannot say: it is catching up, or its storage
  failed. Ask again; do not treat the proof as bad.
- A header found by hash is on the best chain. A header on a branch is not
  answered: nothing should be verified against it.
- A root that verified can stop verifying after a reorganization. A consumer
  that keeps state by block listens to the reorganization stream.

## Privacy

`bheaderd` holds no key and has no accounts. It writes no request log. It
listens on loopback and, when asked, a Unix socket that its owner and group
may open. A caller is not asked
who it is, and nothing about a caller is kept. What leaves the machine is
only the requests to the sources it was given, which ask for headers by
height: they say that this host follows the chain, and nothing about what it
verifies.
