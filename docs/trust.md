# What headerd checks, and what it trusts

## The checks

Every header, from every source, at every start:

| Check | Refusal label | What it stops |
| --- | --- | --- |
| The header is 80 bytes and its parent is held | `orphan` | a header that connects to nothing |
| Its hash is at or below the target its bits encode; the target is not easier than the network's limit | `work` | a header nobody did the work for |
| Above the height the difficulty rule took force, its bits are exactly what the rule gives | `rule` | a header mined at a difficulty of its maker's choosing |
| On a chain without the rule, its target is not easier than the profile's floor | `floor` | the same, on a private chain |
| It is not another header at the checkpoint's height, and does not branch from below the checkpoint | `checkpoint` | a long-range rewrite |
| Its time is not more than two hours ahead of this clock | `future` | a header stamped ahead to move the rule |
| A branch does not leave the chain further back than `headerd` follows (4,096 headers) | `deep` | unbounded work on old branches |

A refused header is not stored. It is counted against the source that
offered it (`/v1/sources`, `headerd_source_headers_total`).

Headers are checked again when the process starts: it does not trust its own
disk. A header that fails, and everything after it, is dropped and fetched
again.

## The difficulty rule

Since height 504,032 on mainnet, a header's target is set from the work done
and the time taken over 144 blocks ending at its parent, each end of that
window being the median by time of three consecutive headers. The rule needs
headers only, so `headerd` computes it and requires the header's bits to
equal the result.

This is held to the chain itself. The tests run every mainnet header above
504,031 (438,729 of them when this was written) and every test network
header above 1,188,697 (539,432, of which 83,510 use the test network's
twenty-minute exception) through this code, and every one matches. The
cumulative work computed at the checkpoints equals what independent public
services report.

Below that height the rules changed several times. `headerd` does not
re-implement retired rules: there it checks work and linkage, and the
checkpoint fixes the rest, because every header below the checkpoint is
linked to it by hash.

## What is trusted

| Trusted | Why it cannot be avoided | How it is kept small |
| --- | --- | --- |
| The checkpoint and the minimum work compiled into the release | a program that starts with nothing cannot tell a long cheap chain from the real one by arithmetic alone | one checkpoint, stated in the log at every start and at `/v1/sources`; reproducible from any full copy of the chain with the `TestBulk` test |
| That the best chain is among the sources | a source can withhold | any number of sources of more than one kind; each source's claimed height and lag are shown; a source behind the others is visible |
| This machine's clock, within two hours | the future-time rule needs one | a header refused as `future` is offered again later and accepted then |

`headerd` answers nothing until the chain has passed the checkpoint and
carries the minimum work: until then every route answers `503`, never a
header and never `404`.

## What is not checked

- **Transactions.** `headerd` sees headers only. Whether a block's
  transactions are valid is what the proof of work is evidence of, not
  something a header tracker can check.
- **Median time past and version rules.** A header's time is held to the
  two-hour rule only.
- **Retired difficulty rules**, as above.

## What a caller should do with the answers

- `404` means the chain has no such header or height. A proof that names it
  does not verify.
- `503` means `headerd` cannot say yet. Ask again; do not treat the proof as
  bad.
- A header found by hash is on the best chain. A header on a branch is not
  answered: nothing should be verified against it.
- A root that verified can stop verifying after a reorganization. A consumer
  that keeps state by block listens to the reorganization stream.

## Privacy

`headerd` holds no key and has no accounts. It writes no request log. It
listens on loopback and, when asked, a Unix socket. A caller is not asked
who it is, and nothing about a caller is kept. What leaves the machine is
only the requests to the sources it was given, which ask for headers by
height: they say that this host follows the chain, and nothing about what it
verifies.
