# The tracker as a Go package

The daemon is a thin command around four packages. A program that already
terminates a header source of its own (an overlay bridge on the header lane,
a node) imports them instead of running a second process, and serves the
same routes.

| Package | What it is |
| --- | --- |
| `chain` | the arithmetic: a header's hash, target and work, the difficulty rule, the network profiles |
| `tracker` | the chain: `Offer` a header, ask for a root, subscribe to tips |
| `source` | sources that feed a tracker: `Bulk`, `Chaintracks`, `WhatsOnChain`, `Teranode`, `Lane`, `P2P` |
| `api` | the HTTP routes over a tracker |

```go
t, err := tracker.New(tracker.Options{Params: chain.Mainnet(), Dir: "/var/lib/headers"})
if err != nil {
	return err
}
defer t.Close()

// A source of your own is a call: every header is checked before it is kept.
outcome, err := t.Offer(header, "lane")
if err != nil {
	log.Printf("refused: %s", tracker.Reason(err))
}

// What a proof is verified against.
ok, err := t.Verify(root, height)
switch {
case errors.Is(err, tracker.ErrNotReady):
	// cannot say yet: ask again, do not fail the proof
case !ok:
	// the chain has no such root at that height
}

// The same routes the daemon serves.
http.ListenAndServe("127.0.0.1:8090", (&api.Server{Tracker: t}).Handler())
```

`Offer` returns `Extended` (the new tip), `Branched` (kept on a branch with
less work) or `Known`. An error is a refusal, and `tracker.Reason` gives its
label; the header is not stored and may be offered again.

`Failed` returns a channel that is closed when storage fails. The tracker
then refuses every header and is not ready; a program that embeds it stops
and opens it again, as the daemon does.

`Subscribe` returns a channel of new tips; an event carries a `Reorg` when
the change removed headers from the best chain. `Stats` is what the daemon
serves at `/v1/sources`. `Report` lets a source of your own state the height
it claims and its last error, so it shows beside the others.

A tracker is safe for concurrent use. One directory belongs to one tracker.
