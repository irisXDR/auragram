# Changelog

## 1.1.0

### Upgrade note

**Breaking API change:** `UpdateContext.update` is now an `Arc<types::Update>`.
Handlers and listeners share one update instead of cloning the message for
each callback. Match on `&*ctx.update` to borrow the enum, use
`(*ctx.update).clone()` if you need an owned update, or wrap the value in
`Arc::new(update)` when constructing a context directly.

### Updates and dispatch

- Added opt-in per-chat handler ordering via
  `Dispatcher::with_ordering(client, UpdateOrdering::PerChat)`. Concurrent
  dispatch remains the default. One-shot listeners are notified before the
  batch's handlers run; arm them before triggering a reply, since a listener
  registered inside a handler cannot see updates already delivered in that batch.
- Handler registration uses copy-on-write snapshots instead of copying the
  handler registry for every update.
- Live dispatch commits account and channel checkpoints in one storage
  transaction on the blocking pool, after handlers finish. Late writes cannot
  move the sequence backward at equal PTS or roll back the stored date.
- The dispatcher waits briefly for out-of-order sequenced envelopes before
  requesting a difference. The grace buffer and pending handler queue are
  bounded. A separate recovery check runs after 15 minutes without updates.

### Transfers and peers

- Bot uploads share a per-client 20 MiB/s pacer and flood-wait backoff across
  lanes and files. The uploader rejects bot files requiring more than 4,000
  parts before opening media lanes.
- Upload parts serialize directly into frame buffers, eliminating intermediate
  payload copies. CDN downloads use AES-NI for AES-CTR on supported x86-64 CPUs,
  with the existing fallback elsewhere.
- Media pools are reaped after ten minutes without acquisition by default.
  Active transfers retain their session references, and client shutdown no
  longer holds map guards while awaiting media session closure.
- Peer lookups use a bounded in-memory access-hash cache in front of storage.
  Partial peers cannot replace verified hashes. Username resolution still asks
  Telegram by default; short-lived username caching is available as an opt-in
  via `Client::set_username_cache_enabled`.

### Transport and tooling

- Typed RPCs parse from receive-buffer views without a preliminary copy;
  existing byte-vector APIs still return `Vec<u8>`.
- Connection attempts, including proxy handshakes, have a ten-second timeout.
  The session writer sends Abridged headers and payloads in one write.
- Waiting acknowledgements can share a frame with an eligible RPC. Only an
  explicit invalid-container rejection triggers a plain resend; an ambiguous
  code `20` is reported as `OutcomeUnknown` by `ReliableSession`.
- Clock correction no longer resets the shared outgoing message-ID floor.
  Incoming messages outside the session's server-referenced replay window
  are dropped.
- TL vector preallocation is bounded by both the remaining input and the
  existing absolute cap. Generated TL code is split into namespace and
  letter-based files without changing public module paths.
- Documentation now describes the default flood-wait handling and automatic
  entity caching already present in 1.0.2. A password-settings test fixture
  was also updated to avoid spurious verifier collisions.

[Full diff from 1.0.2](https://github.com/irisXDR/auragram/compare/v1.0.2...v1.1.0)
