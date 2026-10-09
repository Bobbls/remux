# Soulseek acquisition and fast music playback

The `slskd` addon acquires missing tracks through slskd's batch API. Each candidate
gets a unique `remux-acquire/<UUID>` destination, so racing peers cannot overwrite
each other. Remux starts the top-ranked peers together, staggered by the hedge
delay, and hands the client only a peer that is *demonstrably* sending: either the
transfer has completed or 64 KiB are readable on disk. A peer that rejects or errors
is retired and the next candidate starts in its place. The losing peers are
cancelled. If no peer delivers a byte inside the acquisition budget, the addon
reports no stream so the resolver can try another provider, rather than handing over
a descriptor the player can never read.

## Peer memory

Soulseek peers are other people's machines, so the same username tends to be
reliable or hopeless for *every* track. Remux keeps a small reputation book in
`<data_dir>/music/slskd/peers.json`, surviving restarts, recording for each peer
how many complete verified recordings it delivered, how many times it refused or
stalled, and the throughput it actually achieved last time — peers advertise an
upload speed and routinely overstate it.

Candidates are sorted by that memory before the race starts: proven peers first
(fastest measured first), then peers we know nothing about in the search's own
format/slot/queue order, then suspect ones. A suspect peer is sorted last, never
excluded — a last resort still beats no music. Outcomes decay with a one-week
half-life, so a peer that had a bad night is close to unknown again a fortnight
later and nobody is banned for good. The book is capped at 4,096 peers, forgetting
the least recently seen first.

This is separate from the per-recording failed-candidate list, which answers a
different question: "this peer cannot serve *this* file" — a mislabelled copy, a
wrong duration, a bad decode.

The winner is served as a range-capable stream of slskd's growing partial file
while a background worker finishes the transfer.

`prebuffer_seconds` of audio are read **before** the response headers are sent,
capped at the length the client asked for and at 8 MiB. That serves two purposes.
A client never receives a `Content-Length` that will not be filled, because a
queued or crawling peer fails here instead — where the error can still be
recovered — rather than leaving the player on an open connection until it gives
up. And the player starts with a real buffer: answering after a single 64 KiB
chunk is half a second of FLAC, which leaves playback riding the peer's live
throughput so that every dip is an audible gap.

Once the reader catches up with the write head it withholds bytes until a quarter
of that lead is rebuilt, rather than passing on the few hundred bytes that just
landed. A player refills in one burst far better than it copes with a permanent
trickle. The withholding is capped at three seconds, because a trickle still beats
a long silence.

While streaming, a peer is abandoned if it delivers no new bytes for
`stall_timeout_secs`, or if — once past a ten-second grace period — its average
throughput falls below the recording's real-time bitrate. The bar is exactly 1.0×
rather than a fraction below it: a peer that delivers a recording more slowly than
it plays cannot support progressive playback at all, and it never stalls, so
anything more lenient guarantees stutter. In absolute terms the bar is low — a
24 MB, four-minute FLAC needs only about 96 KiB/s.

Abandoning means the response fails, the peer is excluded from retries for this
recording for thirty minutes, its reputation is marked down, and the in-flight
descriptor is dropped so the client's retry resolves onto a different peer.
Dropping the descriptor matters: `get_streams` answers from the in-flight map
before it consults the failed list, so otherwise every retry replayed the same
dead transfer. The completed file is checked
against its advertised byte count,
decoded, and checked for duration before Remux publishes it and its private probe
manifest. By default, audio is stored under `<data_dir>/music/slskd/`. Set
`shared_music_dir` to one or more comma-separated directories inside slskd shares
to store acquired audio there, where other Soulseek peers can download it. Remux
chooses the configured directory with the most free space. The manifest remains private.
Subsequent playback reuses the persisted stream or manifest, including after a
restart and when Soulseek is offline. Remux coalesces share-index refreshes after
new acquisitions and does not wait for the scan before playback.

These files are a permanent acquired library, separate from the evictable HTTP
music cache. Provision disk space accordingly. `music_cache_entry_bytes` limits
each acquisition. The configured completed-download directory is staging space;
do not index its `remux-acquire` subdirectory with another music provider.

Remux creates each `remux-acquire/<UUID>` directory itself so that it owns the
staging space and can delete the download once it has been published. That needs
`<download_dir>/remux-acquire` to be writable by the Remux account — in practice
group-owned and set-group-ID, e.g. `chgrp <shared-group> remux-acquire && chmod
2775 remux-acquire`, with slskd a member of that group so it can still write the
transfer. If Remux cannot create the directory it says so in the log and slskd
creates it instead; everything still plays, but each staged copy is left behind,
which is an unbounded disk leak. `could not remove the Soulseek staging
directory` in the log means exactly that.

## Setup

Add **Soulseek (slskd)** in the Remux dashboard. Configure:

- `url`: slskd's base URL, reachable by Remux.
- `api_key`: a slskd readwrite API key.
- `download_dir`: slskd's completed downloads directory as mounted in Remux.
  Both services need access to this shared volume.
- `shared_music_dir`: optional comma-separated permanent audio destinations
  inside slskd's configured shared folders. Remux stores files under artist
  folders on the destination with most free space and asks slskd to refresh its
  share index after acquisitions.
- `formats`: preferred formats, default `flac,m4a,mp3,ogg,opus`.
- `min_bitrate`: minimum reported lossy bitrate, default 192 kbps.
- `acquire_timeout_secs`: total acquisition budget, default 40 seconds.
- `hedge_delay_ms`: delay before additional candidates start, default 150 ms.
- `max_peers`: maximum concurrent candidates per track, default 3.
- `prebuffer_seconds`: seconds of audio to buffer before answering the first
  request for a still-downloading track, default 10. Higher resists peer hiccups
  at the cost of start latency; it never waits for more than the client asked for.
- `stall_timeout_secs`: how long a playing transfer may deliver no new bytes
  before the peer is abandoned and retired, default 20.

`shared_music_dir` entries must be writable by the Remux service account, which is
not necessarily the account that owns the parent library. Remux creates an artist
directory per recording and relies on the share root's group and set-group-ID bit
rather than setting a mode itself: the production unit sets
`RestrictSUIDSGID=yes`, under which any `chmod` carrying `S_ISGID` fails with
`EPERM`. A mode it cannot set is logged and ignored; writability is decided by an
actual write probe, not by permission bits.

Remux tries local music providers first. Its global
`music_fallback_stream_addon_timeout_secs` also bounds acquisition; set it to 60
if cold Soulseek transfers need that long. Warm playback does not wait this budget.
`music_prefetch_tracks` defaults to 2 (maximum 8; 0 disables). Playback start and
progress reports containing `NowPlayingQueue` warm the next tracks through the
same user-scoped stream resolver. Prefetch is bounded to two concurrent jobs and
repeated reports are deduplicated for 60 seconds. Clients omitting their queue
cannot benefit from lookahead. A search collects up to 32 offers for at most 750 ms,
then retries title-only if the artist-plus-title search returns no acceptable copy.
The initial stream no longer waits for the complete file or its decode check;
it begins as soon as a raced peer starts writing. Peer discovery and the first
Soulseek response still determine cold-start latency, and the responsive-peer race
means a dead first choice costs a hedge delay rather than the whole track.

Persisting an acquisition is what keeps that cost one-off. A publish failure makes
every subsequent play re-download the recording, so treat
`Soulseek progressive acquisition failed` in the log as a reliability bug and not
as a cosmetic warning.
To target subsecond starts throughout a queue, retain and prefetch the queued
tracks before they are played.

## Fork

The fork starts at upstream `e42a525d700d6dc343f316447803138b8ea2fbe3`.
`deploy/slskd/acquisition-concurrency.patch` and
`deploy/slskd/progressive-streaming.patch` preserve the fork changes and tests;
`deploy/slskd/build.sh` runs the React UI tests/build and the focused .NET tests, then
publishes the executable with its matching `wwwroot` assets. It requires Node/npm and
the .NET 10 SDK, and keeps build files on disk rather than `/tmp`. Its opt-in settings are:

```text
SLSKD_API_DOWNLOAD_CONCURRENCY=16
SLSKD_API_SEARCH_CONCURRENCY=8
SLSKD_API_CONCURRENCY_WAIT_MS=2000
```

Unset values retain upstream limits of 2 download operations, 1 search operation,
and immediate rejection when busy. Waiting API callers honor request cancellation.
Increasing these limits alone does not establish a playback latency guarantee.
The progressive patch exposes authenticated batch paths so Remux can stream the
incomplete file while slskd writes it. The writer permits local readers while
keeping the transfer exclusive to one writer.

## Verification

`examples/slskd_proof.rs` creates a separate Remux database, registers only the
slskd addon, and tests actual HTTP playback endpoints. Supply a private JSON file:

```json
{
  "data_dir": "/path/to/isolated-proof-data",
  "output": "/path/to/results.json",
  "addon": {
    "url": "http://127.0.0.1:5929",
    "api_key": "YOUR-KEY",
    "download_dir": "/path/to/slskd/completed",
    "acquire_timeout_secs": 60,
    "max_peers": 4
  },
  "tracks": [{"title": "Nude", "artist": "Radiohead", "duration": 255}]
}
```

Run `cargo run -p remux-server --example slskd_proof -- /path/to/private-proof.json`.
Use a separate slskd test account: signing in with the production account would
disconnect its existing session. The proof reports initial and five repeat times
for `PlaybackInfo` plus a 64 KiB range request, and fully downloads and decodes each
successful track. Failed acquisitions remain in the report. A fresh data directory
is required for cold measurements; reruns measure persisted reuse. These are
server-side startup timings, not measurements of a phone's speaker output.

Filename/artist matching and duration checks are heuristics, not acoustic
fingerprinting. They cannot establish recording identity with certainty. Cold
acquisition still includes remote-peer and full-transfer latency. Sub-500 ms
average playback depends on how often the requested music is already local or
successfully prefetched.
