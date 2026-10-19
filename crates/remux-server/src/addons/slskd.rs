//! Soulseek music acquisition through a local [slskd](https://github.com/slskd/slskd)
//! instance.
//!
//! Uses slskd's batch API with unique destinations, then publishes only complete,
//! decode-verified files. Persistent manifests make repeat playback independent
//! of Soulseek availability. Requires a slskd version with the batch API.

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use axum::{body::Body, response::Response};
use futures_util::{StreamExt, stream};
use serde::Deserialize;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock},
    time::Duration,
};
use tokio::time::Instant;
use tracing::{debug, info, warn};
use uuid::Uuid;

use super::{
    AddonCapabilities, AddonKind, AddonMetadata, AddonOption, AddonOptionType,
    AddonPreset, AddonPresetRegistration, MediaKind, ResourceType, StreamAddon,
    opendal::normalize_music_identity,
};
use crate::{
    AppContext, db,
    keyed_lock::KeyedLock,
    stream::{StreamDescriptor, StreamInfo},
};

/// One acquisition per recording at a time. Ten clients starting the same album
/// must not enqueue ten copies of track one.
static ACQUIRE_LOCKS: KeyedLock<Uuid> = KeyedLock::new();
static ACTIVE_ACQUISITIONS: LazyLock<tokio::sync::Mutex<HashMap<Uuid, StreamInfo>>> =
    LazyLock::new(Default::default);
/// Unix seconds of the most recent Soulseek acquisition activity. Read only to
/// decide when a deferred share scan may run, so a clock step is harmless.
static LAST_ACQUISITION: std::sync::atomic::AtomicI64 =
    std::sync::atomic::AtomicI64::new(0);
type FailedCandidateKey = (Uuid, String, String);
static FAILED_CANDIDATES: LazyLock<
    tokio::sync::Mutex<HashMap<FailedCandidateKey, (Instant, FailedKind)>>,
> = LazyLock::new(Default::default);

/// Why a (recording, peer, file) triple is out of the running.
///
/// The distinction decides whether it may still be used as a last resort. A
/// peer that refused or stalled might work on the next pass, so it is merely
/// sorted last — a last resort still beats no music. A file that downloaded
/// completely and then failed to decode will fail identically every time, so
/// handing it to a player is a guaranteed dead track, not a fallback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailedKind {
    /// Refused, errored, or stalled — possibly transient.
    Transient,
    /// Arrived whole and did not decode.
    Unusable,
}
/// How long a peer that rejected, errored, or stalled stays out of the running.
/// Short enough that a peer which was merely offline comes back, long enough
/// that the retry a player makes after a dead stream lands somewhere else.
const FAILED_CANDIDATE_TTL: Duration = Duration::from_secs(30 * 60);
/// How long a specific file at a specific peer stays out after it downloaded
/// completely and then **failed the decode check**.
///
/// This is a different kind of failure from a refusal or a stall, and the
/// 30-minute cooldown above treated them the same. A refusal is about the
/// peer's state right now — busy, queueing, offline — so coming back to it
/// shortly is correct. A file that arrived whole and does not decode is a
/// durable property of *that file*: it will not decode next time either.
///
/// Observed: `Miss You (Bozubuck Remix)` failed verification against peer
/// `dare204` on 2026-10-19 at 00:54, and a retry 68 minutes later — after the
/// 30-minute TTL had lapsed — picked the same peer and the same file and
/// failed identically, 46 ms after resolving. Meanwhile 33 other valid
/// candidates from 16 distinct peers were on offer. A week is effectively "for
/// the life of this process", which is the right horizon: the map is in memory,
/// and the peer's reputation is recorded separately and does persist.
///
/// The key is (recording, peer, filename), so this bars only the one bad copy:
/// the same peer may still serve other recordings, and other peers may still
/// serve this one.
const UNUSABLE_CANDIDATE_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// Readable bytes a racing peer must produce before it is given the client.
/// Soulseek peers advertise a free slot and then queue, reject, or crawl, so an
/// offer is not evidence that a transfer will start.
const RESPONSIVE_BYTES: u64 = 64 * 1024;

/// Read size for a growing transfer, and the reader's reusable buffer size.
const CHUNK_BYTES: usize = 64 * 1024;

/// Grace before a transfer's average throughput is held against it. Long enough
/// that a peer's slow handshake and slskd's first flush are not mistaken for a
/// peer that cannot keep up with playback.
const RATE_GRACE: Duration = Duration::from_secs(10);

/// Multiple of a recording's real-time bitrate a peer must sustain.
///
/// Exactly 1.0, and not a safety margin below it: a peer that delivers the
/// recording more slowly than it plays cannot support progressive playback at
/// all. A fraction here looks lenient but guarantees stutter — a peer at 0.7×
/// never stalls, so it was kept, and the player underran forever. The bar is
/// low in absolute terms (a 24 MB, four-minute FLAC needs only ~96 KiB/s), so
/// healthy peers are nowhere near it.
const RATE_FLOOR: f64 = 1.0;

/// Longest the reader will withhold bytes while rebuilding a lead. Past this it
/// serves whatever has arrived: a trickle beats a long silence, and a peer that
/// genuinely cannot keep up is retired by the rate floor anyway.
const REBUILD_LIMIT: Duration = Duration::from_secs(3);

/// Lead to rebuild after the reader catches the write head, as a fraction of the
/// configured prebuffer.
const REBUILD_FRACTION: u64 = 4;

/// Hard ceiling on the prebuffer, however long the configured lead is. It is
/// held in memory per in-flight request, and a lossless recording's bitrate must
/// not turn a generous setting into tens of megabytes per listener.
const PREBUFFER_CEILING: u64 = 8 * 1024 * 1024;

/// Half-life of a remembered peer outcome. A peer that was broken a fortnight
/// ago is close to unknown again, so a bad night never bans anyone for good.
const PEER_HALF_LIFE_SECS: f64 = 7.0 * 24.0 * 60.0 * 60.0;

/// Peers remembered on disk. Bounded so the book cannot grow without limit;
/// the least recently seen are forgotten first.
const PEER_BOOK_CAPACITY: usize = 4096;

/// Peer reputation per addon, loaded from `<cache_dir>/peers.json` on first use.
static PEER_BOOKS: LazyLock<tokio::sync::Mutex<HashMap<Uuid, PeerBook>>> =
    LazyLock::new(Default::default);

/// Ceiling on concurrent Soulseek acquisitions. slskd has its own download slot
/// limit; this keeps a playlist prefetch from monopolising it.
static ACQUIRE_SLOTS: std::sync::LazyLock<tokio::sync::Semaphore> =
    std::sync::LazyLock::new(|| tokio::sync::Semaphore::new(4));

// ---------------------------------------------------------------------------
// Preset
// ---------------------------------------------------------------------------

pub struct SlskdPreset;

inventory::submit! {
    AddonPresetRegistration(|| Box::new(SlskdPreset))
}

impl AddonPreset for SlskdPreset {
    fn id(&self) -> &'static str {
        "slskd"
    }

    fn metadata(&self) -> AddonMetadata {
        AddonMetadata {
            id: "slskd".to_string(),
            display_name: "Soulseek (slskd)".to_string(),
            description: "Acquire and verify music through a local slskd instance, then persist it for repeat playback and optionally share it with Soulseek peers.".to_string(),
            icon: None,
            supported_resources: vec![AddonMetadata::simple_resource(ResourceType::Stream)],
            supported_types: vec![MediaKind::Track],
            supported_resources_user: vec![ResourceType::Stream],
            supported_types_user: vec![MediaKind::Track],
            options: vec![
                AddonOption {
                    id: "url".to_string(),
                    name: "slskd URL".to_string(),
                    description: Some("Base URL of the slskd web API.".to_string()),
                    required: true,
                    default: Some(serde_json::Value::String(
                        "http://localhost:5030".to_string(),
                    )),
                    kind: AddonOptionType::Url,
                },
                AddonOption {
                    id: "api_key".to_string(),
                    name: "API key".to_string(),
                    description: Some(
                        "An slskd API key with the `readwrite` role.".to_string(),
                    ),
                    required: true,
                    default: None,
                    kind: AddonOptionType::Password,
                },
                AddonOption {
                    id: "download_dir".to_string(),
                    name: "Completed download directory".to_string(),
                    description: Some("slskd's `directories.downloads` path as this server sees it. Requires the batch API; use a shared writable volume.".to_string()),
                    required: true,
                    default: None,
                    kind: AddonOptionType::String,
                },
                AddonOption {
                    id: "shared_music_dir".to_string(),
                    name: "Shared music directory".to_string(),
                    description: Some("Optional comma-separated permanent cache directories inside slskd shared folders. Acquired music is indexed for other Soulseek users; the directory with most free space is used.".to_string()),
                    required: false,
                    default: None,
                    kind: AddonOptionType::String,
                },
                AddonOption {
                    id: "formats".to_string(),
                    name: "Preferred formats".to_string(),
                    description: Some(
                        "Comma-separated extensions, best first.".to_string(),
                    ),
                    required: false,
                    default: Some(serde_json::Value::String(
                        "flac,m4a,mp3,ogg,opus".to_string(),
                    )),
                    kind: AddonOptionType::String,
                },
                AddonOption {
                    id: "min_bitrate".to_string(),
                    name: "Minimum bitrate (kbps)".to_string(),
                    description: Some(
                        "Reject lossy files below this bitrate. 0 disables the check."
                            .to_string(),
                    ),
                    required: false,
                    default: Some(serde_json::Value::from(192)),
                    kind: AddonOptionType::Number {
                        min: Some(0),
                        max: Some(3000),
                    },
                },
                AddonOption {
                    id: "acquire_timeout_secs".to_string(),
                    name: "Acquisition timeout (seconds)".to_string(),
                    description: Some("Total budget for search plus transfer. The caller's own stream timeout still applies.".to_string()),
                    required: false,
                    default: Some(serde_json::Value::from(40)),
                    kind: AddonOptionType::Number {
                        min: Some(5),
                        max: Some(300),
                    },
                },
                AddonOption {
                    id: "hedge_delay_ms".to_string(),
                    name: "Peer hedge delay (ms)".to_string(),
                    description: Some("Delay before starting additional peers in isolated batch directories.".to_string()),
                    required: false,
                    default: Some(serde_json::Value::from(150)),
                    kind: AddonOptionType::Number {
                        min: Some(0),
                        max: Some(30000),
                    },
                },
                AddonOption {
                    id: "max_peers".to_string(),
                    name: "Maximum peers per track".to_string(),
                    description: Some(
                        "Maximum concurrent candidates per track."
                            .to_string(),
                    ),
                    required: false,
                    default: Some(serde_json::Value::from(3)),
                    kind: AddonOptionType::Number {
                        min: Some(1),
                        max: Some(8),
                    },
                },
                AddonOption {
                    id: "prebuffer_seconds".to_string(),
                    name: "Playback lead (seconds)".to_string(),
                    description: Some("Seconds of audio to buffer before answering the first request for a still-downloading track. Higher resists peer hiccups; lower starts sooner. Never waits for more than the client asked for.".to_string()),
                    required: false,
                    default: Some(serde_json::Value::from(10)),
                    kind: AddonOptionType::Number {
                        min: Some(0),
                        max: Some(120),
                    },
                },
                AddonOption {
                    id: "stall_timeout_secs".to_string(),
                    name: "Peer stall timeout (seconds)".to_string(),
                    description: Some("How long a playing transfer may deliver no new bytes before the peer is abandoned and retired. Lower recovers faster; higher tolerates a peer's upload queue.".to_string()),
                    required: false,
                    default: Some(serde_json::Value::from(20)),
                    kind: AddonOptionType::Number {
                        min: Some(3),
                        max: Some(300),
                    },
                },
            ],
        }
    }

    fn from_cfg(
        &self,
        addon_id: Uuid,
        cfg: &serde_json::Value,
        config: &crate::Config,
    ) -> Result<AddonCapabilities> {
        let base_url = cfg["url"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("http://localhost:5030")
            .trim_end_matches('/')
            .to_string();
        let api_key = cfg["api_key"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("slskd: 'api_key' is required"))?
            .to_string();
        let download_dir = cfg["download_dir"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("slskd: 'download_dir' is required"))?;
        let formats = cfg["formats"]
            .as_str()
            .filter(|s| {
                !s.trim()
                    .is_empty()
            })
            .unwrap_or("flac,m4a,mp3,ogg,opus")
            .split(',')
            .map(|s| {
                s.trim()
                    .trim_start_matches('.')
                    .to_lowercase()
            })
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>();

        let addon = Arc::new(SlskdAddon {
            addon_id,
            cache_dir: config
                .data_dir
                .join("music/slskd"),
            shared_music_dirs: cfg["shared_music_dir"]
                .as_str()
                .into_iter()
                .flat_map(|value| value.split(','))
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
                .collect(),
            max_bytes: config.music_cache_entry_bytes,
            client: super::make_http_client(config),
            base_url,
            api_key,
            download_dir: PathBuf::from(download_dir),
            formats,
            min_bitrate: number(cfg, "min_bitrate", 192),
            acquire_timeout: Duration::from_secs(
                number(cfg, "acquire_timeout_secs", 40).clamp(5, 300) as u64,
            ),
            hedge_delay: Duration::from_millis(
                number(cfg, "hedge_delay_ms", 150).clamp(0, 30_000) as u64,
            ),
            max_peers: number(cfg, "max_peers", 3).clamp(1, 8) as usize,
            stall_timeout: Duration::from_secs(
                number(cfg, "stall_timeout_secs", 20).clamp(3, 300) as u64,
            ),
            prebuffer_seconds: number(cfg, "prebuffer_seconds", 10).clamp(0, 120)
                as u64,
        });
        Ok(AddonCapabilities {
            kind: Some(addon.clone()),
            stream: Some(addon),
            ..Default::default()
        })
    }
}

fn number(cfg: &serde_json::Value, key: &str, default: i64) -> i64 {
    cfg.get(key)
        .and_then(|value| {
            value
                .as_i64()
                .or_else(|| {
                    value
                        .as_str()
                        .and_then(|s| {
                            s.trim()
                                .parse()
                                .ok()
                        })
                })
        })
        .unwrap_or(default)
}

// ---------------------------------------------------------------------------
// slskd web API
// ---------------------------------------------------------------------------

/// slskd's own view of its Soulseek session, from `/application`.
///
/// The local API keeps answering perfectly while the *Soulseek* session is
/// disconnected or still logging in, so this is the only way to tell "this
/// recording has no peers" apart from "we are not on the network right now".
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ApplicationState {
    #[serde(default)]
    server: ServerSession,
    /// slskd's own reconnect schedule. Lets a caller distinguish "down but a
    /// retry is due in two seconds" from "down and nothing is going to fix it".
    #[serde(default)]
    connection_watchdog: WatchdogSession,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct ServerSession {
    #[serde(default)]
    state: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct WatchdogSession {
    /// False both when the session is healthy and when it was deliberately
    /// taken down (manual disconnect, kicked by another login). In the latter
    /// case no amount of waiting helps.
    #[serde(default)]
    is_attempting_connection: bool,
    /// When the next `ConnectAsync` is scheduled. Absent while an attempt is
    /// actually in flight.
    #[serde(default)]
    next_attempt_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl ServerSession {
    /// slskd reports a comma-separated set, e.g. `Connected, LoggedIn` or the
    /// useless-for-searching `Connected, LoggingIn`.
    fn is_logged_in(&self) -> bool {
        self.state
            .split(',')
            .any(|flag| {
                flag.trim()
                    .eq_ignore_ascii_case("LoggedIn")
            })
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SearchState {
    #[serde(default)]
    state: String,
    #[serde(default)]
    ended_at: Option<serde_json::Value>,
    #[serde(default)]
    response_count: usize,
}

impl SearchState {
    fn is_complete(&self) -> bool {
        self.state
            .starts_with("Completed")
            && self
                .ended_at
                .is_some()
    }
}

#[derive(Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
struct SearchResponse {
    username: String,
    #[serde(default)]
    has_free_upload_slot: bool,
    #[serde(default)]
    upload_speed: i64,
    #[serde(default)]
    queue_length: i64,
    #[serde(default)]
    files: Vec<SearchFile>,
}

#[derive(Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
struct SearchFile {
    filename: String,
    #[serde(default)]
    size: i64,
    /// Duration in seconds, when the peer reports it.
    #[serde(default)]
    length: Option<i64>,
    #[serde(default)]
    bit_rate: Option<i64>,
    #[serde(default)]
    bit_depth: Option<i64>,
    #[serde(default)]
    sample_rate: Option<i64>,
    #[serde(default)]
    is_locked: bool,
}

#[derive(Deserialize)]
struct Batch {
    #[serde(default)]
    transfers: Vec<Transfer>,
}

// Registered before enqueue so cancellation during an HTTP request also cleans
// up server-side transfers. Only our unique batch is ever touched.
struct BatchGuard {
    addon: SlskdAddon,
    id: Uuid,
    username: String,
    armed: bool,
}
impl BatchGuard {
    fn new(addon: SlskdAddon, id: Uuid, username: String) -> Self {
        Self {
            addon,
            id,
            username,
            armed: true,
        }
    }

    /// Hand cancellation to someone else. The racing starter holds a guard per
    /// peer so losers are cancelled on drop; the winner's transfer must survive
    /// into the background worker, which registers its own guard.
    fn disarm(&mut self) {
        self.armed = false;
    }
}
impl Drop for BatchGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let addon = self
            .addon
            .clone();
        let id = self.id;
        let username = self
            .username
            .clone();
        tokio::spawn(async move {
            // Enqueue may still be completing when its client future is dropped.
            for delay in [0, 500, 2000, 5000, 10000, 20000] {
                tokio::time::sleep(Duration::from_millis(delay)).await;
                if let Ok(batch) = addon
                    .get::<Batch>(&format!("/transfers/downloads/batches/{id}"))
                    .await
                {
                    for transfer in batch.transfers {
                        let _ = addon
                            .send(
                                reqwest::Method::DELETE,
                                &format!(
                                    "/transfers/downloads/{}/{}?remove=true",
                                    urlencoding::encode(&username),
                                    transfer.id
                                ),
                                None,
                            )
                            .await;
                    }
                }
            }
            let staging = addon
                .download_dir
                .join(format!("remux-acquire/{id}"));
            // Never silent: a cleanup that cannot run leaks a full-size copy of
            // every recording, and a leak nobody is told about grows until the
            // disk does.
            if let Err(error) = tokio::fs::remove_dir_all(&staging).await
                && staging.exists()
            {
                warn!(
                    %error,
                    path = %staging.display(),
                    "could not remove the Soulseek staging directory"
                );
            }
        });
    }
}

struct SearchGuard {
    addon: SlskdAddon,
    id: Uuid,
}
impl Drop for SearchGuard {
    fn drop(&mut self) {
        let addon = self
            .addon
            .clone();
        let id = self.id;
        tokio::spawn(async move {
            // Deleting a live search races slskd's asynchronous response
            // callback, which can still be persisting its final state. Wait
            // for completion before removing the record.
            let path = format!("/searches/{id}?includeResponses=false");
            let discovery_deadline = Instant::now() + Duration::from_secs(5);
            let mut found = false;
            while Instant::now() < discovery_deadline {
                if let Ok(state) = addon
                    .get::<SearchState>(&path)
                    .await
                {
                    found = true;
                    if state.is_complete() {
                        let _ = addon
                            .send(
                                reqwest::Method::DELETE,
                                &format!("/searches/{id}"),
                                None,
                            )
                            .await;
                        return;
                    }
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            if !found {
                return;
            }

            let completion_deadline = Instant::now() + Duration::from_secs(90);
            while Instant::now() < completion_deadline {
                tokio::time::sleep(Duration::from_millis(500)).await;
                if let Ok(state) = addon
                    .get::<SearchState>(&path)
                    .await
                {
                    if state.is_complete() {
                        let _ = addon
                            .send(
                                reqwest::Method::DELETE,
                                &format!("/searches/{id}"),
                                None,
                            )
                            .await;
                        return;
                    }
                }
            }
        });
    }
}

#[derive(Deserialize, Clone)]
#[serde(rename_all = "camelCase")]
struct Transfer {
    id: String,
    filename: String,
    #[serde(default)]
    state: String,
    #[serde(default)]
    bytes_transferred: i64,
    #[serde(default)]
    incomplete_filename: Option<PathBuf>,
    #[serde(default)]
    local_filename: Option<PathBuf>,
}

impl Transfer {
    fn succeeded(&self) -> bool {
        self.state == "Completed, Succeeded"
    }

    /// A transfer that will never deliver bytes: the peer rejected or cancelled
    /// it, or it errored out. Distinguished from "queued" so a peer that is
    /// merely slow is given its hedge window rather than abandoned instantly.
    fn failed(&self) -> bool {
        self.state
            .starts_with("Completed")
            && !self.succeeded()
    }
}

fn verified_info(
    candidate: Candidate,
    path: PathBuf,
    probe: crate::api::MediaSourceInfo,
) -> StreamInfo {
    StreamInfo {
        descriptor: StreamDescriptor::Local(path),
        name: Some(format!(
            "Soulseek · {}",
            candidate
                .extension
                .to_uppercase()
        )),
        description: Some(format!("via {}", candidate.username)),
        filename: Some(
            candidate
                .filename
                .rsplit(['\\', '/'])
                .next()
                .unwrap_or(&candidate.filename)
                .to_string(),
        ),
        duration: probe
            .run_time_ticks
            .map(|ticks| ticks / 10_000_000),
        size: Some(candidate.size),
        probe_data: Some(probe),
        ..Default::default()
    }
}

#[derive(Clone)]
pub struct SlskdAddon {
    addon_id: Uuid,
    cache_dir: PathBuf,
    shared_music_dirs: Vec<PathBuf>,
    max_bytes: u64,
    client: reqwest::Client,
    base_url: String,
    api_key: String,
    download_dir: PathBuf,
    formats: Vec<String>,
    min_bitrate: i64,
    acquire_timeout: Duration,
    hedge_delay: Duration,
    max_peers: usize,
    stall_timeout: Duration,
    prebuffer_seconds: u64,
}

impl SlskdAddon {
    /// Retire a peer that can no longer serve this recording.
    ///
    /// Marking the candidate failed is not enough on its own: `get_streams`
    /// answers from [`ACTIVE_ACQUISITIONS`] before it ever consults the failed
    /// list, so a dead in-flight descriptor has to go too. Otherwise every
    /// retry for the lifetime of the background worker replays the same stalled
    /// transfer, which is what turned one bad peer into a track that could
    /// never be played.
    async fn retire_candidate(
        &self,
        batch_id: Uuid,
        key: Uuid,
        username: &str,
        filename: &str,
    ) {
        self.mark_candidate_failed(key, username, filename)
            .await;
        let mut active = ACTIVE_ACQUISITIONS
            .lock()
            .await;
        let stale = matches!(
            active.get(&key).map(|info| &info.descriptor),
            Some(StreamDescriptor::SlskdGrowing { batch_id: live, .. }) if *live == batch_id
        );
        if stale {
            active.remove(&key);
        }
    }

    /// Remember how a peer behaved, and schedule the book to be written back.
    ///
    /// Writes are coalesced: a track can produce several outcomes in a second
    /// and the book is rewritten whole.
    async fn record_peer(&self, username: &str, outcome: PeerOutcome) {
        let path = self
            .cache_dir
            .join("peers.json");
        let mut books = PEER_BOOKS
            .lock()
            .await;
        let book = match books.entry(self.addon_id) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(PeerBook::load(path).await)
            }
        };
        book.record(username, outcome, unix_now());
        if book.flushing {
            return;
        }
        book.flushing = true;
        let addon_id = self.addon_id;
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let mut books = PEER_BOOKS
                .lock()
                .await;
            if let Some(book) = books.get_mut(&addon_id) {
                book.flush()
                    .await;
                book.flushing = false;
            }
        });
    }

    /// Ranking tier and measured throughput per peer, for the usernames given.
    async fn peer_history(&self, usernames: &[String]) -> HashMap<String, (u8, u64)> {
        let path = self
            .cache_dir
            .join("peers.json");
        let mut books = PEER_BOOKS
            .lock()
            .await;
        let book = match books.entry(self.addon_id) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(PeerBook::load(path).await)
            }
        };
        let now = unix_now();
        usernames
            .iter()
            .filter_map(|username| {
                let record = book
                    .peers
                    .get(username)?;
                Some((
                    username.clone(),
                    (record.tier(now), record.rate),
                ))
            })
            .collect()
    }

    async fn mark_candidate_failed(&self, key: Uuid, username: &str, filename: &str) {
        let now = Instant::now();
        let mut failed = FAILED_CANDIDATES
            .lock()
            .await;
        failed.retain(|_, (expires, _)| *expires > now);
        failed.insert(
            (key, username.to_owned(), filename.to_owned()),
            (now + FAILED_CANDIDATE_TTL, FailedKind::Transient),
        );
    }

    /// Bar one file at one peer for [`UNUSABLE_CANDIDATE_TTL`] after it
    /// downloaded completely and failed verification.
    async fn mark_candidate_unusable(&self, key: Uuid, username: &str, filename: &str) {
        let now = Instant::now();
        let mut failed = FAILED_CANDIDATES
            .lock()
            .await;
        failed.retain(|_, (expires, _)| *expires > now);
        failed.insert(
            (key, username.to_owned(), filename.to_owned()),
            (now + UNUSABLE_CANDIDATE_TTL, FailedKind::Unusable),
        );
    }

    /// How this candidate last failed for this recording, if it did.
    async fn candidate_failure(
        &self,
        key: Uuid,
        candidate: &Candidate,
    ) -> Option<FailedKind> {
        let now = Instant::now();
        let mut failed = FAILED_CANDIDATES
            .lock()
            .await;
        failed.retain(|_, (expires, _)| *expires > now);
        failed
            .get(&(
                key,
                candidate
                    .username
                    .clone(),
                candidate
                    .filename
                    .clone(),
            ))
            .map(|(_, kind)| *kind)
    }

    async fn candidate_is_failed(&self, key: Uuid, candidate: &Candidate) -> bool {
        self.candidate_failure(key, candidate)
            .await
            .is_some()
    }

    fn url(&self, path: &str) -> String {
        format!("{}/api/v0{path}", self.base_url)
    }

    async fn get<T: serde::de::DeserializeOwned>(&self, path: &str) -> Result<T> {
        let response = self
            .client
            .get(self.url(path))
            .header("X-API-Key", &self.api_key)
            .send()
            .await
            .map_err(|e| e.without_url())?;
        let status = response.status();
        anyhow::ensure!(status.is_success(), "slskd responded {status}");
        response
            .json()
            .await
            .map_err(|e| {
                e.without_url()
                    .into()
            })
    }

    async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<()> {
        let mut request = self
            .client
            .request(method, self.url(path))
            .header("X-API-Key", &self.api_key);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request
            .send()
            .await
            .map_err(|e| e.without_url())?;
        let status = response.status();
        anyhow::ensure!(status.is_success(), "slskd responded {status}");
        Ok(())
    }

    /// Collect a small candidate pool, ending early when preferred free-slot
    /// files are available. Reserve the rest of the budget for acquisition.
    /// Wait for slskd's Soulseek session to be usable before searching.
    ///
    /// A search started while the session is down fails with "the server
    /// connection must be connected and logged in" (slskd answers HTTP 409),
    /// which reached the player as "this recording does not exist": the addon
    /// reported no streams and the track was unavailable for a reason that had
    /// nothing to do with the track. The session genuinely does drop — the
    /// Soulseek server throttles a client that searches too hard and slskd then
    /// reconnects with an escalating backoff — so this silently broke *all*
    /// music for minutes at a time. Measured on 2026-10-11, 129 of that day's
    /// 140 track failures fell inside the one hour that held 11 disconnects.
    ///
    /// A relogin is normally seconds, so wait rather than failing at once — but
    /// wait against slskd's *own* reconnect schedule rather than a fixed window.
    /// `/application` reports whether the watchdog is attempting a reconnect and
    /// when the next attempt is due, which separates the three cases a fixed
    /// wait conflates: a retry due imminently (wait for it), a retry due past
    /// anything we can wait for (fail now), and nothing reconnecting at all
    /// because the session was deliberately taken down (fail now). The old flat
    /// 5 s wait was shorter than a backed-off retry interval, so it reliably
    /// expired just before the attempt that would have fixed it.
    ///
    /// If the session is still down when the useful window closes, return an
    /// error so the addon is recorded unhealthy instead of indistinguishably
    /// empty. A `/application` read that itself fails is not treated as a
    /// verdict — fall through and let the search attempt report the real
    /// problem.
    async fn await_session(&self, deadline: Instant) -> Result<()> {
        /// Longest this will hold one request waiting for a relogin. The addon's
        /// own budget is larger (60 s in production) and would otherwise let a
        /// single track sit on a spinner for the whole of it.
        const MAX_SESSION_WAIT: Duration = Duration::from_secs(25);
        /// Allowance for the TCP connect plus the login handshake after a
        /// scheduled attempt fires. Measured at ~8 s on a cold start here.
        const LOGIN_GRACE: Duration = Duration::from_secs(10);

        let ceiling = deadline.min(Instant::now() + MAX_SESSION_WAIT);
        let mut state = String::new();
        loop {
            let watchdog = match self
                .get::<ApplicationState>("/application")
                .await
            {
                Ok(application) => {
                    if application
                        .server
                        .is_logged_in()
                    {
                        return Ok(());
                    }
                    state = application
                        .server
                        .state;
                    application.connection_watchdog
                }
                // A `/application` read that itself fails is not a verdict about
                // the session; let the search attempt report the real problem.
                Err(_) => return Ok(()),
            };

            // Nothing is trying to reconnect: a manual disconnect, or a login
            // kicked from elsewhere. Waiting cannot help, so report it now
            // rather than spending the budget.
            if !watchdog.is_attempting_connection {
                anyhow::bail!(
                    "slskd is not logged in to Soulseek and is not reconnecting (state: {state})"
                );
            }

            // Wait only as long as slskd's own schedule says is useful. With the
            // backoff capped at a minute a retry is usually due within seconds,
            // but if the next attempt lands past what we can wait for, failing
            // immediately is honest and lets the circuit breaker take over.
            let now = Instant::now();
            let usable_until = match watchdog.next_attempt_at {
                Some(at) => {
                    let until_attempt = (at - chrono::Utc::now())
                        .to_std()
                        .unwrap_or(Duration::ZERO);
                    now + until_attempt + LOGIN_GRACE
                }
                // An attempt is in flight; give it the handshake allowance.
                None => now + LOGIN_GRACE,
            };
            if usable_until > ceiling {
                anyhow::bail!(
                    "slskd is not logged in to Soulseek and its next attempt is too far out \
                     (state: {state})"
                );
            }
            if now >= ceiling {
                anyhow::bail!("slskd is not logged in to Soulseek (state: {state})");
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    async fn search(
        &self,
        query: &str,
        media: &db::Media,
        artist: Option<&str>,
        deadline: Instant,
    ) -> Result<Vec<Candidate>> {
        let search_id = Uuid::new_v4();
        let _cleanup = SearchGuard {
            addon: self.clone(),
            id: search_id,
        };
        self.send(
            reqwest::Method::POST,
            "/searches",
            Some(serde_json::json!({
                "id": search_id.to_string(),
                "searchText": query,
            })),
        )
        .await
        .context("start slskd search")?;

        let path = format!("/searches/{search_id}");
        // slskd only returns the collected response objects after a search is
        // stopped or naturally completes. Polling `includeResponses=true`
        // while it is running yields an empty list even though responseCount
        // is increasing, so waiting for a full Soulseek timeout can burn the
        // entire playback budget. Stop as soon as a useful sample has arrived.
        // A larger response sample makes advertised throughput rankings less
        // sensitive to the first few slow or queued peers.
        const RESPONSE_TARGET: usize = 32;
        // Popular files reach eight responses quickly, while rare recordings
        // may have only one or two peers. Give those searches enough time to
        // find an offer before ending collection; queue prefetch hides this
        // discovery window from playback when items are queued in advance.
        const COLLECTION_WINDOW: Duration = Duration::from_millis(750);
        const FINALIZE_WINDOW: Duration = Duration::from_millis(250);
        // Measured against the live network, response arrival is bursty and
        // 750 ms sits right at the knee: the same query can hold 0 responses at
        // 750 ms and 43 at 3 s. Ending collection on the window alone therefore
        // reported a well-seeded recording as unavailable at random, which is
        // what made *some* songs fail while the rest played — and it did so
        // with almost all of `acquire_timeout` (60 s in production) unspent.
        // The title, artist and duration filters reject most of what peers
        // offer, so a handful of responses is also routinely too thin to
        // contain the recording at all. Keep collecting past the window while
        // the sample is below this floor; a search that is already over it
        // stops exactly as before, so the common case gains no latency.
        // Counted in **responses**, which is not the same thing as usable
        // offers, and that mismatch was the whole problem. The filters below
        // reject most of what peers send: measured on a well-seeded track,
        // 264 responses carried 4,244 files, of which 105 matched the title
        // and **33** survived every filter — roughly one usable candidate per
        // eight responses. A floor of 8 therefore stopped collection at about
        // *one* candidate, and the instant the eighth response landed the
        // window closed. A pool of one is a pool with no failover, on a
        // network where 14.4% of transfers end Cancelled/Rejected/Errored, so
        // a single bad peer meant the track simply failed — repeatably, since
        // the same peer kept winning the race.
        //
        // Measured directly on `Miss You (Bozubuck Remix)`:
        //   750 ms window  -> 1 response,  1 candidate,  1 peer
        //   4.75 s window  -> 16 responses, 16 candidates, 16 peers
        //
        // 24 is chosen to clear ~3 candidates at that observed ratio, which is
        // enough for the race and one failover. It costs nothing in the common
        // case: `RESPONSE_TARGET` still ends collection the moment 32
        // responses have arrived, which a popular track reaches in well under
        // the window, and a thin search was already allowed to run to
        // `THIN_SAMPLE_EXTENSION`.
        const MIN_RESPONSE_SAMPLE: usize = 24;
        const THIN_SAMPLE_EXTENSION: Duration = Duration::from_secs(4);
        let started = Instant::now();
        let search_deadline = deadline.min(started + COLLECTION_WINDOW);
        let thin_sample_deadline =
            deadline.min(started + COLLECTION_WINDOW + THIN_SAMPLE_EXTENSION);
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let state: SearchState = self
                .get(&path)
                .await?;
            if state.is_complete() {
                break;
            }
            let collect_until = if state.response_count < MIN_RESPONSE_SAMPLE {
                thin_sample_deadline
            } else {
                search_deadline
            };
            if state.response_count >= RESPONSE_TARGET
                || Instant::now() >= collect_until
            {
                // PUT stops collection but preserves the responses. DELETE here
                // races slskd's response writer and can corrupt its search state.
                if let Err(stop_error) = self
                    .send(reqwest::Method::PUT, &path, None)
                    .await
                {
                    // The search can naturally complete between the status read
                    // and PUT. Treat that race as success only when it is
                    // confirmed terminal; otherwise preserve the API failure.
                    let state: SearchState = self
                        .get(&path)
                        .await
                        .context("read slskd search after stop error")?;
                    anyhow::ensure!(
                        state.is_complete(),
                        "stop slskd search: {stop_error:#}"
                    );
                }
                let finalize_deadline = Instant::now() + FINALIZE_WINDOW;
                loop {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                    let state: SearchState = self
                        .get(&path)
                        .await?;
                    if state.is_complete() || Instant::now() >= finalize_deadline {
                        break;
                    }
                }
                break;
            }
        }
        let responses: Vec<SearchResponse> = self
            .get(&format!("{path}/responses"))
            .await
            .context("read slskd search responses")?;
        Ok(self.candidates(&responses, media, artist))
    }

    /// Rank the offered files. Honor the configured format preference, then
    /// favor available slots, shorter queues, and the best advertised transfer
    /// time. This keeps a high bitrate peer from winning with a huge file when a
    /// smaller lossless copy can start playing sooner.
    fn candidates(
        &self,
        responses: &[SearchResponse],
        media: &db::Media,
        artist: Option<&str>,
    ) -> Vec<Candidate> {
        let titles = music_title_variants(&media.title);
        if titles.is_empty() {
            return Vec::new();
        }
        let artist = artist
            .map(normalize_filename_identity)
            .filter(|value| !value.is_empty());
        let mut funnel = Funnel::default();
        let mut candidates: Vec<Candidate> = Vec::new();
        for response in responses {
            for file in &response.files {
                funnel.files += 1;
                match self.candidate(response, file, media, &titles, artist.as_deref()) {
                    Ok(candidate) => candidates.push(candidate),
                    Err(reason) => funnel.reject(reason),
                }
            }
        }
        let peers: std::collections::HashSet<&str> = candidates
            .iter()
            .map(|candidate| {
                candidate
                    .username
                    .as_str()
            })
            .collect();
        // One line per search, at info because a thin pool is the single most
        // useful fact when a track "does not exist": a `candidates` of 0 or 1
        // says the pool collapsed, and the reject counts say which filter ate
        // it. `peers` matters separately — several offers from one peer are
        // still no failover.
        info!(
            responses = responses.len(),
            files = funnel.files,
            candidates = candidates.len(),
            peers = peers.len(),
            rejected_unusable = funnel.unusable,
            rejected_format = funnel.format,
            rejected_bitrate = funnel.bitrate,
            rejected_title = funnel.title,
            rejected_duration = funnel.duration,
            title = %media.title,
            "Soulseek candidate funnel"
        );
        candidates.sort_by_key(|candidate| {
            (
                candidate.format_rank,
                !candidate.free_slot,
                candidate.queue_length,
                candidate.transfer_cost(),
                -candidate.quality_rank,
                -candidate.upload_speed,
            )
        });
        candidates
    }

    /// Why an offered file was not usable.
    ///
    /// Tallied into one log line per search. Before this existed, a search that
    /// found nothing logged nothing at all — `get_streams` returned
    /// `Ok(vec![])` and the track simply read as "does not exist" — so every
    /// investigation meant reimplementing this filter chain in Python against
    /// the live slskd API to find out which filter had eaten the pool. Two
    /// separate audits did exactly that. The counts make the funnel readable
    /// from the log instead.
    fn candidate(
        &self,
        response: &SearchResponse,
        file: &SearchFile,
        media: &db::Media,
        titles: &[String],
        artist: Option<&str>,
    ) -> std::result::Result<Candidate, Reject> {
        if file.is_locked || file.size <= 0 || file.size as u64 > self.max_bytes {
            return Err(Reject::Unusable);
        }
        let extension = extension_of(&file.filename).ok_or(Reject::Format)?;
        let format_rank = self
            .formats
            .iter()
            .position(|format| *format == extension)
            .ok_or(Reject::Format)?;

        // A lossy file below the floor is worse than the local silence it would
        // replace, and it would also be cached forever.
        if is_lossy(&extension)
            && self.min_bitrate > 0
            && file
                .bit_rate
                .is_some_and(|rate| rate < self.min_bitrate)
        {
            return Err(Reject::Bitrate);
        }

        if !matches_recording_variants(&file.filename, titles, artist) {
            return Err(Reject::Title);
        }

        // The peer's own duration claim is free to check and rules out a remix,
        // a live take, or a whole-album file pretending to be one track. The
        // decode check after download verifies integrity and duration, not identity.
        if let (Some(expected), Some(actual)) = (
            media
                .runtime
                .filter(|value| *value > 0),
            file.length
                .filter(|value| *value > 0),
        ) && (expected - actual).abs() > 5
        {
            return Err(Reject::Duration);
        }

        Ok(Candidate {
            username: response
                .username
                .clone(),
            filename: file
                .filename
                .clone(),
            size: file.size,
            format_rank,
            free_slot: response.has_free_upload_slot,
            queue_length: response.queue_length,
            upload_speed: response.upload_speed,
            quality_rank: file
                .bit_depth
                .unwrap_or(0)
                * 1_000_000
                + file
                    .sample_rate
                    .unwrap_or(0),
            extension,
        })
    }

    async fn acquire_one(
        &self,
        candidate: Candidate,
        media: &db::Media,
    ) -> Result<StreamInfo> {
        let id = Uuid::new_v4();
        let _cleanup = BatchGuard::new(
            self.clone(),
            id,
            candidate
                .username
                .clone(),
        );
        let directory = self
            .ensure_staging_dir(id)
            .await;
        let destination = format!("remux-acquire/{id}");
        self.send(
            reqwest::Method::POST,
            "/transfers/downloads/batches",
            Some(serde_json::json!({
                "id": id, "username": candidate.username,
                "files": [{ "filename": candidate.filename, "size": candidate.size }],
                "options": { "destination": destination }
            })),
        )
        .await
        .context("enqueue slskd batch (batch API required)")?;
        loop {
            let batch: Batch = self
                .get(&format!("/transfers/downloads/batches/{id}"))
                .await?;
            let transfer = batch
                .transfers
                .iter()
                .find(|t| t.filename == candidate.filename)
                .context("slskd did not accept the requested file")?;
            anyhow::ensure!(
                !transfer.failed(),
                "Soulseek transfer failed: {}",
                transfer.state
            );
            if transfer.succeeded() {
                // Completion precedes the atomic move into downloads. Scan only
                // our private batch directory; do not reproduce slskd's filename sanitizer.
                if let Ok(mut entries) = tokio::fs::read_dir(&directory).await {
                    while let Some(entry) = entries
                        .next_entry()
                        .await?
                    {
                        if !entry
                            .file_type()
                            .await?
                            .is_file()
                        {
                            continue;
                        }
                        let path = entry.path();
                        anyhow::ensure!(
                            entry
                                .metadata()
                                .await?
                                .len()
                                == candidate.size as u64,
                            "Soulseek size mismatch"
                        );
                        let probe =
                            crate::services::music_cache::verify_complete_audio(
                                &path, media,
                            )
                            .await?;
                        let info = StreamInfo {
                            descriptor: StreamDescriptor::Local(path),
                            name: Some(format!(
                                "Soulseek · {}",
                                candidate
                                    .extension
                                    .to_uppercase()
                            )),
                            description: Some(format!("via {}", candidate.username)),
                            filename: Some(
                                candidate
                                    .filename
                                    .rsplit(['\\', '/'])
                                    .next()
                                    .unwrap_or(&candidate.filename)
                                    .to_string(),
                            ),
                            duration: probe
                                .run_time_ticks
                                .map(|ticks| ticks / 10_000_000),
                            size: Some(candidate.size),
                            probe_data: Some(probe),
                            ..Default::default()
                        };
                        return self
                            .publish(self.cache_key(media), media, info)
                            .await;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Create this batch's staging directory before slskd does, so that Remux
    /// owns it and can clean it up afterwards.
    ///
    /// slskd creates a missing destination itself, as its own user and with its
    /// own umask — `slskd:slskd drwxr-xr-x`. Remux could read the download but
    /// never unlink it, and both cleanup paths ignored their errors, so *every*
    /// acquisition left a full-size copy of the recording in staging forever.
    /// Owning the directory makes the unlink possible regardless of who owns the
    /// file inside it. The share root must be group-writable by the Remux
    /// account for this to work; if it is not, say so once and carry on, because
    /// slskd will still create the directory and the download still plays.
    async fn ensure_staging_dir(&self, id: Uuid) -> PathBuf {
        let path = self
            .download_dir
            .join(format!("remux-acquire/{id}"));
        if let Err(error) = tokio::fs::create_dir_all(&path).await {
            warn!(
                %error,
                path = %path.display(),
                "cannot create the Soulseek staging directory; slskd will own it \
                 and its downloads cannot be cleaned up afterwards"
            );
        }
        path
    }

    /// Enqueue one peer. The guard is returned whether or not the enqueue
    /// succeeded, because slskd may have accepted the batch after the request
    /// future was dropped, and an unguarded batch leaks a server-side transfer.
    async fn start_batch(&self, candidate: &Candidate) -> (BatchGuard, Result<Uuid>) {
        let id = Uuid::new_v4();
        self.ensure_staging_dir(id)
            .await;
        let guard = BatchGuard::new(
            self.clone(),
            id,
            candidate
                .username
                .clone(),
        );
        let started = self
            .send(
                reqwest::Method::POST,
                "/transfers/downloads/batches",
                Some(serde_json::json!({
                    "id": id, "username": candidate.username,
                    "files": [{ "filename": candidate.filename, "size": candidate.size }],
                    "options": { "destination": format!("remux-acquire/{id}") }
                })),
            )
            .await
            .context("enqueue slskd batch (batch API required)")
            .map(|_| id);
        (guard, started)
    }

    /// Start candidates in ranked order, staggered by the hedge delay, and
    /// return the first peer that is actually writing bytes.
    ///
    /// A Soulseek search result proves only that a peer claims to hold the
    /// file. Committing the client to the top-ranked offer meant a peer that
    /// queued us behind its own upload list, rejected the request a moment
    /// later, or trickled at a few KiB/s still became *the* stream: the player
    /// got a `Content-Length` nothing would ever fill. Racing the top
    /// candidates and handing over only a demonstrably live transfer is what
    /// makes a bad peer a sub-second detour instead of a dead track. Losers are
    /// cancelled when their guards drop.
    async fn start_responsive_batch(
        &self,
        candidates: &[Candidate],
        key: Uuid,
        deadline: Instant,
    ) -> Result<(Uuid, Candidate, BatchGuard)> {
        struct Attempt {
            id: Uuid,
            candidate: Candidate,
            guard: BatchGuard,
            bytes: i64,
        }
        let mut attempts: Vec<Attempt> = Vec::new();
        let mut queue = candidates.iter();
        let mut next_start = Instant::now();
        let mut last_error = None;
        loop {
            while attempts.len() < self.max_peers && Instant::now() >= next_start {
                let Some(candidate) = queue.next() else { break };
                let (guard, started) = self
                    .start_batch(candidate)
                    .await;
                match started {
                    Ok(id) => {
                        attempts.push(Attempt {
                            id,
                            candidate: candidate.clone(),
                            guard,
                            bytes: 0,
                        });
                        next_start = Instant::now() + self.hedge_delay;
                    }
                    Err(error) => {
                        self.mark_candidate_failed(
                            key,
                            &candidate.username,
                            &candidate.filename,
                        )
                        .await;
                        last_error = Some(error);
                    }
                }
            }

            let mut winner = None;
            let mut refused = None;
            for index in 0..attempts.len() {
                let id = attempts[index].id;
                let filename = attempts[index]
                    .candidate
                    .filename
                    .clone();
                // A tiny file may complete before it ever reaches the
                // responsive-byte floor, so never demand more than its size.
                let target = RESPONSIVE_BYTES
                    .min(
                        attempts[index]
                            .candidate
                            .size
                            .max(0) as u64,
                    )
                    .max(1);
                let Ok(batch) = self
                    .get::<Batch>(&format!("/transfers/downloads/batches/{id}"))
                    .await
                else {
                    continue;
                };
                let Some(transfer) = batch
                    .transfers
                    .iter()
                    .find(|item| item.filename == filename)
                else {
                    continue;
                };
                if transfer.failed() {
                    refused = Some((
                        index,
                        transfer
                            .state
                            .clone(),
                    ));
                    break;
                }
                if transfer.succeeded() || readable_len(transfer).await >= target {
                    winner = Some(index);
                    break;
                }
                attempts[index].bytes = transfer.bytes_transferred;
            }

            if let Some(index) = winner {
                let attempt = attempts.remove(index);
                // Which peer actually won, and how many were in the running.
                // "Sending first" is what wins this race, and a peer serving a
                // junk file sends immediately — so when a verification failure
                // follows, this line is what shows whether there was anything
                // to fail over to.
                debug!(
                    peer = %attempt.candidate.username,
                    pool = candidates.len(),
                    raced = attempts.len() + 1,
                    "Soulseek peer won the race"
                );
                return Ok((attempt.id, attempt.candidate, attempt.guard));
            }
            if let Some((index, state)) = refused {
                let attempt = attempts.remove(index);
                warn!(
                    peer = %attempt.candidate.username,
                    %state,
                    "Soulseek peer refused the transfer; racing the next candidate"
                );
                self.mark_candidate_failed(
                    key,
                    &attempt
                        .candidate
                        .username,
                    &attempt
                        .candidate
                        .filename,
                )
                .await;
                self.record_peer(
                    &attempt
                        .candidate
                        .username,
                    PeerOutcome::Refused,
                )
                .await;
                // Backfill on the next pass rather than waiting out the hedge
                // delay; the exhaustion and deadline checks below still run.
                next_start = Instant::now();
            }
            if attempts.is_empty()
                && queue
                    .clone()
                    .next()
                    .is_none()
            {
                return Err(last_error.unwrap_or_else(|| {
                    anyhow!("every Soulseek peer refused this recording")
                }));
            }
            if Instant::now() >= deadline {
                // Out of budget. A peer that has at least moved some bytes is
                // worth handing over; one that has moved none is not, and
                // answering with no stream lets the resolver try elsewhere.
                let best = attempts
                    .iter()
                    .enumerate()
                    .filter(|(_, attempt)| attempt.bytes > 0)
                    .max_by_key(|(_, attempt)| attempt.bytes)
                    .map(|(index, _)| index);
                return match best {
                    Some(index) => {
                        let attempt = attempts.remove(index);
                        Ok((attempt.id, attempt.candidate, attempt.guard))
                    }
                    None => Err(anyhow!(
                        "no Soulseek peer started delivering within the acquisition budget"
                    )),
                };
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn finish_started_batch(
        &self,
        id: Uuid,
        candidate: Candidate,
        media: db::Media,
        key: Uuid,
    ) -> Result<StreamInfo> {
        let _cleanup = BatchGuard::new(
            self.clone(),
            id,
            candidate
                .username
                .clone(),
        );
        let directory = self
            .download_dir
            .join(format!("remux-acquire/{id}"));
        loop {
            let batch: Batch = self
                .get(&format!("/transfers/downloads/batches/{id}"))
                .await?;
            let transfer = batch
                .transfers
                .iter()
                .find(|transfer| transfer.filename == candidate.filename)
                .context("slskd did not accept the requested file")?;
            anyhow::ensure!(
                !transfer.failed(),
                "Soulseek transfer failed: {}",
                transfer.state
            );
            if transfer.succeeded() {
                if let Some(path) = transfer
                    .local_filename
                    .as_ref()
                    .filter(|path| path.is_file())
                {
                    anyhow::ensure!(
                        tokio::fs::metadata(path)
                            .await?
                            .len()
                            == candidate.size as u64,
                        "Soulseek size mismatch"
                    );
                    let probe = crate::services::music_cache::verify_complete_audio(
                        path, &media,
                    )
                    .await?;
                    let info = verified_info(candidate, path.to_owned(), probe);
                    return self
                        .publish(key, &media, info)
                        .await;
                }
                if let Ok(mut entries) = tokio::fs::read_dir(&directory).await {
                    while let Some(entry) = entries
                        .next_entry()
                        .await?
                    {
                        if !entry
                            .file_type()
                            .await?
                            .is_file()
                        {
                            continue;
                        }
                        let path = entry.path();
                        anyhow::ensure!(
                            entry
                                .metadata()
                                .await?
                                .len()
                                == candidate.size as u64,
                            "Soulseek size mismatch"
                        );
                        let probe =
                            crate::services::music_cache::verify_complete_audio(
                                &path, &media,
                            )
                            .await?;
                        let info = verified_info(candidate, path, probe);
                        return self
                            .publish(key, &media, info)
                            .await;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn serve_growing(
        &self,
        descriptor: &StreamDescriptor,
        headers: &http::HeaderMap,
    ) -> Result<Response> {
        let StreamDescriptor::SlskdGrowing {
            batch_id,
            cache_key,
            username,
            filename,
            size,
            required_rate,
            ..
        } = descriptor
        else {
            bail!("unsupported slskd stream descriptor");
        };
        let (start, end, status) = if let Some(range) = headers
            .get(http::header::RANGE)
            .and_then(|v| {
                v.to_str()
                    .ok()
            }) {
            let (start, end) = crate::stream::parse_range(range, *size)?;
            (start, end, http::StatusCode::PARTIAL_CONTENT)
        } else {
            (0, size.saturating_sub(1), http::StatusCode::OK)
        };
        let length = end
            .saturating_sub(start)
            .saturating_add(1);
        let filename = filename.clone();
        let content_type = crate::stream::mime_from_path(Path::new(&filename));
        // Seconds of audio to hold before answering, converted to bytes and
        // never more than the client asked for — a tail range probing a FLAC's
        // metadata must not wait for the whole file.
        let prebuffer_bytes = required_rate
            .saturating_mul(self.prebuffer_seconds)
            .min(length)
            .min(PREBUFFER_CEILING);
        let mut reader = GrowingReader::new(
            self.clone(),
            *batch_id,
            *cache_key,
            username.clone(),
            filename,
            *size,
            *required_rate,
            (prebuffer_bytes / REBUILD_FRACTION).max(CHUNK_BYTES as u64),
            start,
        );
        // Build the lead *before* answering, for two reasons.
        //
        // A queued, crawling, or seek-past-the-write-head peer used to be
        // answered with a 200/206 and a `Content-Length` the body could never
        // fill: the player sat on an open connection until it gave up, which is
        // what a listener sees as a track that errors or skips. Failing here
        // instead retires the peer and lets the client's retry land on a
        // different one.
        //
        // And a single chunk is not a buffer. Answering after 64 KiB — half a
        // second of FLAC — leaves the player riding the peer's live throughput,
        // so every dip is an audible gap. Hand it several seconds up front.
        let mut primed: Vec<bytes::Bytes> = Vec::new();
        let mut collected = 0u64;
        while collected < prebuffer_bytes.max(1) && collected < length {
            let Some(chunk) = reader
                .next(length - collected)
                .await
                .context("prime Soulseek stream")?
            else {
                break;
            };
            collected += chunk.len() as u64;
            primed.push(chunk);
        }
        let body_stream: std::pin::Pin<
            Box<
                dyn futures_util::Stream<
                        Item = std::result::Result<bytes::Bytes, std::io::Error>,
                    > + Send,
            >,
        > = Box::pin(async_stream::try_stream! {
            let mut remaining = length - collected;
            for chunk in primed {
                yield chunk;
            }
            while remaining > 0 {
                let Some(chunk) = reader.next(remaining).await? else { break };
                remaining -= chunk.len() as u64;
                yield chunk;
            }
        });
        let body = Body::from_stream(body_stream);
        let mut response = Response::builder()
            .status(status)
            .header(http::header::CONTENT_TYPE, content_type)
            .header(http::header::CONTENT_LENGTH, length)
            .header(http::header::ACCEPT_RANGES, "bytes");
        if status == http::StatusCode::PARTIAL_CONTENT {
            response = response.header(
                http::header::CONTENT_RANGE,
                format!("bytes {start}-{end}/{size}"),
            );
        }
        Ok(response
            .body(body)
            .unwrap())
    }

    async fn acquire(
        &self,
        candidates: Vec<Candidate>,
        media: &db::Media,
    ) -> Result<StreamInfo> {
        // Distinct peer/file requests, bounded in flight. A bad decode falls
        // through to the next peer, instead of poisoning the recording cache.
        let mut seen = std::collections::HashSet::new();
        let candidates = candidates
            .into_iter()
            .filter(|c| {
                seen.insert((
                    c.username
                        .clone(),
                    c.filename
                        .clone(),
                ))
            })
            .collect::<Vec<_>>();
        let mut jobs = stream::iter(
            candidates
                .into_iter()
                .enumerate()
                .map(|(index, candidate)| async move {
                    if index > 0 {
                        tokio::time::sleep(self.hedge_delay).await;
                    }
                    self.acquire_one(candidate, media)
                        .await
                }),
        )
        .buffer_unordered(self.max_peers);
        while let Some(result) = jobs
            .next()
            .await
        {
            match result {
                Ok(info) => return Ok(info),
                Err(error) => warn!(%error, "Soulseek candidate failed"),
            }
        }
        bail!("all Soulseek candidates failed")
    }

    fn cache_key(&self, media: &db::Media) -> Uuid {
        Uuid::new_v5(
            &self.addon_id,
            format!(
                "{}:{}:{:?}:{:?}",
                media.id,
                media.title,
                media.artist_name(),
                media.runtime
            )
            .as_bytes(),
        )
    }

    async fn cached(&self, key: Uuid) -> Option<StreamInfo> {
        let raw = tokio::fs::read(
            self.cache_dir
                .join(format!("{key}.json")),
        )
        .await
        .ok()?;
        let info: StreamInfo = serde_json::from_slice(&raw).ok()?;
        let StreamDescriptor::Local(ref path) = info.descriptor else {
            return None;
        };
        // Either location is legitimate. Accepting only the shared roots once
        // `shared_music_dir` was configured silently orphaned every recording
        // acquired before it: the manifests were still there, `cached` rejected
        // them, and the tracks went back to being re-downloaded on every play.
        let expected = *path
            == self
                .cache_dir
                .join(format!("{key}.audio"))
            || self
                .shared_music_dirs
                .iter()
                .any(|root| path.starts_with(root));
        if !expected {
            return None;
        }
        let metadata = tokio::fs::metadata(path)
            .await
            .ok()?;
        (metadata.is_file()
            && Some(metadata.len() as i64) == info.size
            && info
                .probe_data
                .is_some())
        .then_some(info)
    }

    async fn publish(
        &self,
        key: Uuid,
        media: &db::Media,
        mut info: StreamInfo,
    ) -> Result<StreamInfo> {
        let StreamDescriptor::Local(ref staged) = info.descriptor else {
            bail!("expected local audio");
        };
        let source = staged.clone();
        tokio::fs::create_dir_all(&self.cache_dir).await?;
        let shared = !self
            .shared_music_dirs
            .is_empty();
        let (audio_dir, temporary) = if shared {
            let artist = safe_path_component(
                media
                    .artist_name()
                    .unwrap_or("Unknown Artist"),
            );
            let mut roots: Vec<_> = self
                .shared_music_dirs
                .iter()
                .collect();
            roots.sort_by_key(|root| std::cmp::Reverse(available_space(root)));
            let mut selected = None;
            let mut failures = Vec::new();
            for root in roots {
                let artist_dir = match ensure_shared_artist_dir(root, &artist).await {
                    Ok(path) => path,
                    Err(error) => {
                        failures.push(format!("{}: {error}", root.display()));
                        continue;
                    }
                };
                match tempfile::NamedTempFile::new_in(&artist_dir) {
                    Ok(temporary) => {
                        selected = Some((artist_dir, temporary));
                        break;
                    }
                    Err(error) => {
                        failures.push(format!("{}: {error}", artist_dir.display()))
                    }
                }
            }
            selected.with_context(|| {
                format!(
                    "no writable shared music destination for {artist}: {}",
                    failures.join("; ")
                )
            })?
        } else {
            tokio::fs::create_dir_all(&self.cache_dir).await?;
            (
                self.cache_dir
                    .clone(),
                tempfile::NamedTempFile::new_in(&self.cache_dir)?,
            )
        };
        let extension = info
            .filename
            .as_deref()
            .and_then(|name| {
                name.rsplit('.')
                    .next()
            })
            .filter(|ext| {
                ext.len() <= 8
                    && ext
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric())
            })
            .unwrap_or("audio");
        let filename = if shared {
            format!(
                "{} [{}].{}",
                safe_path_component(&media.title),
                &key.to_string()[..8],
                extension
            )
        } else {
            format!("{key}.audio")
        };
        let path = audio_dir.join(filename);
        tokio::fs::copy(&source, temporary.path()).await?;
        temporary
            .persist(&path)
            .map_err(|e| e.error)?;
        #[cfg(unix)]
        if shared {
            use std::os::unix::fs::PermissionsExt;
            // The bytes are already in place; a mode we could not set is not
            // worth discarding a verified recording over.
            if let Err(error) = tokio::fs::set_permissions(
                &path,
                std::fs::Permissions::from_mode(0o640),
            )
            .await
            {
                debug!(%error, path = %path.display(), "could not set shared audio file mode");
            }
        }
        // Publish the manifest *before* retiring the staging file. A client may
        // still be reading the growing file through its batch descriptor, and
        // it follows the move by looking the recording up in the cache: if the
        // staging file disappeared first, that lookup found nothing and a
        // playback that had just succeeded was failed at the finish line.
        info.descriptor = StreamDescriptor::Local(path);
        let raw = serde_json::to_vec(&info)?;
        let mut metadata = tempfile::NamedTempFile::new_in(&self.cache_dir)?;
        std::io::Write::write_all(&mut metadata, &raw)?;
        metadata
            .persist(
                self.cache_dir
                    .join(format!("{key}.json")),
            )
            .map_err(|e| e.error)?;
        if let Err(error) = tokio::fs::remove_file(&source).await
            && source.exists()
        {
            warn!(
                %error,
                path = %source.display(),
                "could not remove the staged Soulseek download after publishing"
            );
        }
        if let Some(parent) = source.parent() {
            let _ = tokio::fs::remove_dir(parent).await;
        }
        Self::note_acquisition();
        if shared {
            self.queue_share_scan();
        }
        Ok(info)
    }

    /// Note that a share scan is only worth deferring, never skipping: it exists
    /// so *peers* can see what we just acquired. Nothing in the playback path
    /// consults slskd's share index — a warm replay resolves from this addon's
    /// own manifest in `cache_dir`, and the published file is picked up by the
    /// opendal library addons — so holding the scan back costs seeding latency
    /// and nothing else.
    fn note_acquisition() {
        LAST_ACQUISITION.store(unix_now(), std::sync::atomic::Ordering::Release);
    }

    /// Seconds with no acquisition before a deferred share scan may run.
    ///
    /// A full scan of this library takes **three to four minutes** (36k files,
    /// measured 201-253 s across five runs), and while it runs slskd is too busy
    /// to answer searches in time: the search window closes with too few
    /// responses and the track resolves to nothing. With only the old 3 s
    /// coalescing window, the *first* track of an album acquired from Soulseek
    /// kicked off a scan that then broke the next several tracks — which is
    /// precisely the "some songs fail" shape, and why the failures always came
    /// in clusters. On 2026-10-16 a scan began at 10:27:12 and the three tracks
    /// requested at 10:27:16 each died after the full 4.98 s discovery window.
    ///
    /// Five minutes is chosen to exceed a typical track, so the gap between two
    /// consecutive tracks of an album is not mistaken for the end of listening.
    /// Erring long is close to free — the only cost of deferring is that peers
    /// see a newly acquired file later — whereas erring short reintroduces the
    /// failure this exists to prevent. A scan still runs promptly once nothing
    /// is being pulled, and `refresh_shares` separately waits out a scan that
    /// slskd has already started on its own schedule.
    const SCAN_QUIET_PERIOD: Duration = Duration::from_secs(300);

    fn queue_share_scan(&self) {
        static PENDING: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        static RUNNING: std::sync::atomic::AtomicBool =
            std::sync::atomic::AtomicBool::new(false);
        PENDING.store(true, std::sync::atomic::Ordering::Release);
        if RUNNING.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return;
        }
        let addon = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(3)).await;
                addon
                    .await_scan_window()
                    .await;
                if !PENDING.swap(false, std::sync::atomic::Ordering::AcqRel) {
                    RUNNING.store(false, std::sync::atomic::Ordering::Release);
                    if !PENDING.load(std::sync::atomic::Ordering::Acquire) {
                        break;
                    }
                    if RUNNING.swap(true, std::sync::atomic::Ordering::AcqRel) {
                        break;
                    }
                    continue;
                }
                match addon
                    .refresh_shares()
                    .await
                {
                    Ok(()) => {
                        debug!("slskd share index refreshed after music acquisition")
                    }
                    Err(error) => {
                        warn!(%error, "slskd share index refresh failed");
                        PENDING.store(true, std::sync::atomic::Ordering::Release);
                        tokio::time::sleep(Duration::from_secs(30)).await;
                    }
                }
            }
        });
    }

    /// Whether a deferred share scan may start now.
    ///
    /// Split out from the waiting loop so the rule is testable without a clock:
    /// a scan needs *both* no acquisition in flight and a full quiet period
    /// since the last one, because either alone still lets a scan land in the
    /// middle of an album.
    fn scan_window_ready(idle_for: Duration, acquiring: bool) -> bool {
        !acquiring && idle_for >= Self::SCAN_QUIET_PERIOD
    }

    /// Hold a queued share scan until the listener has stopped pulling tracks.
    ///
    /// Waits for `SCAN_QUIET_PERIOD` of no acquisitions *and* for no acquisition
    /// to be in flight, re-arming whenever either becomes true again, so an
    /// album played straight through produces one scan after it finishes rather
    /// than one scan per track on top of the tracks still to come.
    async fn await_scan_window(&self) {
        loop {
            let idle_for = Duration::from_secs(
                unix_now()
                    .saturating_sub(LAST_ACQUISITION.load(std::sync::atomic::Ordering::Acquire))
                    .clamp(0, i64::from(u32::MAX)) as u64,
            );
            let acquiring = !ACTIVE_ACQUISITIONS
                .lock()
                .await
                .is_empty();
            if Self::scan_window_ready(idle_for, acquiring) {
                return;
            }
            let remaining = Self::SCAN_QUIET_PERIOD
                .checked_sub(idle_for)
                .unwrap_or(Duration::ZERO);
            debug!(
                idle_secs = idle_for.as_secs(),
                acquiring, "deferring slskd share scan while music is being acquired"
            );
            tokio::time::sleep(remaining.max(Duration::from_secs(5))).await;
        }
    }

    async fn refresh_shares(&self) -> Result<()> {
        let deadline = Instant::now() + Duration::from_secs(30 * 60);
        loop {
            anyhow::ensure!(Instant::now() < deadline, "slskd share scan timed out");
            let status: serde_json::Value = self
                .get("/application")
                .await?;
            let shares = &status["shares"];
            let busy = shares["scanning"]
                .as_bool()
                .unwrap_or(false)
                || shares["scanPending"]
                    .as_bool()
                    .unwrap_or(false);
            if !busy {
                break;
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
        self.send(reqwest::Method::PUT, "/shares", None)
            .await?;
        let mut observed_scan = false;
        loop {
            anyhow::ensure!(Instant::now() < deadline, "slskd share scan timed out");
            let status: serde_json::Value = self
                .get("/application")
                .await?;
            let shares = &status["shares"];
            let busy = shares["scanning"]
                .as_bool()
                .unwrap_or(false)
                || shares["scanPending"]
                    .as_bool()
                    .unwrap_or(false);
            observed_scan |= busy;
            if observed_scan && !busy {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }
}

// ---------------------------------------------------------------------------
// Peer reputation
// ---------------------------------------------------------------------------

/// What a peer did for us, remembered across recordings and across restarts.
///
/// Soulseek peers are other people's home machines: the same username is
/// reliable or hopeless for *every* track, so the useful memory is per peer,
/// not per recording. The per-recording [`FAILED_CANDIDATES`] list answers a
/// different question — "this peer cannot serve *this* file" — and both matter.
#[derive(Clone, Copy, Default, serde::Serialize, Deserialize)]
struct PeerRecord {
    /// Decayed count of complete, verified recordings delivered.
    #[serde(default)]
    good: f32,
    /// Decayed count of refusals, stalls and mislabelled files.
    #[serde(default)]
    bad: f32,
    /// Throughput measured on the last recording this peer completed, in bytes
    /// per second. Peers advertise an upload speed and routinely lie; this is
    /// what they actually did.
    #[serde(default)]
    rate: u64,
    /// Unix seconds of the last outcome, for decay and for eviction.
    #[serde(default)]
    updated: i64,
}

/// How a peer ended its last job, worst to best.
#[derive(Clone, Copy)]
enum PeerOutcome {
    /// Stopped sending, or crawled, with a player waiting on it.
    Stalled,
    /// Refused the transfer, or served a file that failed verification.
    Refused,
    /// Delivered a complete, decode-verified recording.
    Delivered { bytes: u64, elapsed: Duration },
}

impl PeerRecord {
    /// Counters as of `now`. Decay is applied on read so a record that is never
    /// written again still ages.
    fn aged(&self, now: i64) -> (f32, f32) {
        let elapsed = now.saturating_sub(self.updated);
        if elapsed <= 0 {
            return (self.good, self.bad);
        }
        let factor = 0.5f64.powf(elapsed as f64 / PEER_HALF_LIFE_SECS) as f32;
        (self.good * factor, self.bad * factor)
    }

    /// Ranking tier: 0 trusted, 1 unknown, 2 suspect. Suspect peers are sorted
    /// last rather than excluded — a last resort still beats no music.
    fn tier(&self, now: i64) -> u8 {
        let (good, bad) = self.aged(now);
        if bad >= 2.0 && bad > good * 2.0 {
            2
        } else if good >= 1.0 && good > bad {
            0
        } else {
            1
        }
    }

    fn record(&mut self, outcome: PeerOutcome, now: i64) {
        let (good, bad) = self.aged(now);
        self.good = good;
        self.bad = bad;
        self.updated = now;
        match outcome {
            // A stall is worse than a refusal: a refusal costs a hedge delay,
            // a stall already interrupted someone's listening.
            PeerOutcome::Stalled => self.bad += 1.5,
            PeerOutcome::Refused => self.bad += 1.0,
            PeerOutcome::Delivered { bytes, elapsed } => {
                self.good += 1.0;
                let seconds = elapsed
                    .as_secs_f64()
                    .max(0.001);
                self.rate = (bytes as f64 / seconds) as u64;
            }
        }
    }
}

/// Peer reputation for one addon, persisted as a single small JSON file.
struct PeerBook {
    path: PathBuf,
    peers: HashMap<String, PeerRecord>,
    dirty: bool,
    flushing: bool,
}

impl PeerBook {
    async fn load(path: PathBuf) -> Self {
        let peers = match tokio::fs::read(&path).await {
            Ok(raw) => serde_json::from_slice(&raw).unwrap_or_else(|error| {
                warn!(%error, path = %path.display(), "unreadable slskd peer book; starting over");
                HashMap::new()
            }),
            Err(_) => HashMap::new(),
        };
        Self {
            path,
            peers,
            dirty: false,
            flushing: false,
        }
    }

    fn record(&mut self, username: &str, outcome: PeerOutcome, now: i64) {
        self.peers
            .entry(username.to_owned())
            .or_default()
            .record(outcome, now);
        if self
            .peers
            .len()
            > PEER_BOOK_CAPACITY
        {
            // Forget the least recently seen peers. Soulseek has far more
            // usernames than this box will ever download from twice.
            let mut seen: Vec<_> = self
                .peers
                .iter()
                .map(|(name, record)| (record.updated, name.clone()))
                .collect();
            seen.sort_unstable();
            for (_, name) in seen
                .into_iter()
                .take(
                    self.peers
                        .len()
                        - PEER_BOOK_CAPACITY,
                )
            {
                self.peers
                    .remove(&name);
            }
        }
        self.dirty = true;
    }

    async fn flush(&mut self) {
        if !self.dirty {
            return;
        }
        self.dirty = false;
        let Ok(raw) = serde_json::to_vec(&self.peers) else {
            return;
        };
        if let Some(parent) = self
            .path
            .parent()
        {
            let _ = tokio::fs::create_dir_all(parent).await;
        }
        let temporary = self
            .path
            .with_extension("json.tmp");
        if tokio::fs::write(&temporary, &raw)
            .await
            .is_ok()
        {
            let _ = tokio::fs::rename(&temporary, &self.path).await;
        }
    }
}

/// Reorder ranked candidates by what we remember about their peers.
///
/// Stable, so the search ranking (format, free slot, queue, advertised speed)
/// still decides between peers we know nothing about, and a suspect peer is
/// merely last rather than excluded.
fn prefer_known_good_peers(
    candidates: &mut [Candidate],
    history: &HashMap<String, (u8, u64)>,
) {
    candidates.sort_by_key(|candidate| {
        let (tier, rate) = history
            .get(&candidate.username)
            .copied()
            .unwrap_or((1, 0));
        // Bucketed so a trivial throughput difference does not reshuffle peers
        // the search ranked deliberately.
        (tier, std::cmp::Reverse(rate / CHUNK_BYTES as u64))
    });
}

/// True when `delivered` bytes in `elapsed` cannot keep up with a recording that
/// needs `required_rate` bytes per second to play. An unknown duration (zero
/// rate) and anything inside the grace period are never held against a peer.
fn falls_behind(delivered: u64, elapsed: Duration, required_rate: u64) -> bool {
    if required_rate == 0 || elapsed < RATE_GRACE {
        return false;
    }
    delivered as f64 / elapsed.as_secs_f64() < required_rate as f64 * RATE_FLOOR
}

/// Unix seconds. Used only for decay and eviction, so a clock step is harmless.
fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|value| value.as_secs() as i64)
        .unwrap_or(0)
}

/// Bytes a reader can see on disk right now, following slskd's incomplete file
/// and then the completed one. `bytesTransferred` is slskd's own counter and can
/// run ahead of what has been flushed, so progress is judged by the file.
async fn readable_len(transfer: &Transfer) -> u64 {
    for candidate in [
        transfer
            .incomplete_filename
            .as_ref(),
        transfer
            .local_filename
            .as_ref(),
    ]
    .into_iter()
    .flatten()
    {
        if let Ok(metadata) = tokio::fs::metadata(candidate).await {
            if metadata.is_file() {
                return metadata.len();
            }
        }
    }
    0
}

/// Sequential reader over a slskd transfer that is still being written.
///
/// It polls batch state, follows the incomplete file through completion and
/// publication, and — unlike the loop it replaces — refuses to wait forever. A
/// peer that stops delivering for `stall_timeout` is retired, so the error
/// reaches the client while the candidate is still fresh enough to be excluded
/// from the retry.
struct GrowingReader {
    addon: SlskdAddon,
    batch_id: Uuid,
    cache_key: Uuid,
    username: String,
    filename: String,
    expected_size: u64,
    /// Bytes per second the recording needs to play in real time, or zero when
    /// its duration is unknown.
    required_rate: u64,
    cursor: u64,
    file: Option<tokio::fs::File>,
    opened_path: Option<PathBuf>,
    transfer: Option<Transfer>,
    started: Instant,
    last_status: Instant,
    last_progress: Instant,
    last_bytes: i64,
    buffer: Vec<u8>,
    /// Lead to rebuild after the reader catches the write head, in bytes.
    rebuild_bytes: u64,
    /// When the current rebuild started, if one is in progress.
    rebuilding_since: Option<Instant>,
}

impl GrowingReader {
    fn new(
        addon: SlskdAddon,
        batch_id: Uuid,
        cache_key: Uuid,
        username: String,
        filename: String,
        expected_size: u64,
        required_rate: u64,
        rebuild_bytes: u64,
        start: u64,
    ) -> Self {
        Self {
            addon,
            batch_id,
            cache_key,
            username,
            filename,
            expected_size,
            required_rate,
            cursor: start,
            file: None,
            opened_path: None,
            transfer: None,
            started: Instant::now(),
            last_status: Instant::now() - Duration::from_secs(1),
            last_progress: Instant::now(),
            last_bytes: 0,
            buffer: vec![0u8; CHUNK_BYTES],
            rebuild_bytes,
            rebuilding_since: None,
        }
    }

    async fn refresh(&mut self) -> std::io::Result<()> {
        let batch: Batch = self
            .addon
            .get(&format!(
                "/transfers/downloads/batches/{}",
                self.batch_id
            ))
            .await
            .map_err(std::io::Error::other)?;
        let transfer = batch
            .transfers
            .into_iter()
            .find(|item| item.filename == self.filename)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "slskd transfer disappeared",
                )
            })?;
        if transfer.bytes_transferred > self.last_bytes {
            self.last_bytes = transfer.bytes_transferred;
            self.last_progress = Instant::now();
        }
        self.transfer = Some(transfer);
        self.last_status = Instant::now();
        Ok(())
    }

    async fn source(&self) -> Option<PathBuf> {
        let transfer = self
            .transfer
            .as_ref()?;
        let live = transfer
            .incomplete_filename
            .as_ref()
            .filter(|path| path.exists())
            .or_else(|| {
                transfer
                    .local_filename
                    .as_ref()
                    .filter(|path| path.exists())
            });
        if let Some(path) = live {
            return Some(path.clone());
        }
        // Publication moves the verified file out of slskd's download
        // directory; keep reading it from its permanent home.
        match self
            .addon
            .cached(self.cache_key)
            .await?
            .descriptor
        {
            StreamDescriptor::Local(path) => Some(path),
            _ => None,
        }
    }

    async fn retire(&self, outcome: PeerOutcome, reason: String) -> std::io::Error {
        self.addon
            .retire_candidate(
                self.batch_id,
                self.cache_key,
                &self.username,
                &self.filename,
            )
            .await;
        self.addon
            .record_peer(&self.username, outcome)
            .await;
        warn!(peer = %self.username, %reason, "Soulseek peer retired mid-stream");
        std::io::Error::other(reason)
    }

    /// True when this peer cannot keep up with the recording it is serving.
    ///
    /// A peer that has stopped dead is caught by the stall timeout; this catches
    /// the one that trickles, which never stalls and so used to keep the player
    /// rebuffering until the listener gave up — and, because the descriptor
    /// stayed live, every retry got the same trickling peer back.
    fn too_slow(&self) -> bool {
        falls_behind(
            self.last_bytes
                .max(0) as u64,
            self.started
                .elapsed(),
            self.required_rate,
        )
    }

    /// The next chunk of at most `limit` bytes, or `None` once the transfer has
    /// completed and delivered everything it advertised.
    async fn next(&mut self, limit: u64) -> std::io::Result<Option<bytes::Bytes>> {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};
        let want = limit.min(CHUNK_BYTES as u64) as usize;
        if want == 0 {
            return Ok(None);
        }
        loop {
            if self
                .transfer
                .is_none()
                || self
                    .last_status
                    .elapsed()
                    >= Duration::from_millis(250)
            {
                self.refresh()
                    .await?;
            }
            let transfer = self
                .transfer
                .as_ref()
                .expect("refreshed above");
            if transfer.failed() {
                let state = transfer
                    .state
                    .clone();
                return Err(self
                    .retire(
                        PeerOutcome::Refused,
                        format!("Soulseek transfer failed: {state}"),
                    )
                    .await);
            }
            let succeeded = transfer.succeeded();
            match self
                .source()
                .await
            {
                Some(path) => {
                    if self
                        .opened_path
                        .as_ref()
                        != Some(&path)
                    {
                        let mut handle = tokio::fs::File::open(&path).await?;
                        handle
                            .seek(std::io::SeekFrom::Start(self.cursor))
                            .await?;
                        self.file = Some(handle);
                        self.opened_path = Some(path);
                    }
                    let file = self
                        .file
                        .as_mut()
                        .expect("opened above");
                    let available = file
                        .metadata()
                        .await?
                        .len()
                        .saturating_sub(self.cursor);
                    // Once the reader has caught the write head, handing back
                    // the few hundred bytes that just landed keeps the client's
                    // buffer at zero, so every hiccup downstream is audible.
                    // Withhold until a lead is rebuilt and let the player refill
                    // in one burst instead — but never for long, because a
                    // trickle still beats a long silence.
                    let lead = match self.rebuilding_since {
                        Some(since) if since.elapsed() < REBUILD_LIMIT => {
                            self.rebuild_bytes
                                .min(limit)
                        }
                        _ => 1,
                    };
                    if available >= lead || succeeded {
                        let count = available.min(want as u64) as usize;
                        let read = file
                            .read(&mut self.buffer[..count])
                            .await?;
                        if read > 0 {
                            self.cursor += read as u64;
                            self.last_progress = Instant::now();
                            self.rebuilding_since = None;
                            return Ok(Some(bytes::Bytes::copy_from_slice(
                                &self.buffer[..read],
                            )));
                        }
                    }
                    if available == 0 && self.rebuilding_since.is_none() {
                        self.rebuilding_since = Some(Instant::now());
                    }
                    if succeeded {
                        if self.cursor >= self.expected_size {
                            return Ok(None);
                        }
                        // A completed transfer that stops short of the size the
                        // peer advertised can never fill the response we
                        // already promised. Waiting out the stall timeout would
                        // only delay the inevitable.
                        return Err(self
                            .retire(
                                PeerOutcome::Refused,
                                "Soulseek file ended before its advertised size"
                                    .to_string(),
                            )
                            .await);
                    }
                }
                // No readable file yet. For a completed transfer this is the
                // brief window while publication moves it into its permanent
                // home, so wait for the manifest rather than condemning a peer
                // that just delivered the whole recording. The stall timeout
                // below still bounds the wait if the file is really gone.
                None => {}
            }
            if self
                .last_progress
                .elapsed()
                >= self
                    .addon
                    .stall_timeout
            {
                let stall = self
                    .addon
                    .stall_timeout;
                return Err(self
                    .retire(
                        PeerOutcome::Stalled,
                        format!("Soulseek peer delivered nothing for {stall:?}"),
                    )
                    .await);
            }
            // Only judged while starved: a client reading a short range is not
            // waiting on throughput, and must not cost the peer its reputation.
            if self.too_slow() {
                let required = self.required_rate;
                return Err(self
                    .retire(
                        PeerOutcome::Stalled,
                        format!(
                            "Soulseek peer cannot sustain {required} B/s for this recording"
                        ),
                    )
                    .await);
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }
}

async fn ensure_shared_artist_dir(root: &Path, artist: &str) -> Result<PathBuf> {
    tokio::fs::create_dir_all(root).await?;
    let path = root.join(artist);
    match tokio::fs::create_dir(&path).await {
        Ok(()) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let current = tokio::fs::metadata(&path)
                    .await
                    .map(|metadata| {
                        metadata
                            .permissions()
                            .mode()
                            & 0o7777
                    })
                    .unwrap_or(0);
                if let Some(desired) = widened_dir_mode(current) {
                    for mode in [desired, desired & 0o0777] {
                        match tokio::fs::set_permissions(
                            &path,
                            std::fs::Permissions::from_mode(mode),
                        )
                        .await
                        {
                            Ok(()) => break,
                            Err(error) => debug!(
                                %error,
                                path = %path.display(),
                                mode = format!("{mode:o}"),
                                "could not widen shared artist directory mode"
                            ),
                        }
                    }
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error).context("create shared artist directory"),
    }
    Ok(path)
}

/// The mode to chmod a freshly created share subdirectory to, or `None` when it
/// already grants group access and must be left alone.
///
/// What matters is group access: slskd and the local music scanners read these
/// files through the shared group. A share root is normally set-group-ID, so a
/// fresh child inherits both the group and `rwx` and needs no chmod at all.
///
/// Asking for the set-group-ID bit when it was already there was a real outage.
/// `RestrictSUIDSGID=yes`, which the production unit sets, makes any chmod
/// carrying `S_ISGID` fail with `EPERM`; the destination was then discarded as
/// unwritable, so *every* acquisition failed to publish and every play
/// re-downloaded the track from Soulseek. Hence: no chmod when none is needed,
/// a set-group-ID-free retry when one is, and a failure that is only logged.
#[cfg(unix)]
fn widened_dir_mode(current: u32) -> Option<u32> {
    (current & 0o770 != 0o770).then_some((current & 0o7000) | 0o770)
}

fn safe_path_component(value: &str) -> String {
    let cleaned = value
        .chars()
        .map(|c| {
            if c.is_control()
                || matches!(c, '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|')
            {
                '_'
            } else {
                c
            }
        })
        .collect::<String>();
    let cleaned = cleaned
        .trim()
        .trim_matches('.');
    if cleaned.is_empty() {
        "Unknown".into()
    } else {
        cleaned
            .chars()
            .take(120)
            .collect()
    }
}

fn available_space(path: &Path) -> u64 {
    let Ok(output) = std::process::Command::new("df")
        .args(["-Pk"])
        .arg(path)
        .output()
    else {
        return 0;
    };
    if !output
        .status
        .success()
    {
        return 0;
    }
    output
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .last()
        .and_then(|line| std::str::from_utf8(line).ok())
        .and_then(|line| {
            line.split_whitespace()
                .nth(3)
        })
        .and_then(|blocks| {
            blocks
                .parse::<u64>()
                .ok()
        })
        .unwrap_or(0)
        .saturating_mul(1024)
}

#[derive(Clone)]
struct Candidate {
    username: String,
    filename: String,
    size: i64,
    format_rank: usize,
    free_slot: bool,
    queue_length: i64,
    upload_speed: i64,
    quality_rank: i64,
    extension: String,
}

impl Candidate {
    /// Relative transfer cost from advertised size and peer speed. A missing
    /// speed remains sortable by size without risking division by zero.
    fn transfer_cost(&self) -> i128 {
        let speed = i128::from(
            self.upload_speed
                .max(1),
        );
        i128::from(self.size)
            .saturating_mul(1_000_000)
            .checked_div(speed)
            .unwrap_or(i128::MAX)
    }
}

fn extension_of(filename: &str) -> Option<String> {
    let basename = filename
        .rsplit(['\\', '/'])
        .next()?;
    let (_, extension) = basename.rsplit_once('.')?;
    (!extension.is_empty() && extension.len() <= 5).then(|| extension.to_lowercase())
}

fn is_lossy(extension: &str) -> bool {
    matches!(extension, "mp3" | "ogg" | "opus" | "m4a" | "aac" | "wma")
}

/// Whether a peer's file is plausibly the requested recording.
///
/// The title must appear in the file's own name and the artist somewhere in its
/// path — Soulseek users file tracks under an artist directory far more often
/// than they put the artist in the filename. This is a pre-filter that keeps us
/// from spending a peer handshake on an unrelated file; decode and duration are also checked before playback. This remains a filename
/// heuristic, not an acoustic fingerprint.
fn core_search_title(title: &str) -> String {
    title
        .split(['(', '['])
        .next()
        .unwrap_or(title)
        .trim()
        .to_string()
}

/// Normalize an identity for comparison against a *filename*.
///
/// Windows forbids `? * : " < > | \ /` in a path component, and most Soulseek
/// clients run there, so a peer sharing "In the Flesh?" files it as
/// `In the Flesh`, `In the Flesh-` or `In the Flesh_` — never with the `?`.
/// Requiring the literal normalized title therefore made *every* copy of such a
/// recording unmatchable, and the track was reported unavailable no matter how
/// many peers offered it. Artists are hit the same way (`AC/DC` is shared as
/// `AC-DC` or `ACDC`).
///
/// Drop those characters and the separators peers substitute for them from both
/// sides of the comparison, so the needle and the haystack agree however the
/// peer spelled it. Deleting rather than replacing is what makes the two
/// conventions converge: `Sh*t`, `Sh-t`, `Sh_t` and `Sht` all become `sht`.
/// This only widens a pre-filter — the duration claim here and the decode check
/// after download still confirm identity.
fn normalize_filename_identity(value: &str) -> String {
    normalize_music_identity(value)
        .replace(
            ['?', '*', ':', '"', '<', '>', '|', '\\', '/', '-', '_'],
            "",
        )
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// Stage at which an offered file was rejected. See `SlskdAddon::candidate`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reject {
    /// Locked, zero-sized, or larger than the configured ceiling.
    Unusable,
    /// Extension missing, unreadable, or not in the configured format list.
    Format,
    /// Lossy and below `min_bitrate`.
    Bitrate,
    /// Filename did not carry the recording's title (and artist, when known).
    Title,
    /// Peer's own duration claim was more than 5 s from the recording's.
    Duration,
}

/// Per-search funnel, logged once so a thin candidate pool is diagnosable.
#[derive(Debug, Default, Clone, Copy)]
struct Funnel {
    files: usize,
    unusable: usize,
    format: usize,
    bitrate: usize,
    title: usize,
    duration: usize,
}

impl Funnel {
    fn reject(&mut self, reason: Reject) {
        match reason {
            Reject::Unusable => self.unusable += 1,
            Reject::Format => self.format += 1,
            Reject::Bitrate => self.bitrate += 1,
            Reject::Title => self.title += 1,
            Reject::Duration => self.duration += 1,
        }
    }
}

fn music_title_variants(title: &str) -> Vec<String> {
    let full = normalize_filename_identity(title);
    let core = normalize_filename_identity(&core_search_title(title));
    let mut titles = Vec::with_capacity(2);
    if !full.is_empty() {
        titles.push(full);
    }
    if !core.is_empty() && !titles.contains(&core) {
        titles.push(core);
    }
    titles
}

fn matches_recording(filename: &str, title: &str, artist: Option<&str>) -> bool {
    matches_recording_variants(filename, &[title.to_string()], artist)
}

fn matches_recording_variants(
    filename: &str,
    titles: &[String],
    artist: Option<&str>,
) -> bool {
    let basename = filename
        .rsplit(['\\', '/'])
        .next()
        .unwrap_or(filename);
    let basename = normalize_filename_identity(
        basename
            .rsplit_once('.')
            .map_or(basename, |(stem, _)| stem),
    );
    if !titles
        .iter()
        .any(|title| !title.is_empty() && basename.contains(title))
    {
        return false;
    }
    match artist {
        Some(artist) => normalize_filename_identity(&filename.replace(['\\', '/'], " "))
            .contains(artist),
        None => true,
    }
}

#[async_trait]
impl AddonKind for SlskdAddon {
    fn id(&self) -> &'static str {
        "slskd"
    }
}

#[async_trait]
impl StreamAddon for SlskdAddon {
    fn supports(&self, media: &db::Media) -> bool {
        media.kind == db::MediaKind::Track
    }

    async fn get_streams(
        &self,
        media: &db::Media,
        ctx: &AppContext,
        _id_prefixes: Option<&[String]>,
    ) -> Result<Vec<StreamInfo>> {
        if media.kind != db::MediaKind::Track {
            return Ok(vec![]);
        }
        let key = self.cache_key(media);
        if let Some(info) = self
            .cached(key)
            .await
        {
            return Ok(vec![info]);
        }
        if let Some(info) = ACTIVE_ACQUISITIONS
            .lock()
            .await
            .get(&key)
            .cloned()
        {
            return Ok(vec![info]);
        }
        tokio::time::timeout(self.acquire_timeout, async {
            // Lock before taking a slot so duplicate requests cannot exhaust the pool.
            let _lock = ACQUIRE_LOCKS
                .lock(key)
                .await;
            if let Some(info) = self
                .cached(key)
                .await
            {
                return Ok(vec![info]);
            }
            if let Some(info) = ACTIVE_ACQUISITIONS.lock().await.get(&key).cloned() {
                return Ok(vec![info]);
            }
            let slot = ACQUIRE_SLOTS
                .acquire()
                .await?;
            let grandparent = match media.grandparent_id {
                Some(id) => db::Media::get_by_id(&ctx.db, &id)
                    .await?
                    .map(|row| row.title),
                None => None,
            };
            let artist = media
                .artist_name()
                .map(str::to_string)
                .or_else(|| grandparent.clone());
            let query = media.track_search_query_from(grandparent.as_deref());
            let deadline = Instant::now() + self.acquire_timeout;
            // Checked once here rather than inside `search`, which is raced.
            self.await_session(deadline)
                .await?;
            // Soulseek peers may index a filename without the artist tag (or
            // with different punctuation). Race a title-only search against
            // artist+title, while still requiring both identities in a result.
            // This avoids paying a full search window before discovering that
            // the peer's shared path contains the right track.
            let core_title = core_search_title(&media.title);
            let candidates = if artist.is_some()
                && !core_title
                    .trim()
                    .eq_ignore_ascii_case(query.trim())
            {
                let mut primary =
                    Box::pin(self.search(&query, media, artist.as_deref(), deadline));
                let mut title_only = Box::pin(self.search(
                    &core_title,
                    media,
                    artist.as_deref(),
                    deadline,
                ));
                tokio::select! {
                    result = &mut primary => {
                        match result {
                            Ok(candidates) if !candidates.is_empty() => candidates,
                            _ => title_only.await?,
                        }
                    }
                    result = &mut title_only => {
                        match result {
                            Ok(candidates) if !candidates.is_empty() => candidates,
                            _ => primary.await?,
                        }
                    }
                }
            } else {
                self.search(&query, media, artist.as_deref(), deadline)
                    .await?
            };
            if candidates.is_empty() {
                return Ok(vec![]);
            }
            // Ranked order, with recently failed peers demoted rather than
            // dropped: if every offer has failed lately, a retry is still
            // better than reporting the recording unavailable.
            let mut ranked = Vec::with_capacity(candidates.len());
            let mut demoted = Vec::new();
            let mut unusable = 0usize;
            for option in &candidates {
                match self
                    .candidate_failure(key, option)
                    .await
                {
                    // Known not to decode. Handing this to a player is a
                    // guaranteed dead track, so it is not a last resort.
                    Some(FailedKind::Unusable) => unusable += 1,
                    Some(FailedKind::Transient) => demoted.push(option.clone()),
                    None => ranked.push(option.clone()),
                }
            }
            if unusable > 0 {
                debug!(
                    unusable,
                    usable = ranked.len() + demoted.len(),
                    "dropped Soulseek copies that previously failed verification"
                );
            }
            // Peer memory decides between equals. Soulseek usernames are other
            // people's machines: one that has delivered complete recordings
            // before will almost certainly do it again, and one that refused or
            // stalled will almost certainly do that again — for every track, not
            // just this one. Sort by remembered tier, then by the throughput the
            // peer actually achieved last time (peers advertise an upload speed
            // and routinely overstate it). The sort is stable, so the existing
            // format/slot/queue/speed ranking still orders peers we know nothing
            // about, and a suspect peer is merely last, never excluded.
            let history = self
                .peer_history(
                    &ranked
                        .iter()
                        .map(|candidate| candidate.username.clone())
                        .collect::<Vec<_>>(),
                )
                .await;
            prefer_known_good_peers(&mut ranked, &history);
            ranked.extend(demoted);
            let (batch_id, candidate, mut guard) = self
                .start_responsive_batch(&ranked, key, deadline)
                .await?;
            let codec = match candidate.extension.as_str() {
                "mp3" => "mp3",
                "flac" => "flac",
                "ogg" => "vorbis",
                "opus" => "opus",
                "m4a" | "aac" => "aac",
                other => other,
            };
            let probe = crate::api::MediaSourceInfo {
                container: Some(candidate.extension.clone()),
                size: Some(candidate.size),
                run_time_ticks: media.runtime.map(|seconds| seconds.saturating_mul(10_000_000)),
                media_streams: vec![crate::api::MediaStream {
                    type_: Some(crate::api::MediaStreamType::Audio),
                    index: 0,
                    codec: Some(codec.to_string()),
                    channels: Some(2),
                    is_default: Some(true),
                    ..Default::default()
                }],
                ..Default::default()
            };
            let info = StreamInfo {
                descriptor: StreamDescriptor::SlskdGrowing {
                    addon_id: self.addon_id,
                    batch_id,
                    cache_key: key,
                    username: candidate.username.clone(),
                    filename: candidate.filename.clone(),
                    size: candidate.size.max(0) as u64,
                    required_rate: media
                        .runtime
                        .filter(|seconds| *seconds > 0)
                        .map(|seconds| candidate.size.max(0) as u64 / seconds as u64)
                        .unwrap_or(0),
                },
                name: Some(format!("Soulseek · {}", candidate.extension.to_uppercase())),
                description: Some(format!("via {}", candidate.username)),
                filename: Some(candidate.filename.rsplit(['\\', '/']).next().unwrap_or(&candidate.filename).to_string()),
                duration: media.runtime,
                size: Some(candidate.size),
                probe_data: Some(probe),
                ..Default::default()
            };
            Self::note_acquisition();
            ACTIVE_ACQUISITIONS.lock().await.insert(key, info.clone());
            // Keep the winner guarded until the worker that owns its
            // cancellation is actually spawned: the acquisition budget can
            // expire while this future is still awaiting, and an unguarded
            // batch would leak a server-side transfer.
            guard.disarm();
            let addon = self.clone();
            let worker_media = media.clone();
            let worker_candidate = candidate.clone();
            let failed_candidate = (candidate.username.clone(), candidate.filename.clone());
            let item_id = media.id;
            let delivered_bytes = candidate.size.max(0) as u64;
            tokio::spawn(async move {
                let _slot = slot;
                let started = Instant::now();
                let result = tokio::time::timeout(
                    Duration::from_secs(15 * 60),
                    addon.finish_started_batch(batch_id, worker_candidate, worker_media, key),
                ).await;
                match result {
                    Ok(Ok(_)) => {
                        addon.record_peer(&failed_candidate.0, PeerOutcome::Delivered {
                            bytes: delivered_bytes,
                            elapsed: started.elapsed(),
                        }).await;
                        info!(item_id = %item_id, peer = %failed_candidate.0, "Soulseek track verified, cached, and shared");
                    }
                    Ok(Err(error)) => {
                        // Verification failed, so this exact copy is unusable
                        // rather than merely unavailable — keep it out for much
                        // longer than a refusal, or the next retry picks it
                        // straight back up.
                        addon.mark_candidate_unusable(key, &failed_candidate.0, &failed_candidate.1).await;
                        // A file that fails verification is as useless to us as
                        // a refusal, and says the same thing about the peer.
                        addon.record_peer(&failed_candidate.0, PeerOutcome::Refused).await;
                        warn!(item_id = %item_id, peer = %failed_candidate.0, %error, "Soulseek progressive acquisition failed");
                    }
                    Err(_) => {
                        addon.mark_candidate_failed(key, &failed_candidate.0, &failed_candidate.1).await;
                        addon.record_peer(&failed_candidate.0, PeerOutcome::Stalled).await;
                        warn!(item_id = %item_id, peer = %failed_candidate.0, "Soulseek progressive acquisition exceeded 15 minute limit");
                    }
                }
                ACTIVE_ACQUISITIONS.lock().await.remove(&key);
            });
            Ok(vec![info])
        })
        .await
        .context("Soulseek acquisition timed out")?
    }

    async fn serve_stream(
        &self,
        descriptor: &StreamDescriptor,
        headers: &http::HeaderMap,
    ) -> axum_anyhow::ApiResult<Response> {
        self.serve_growing(descriptor, headers)
            .await
            .map_err(|error| {
                axum_anyhow::ApiError::builder()
                    .status(http::StatusCode::BAD_GATEWAY)
                    .title("Soulseek stream")
                    .detail(error.to_string())
                    .build()
            })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_is_complete_only_after_slskd_persists_ended_at() {
        let mut state = SearchState {
            state: "Completed".into(),
            ended_at: None,
            response_count: 0,
        };
        assert!(!state.is_complete());

        state.ended_at = Some(serde_json::json!("2026-09-29T18:50:39Z"));
        assert!(state.is_complete());
    }

    fn addon() -> SlskdAddon {
        SlskdAddon {
            addon_id: Uuid::nil(),
            cache_dir: PathBuf::from("/cache"),
            shared_music_dirs: vec![],
            max_bytes: 512 * 1024 * 1024,
            client: reqwest::Client::new(),
            base_url: "http://localhost:5030".into(),
            api_key: "key".into(),
            download_dir: PathBuf::from("/downloads"),
            formats: vec!["flac".into(), "mp3".into()],
            min_bitrate: 192,
            acquire_timeout: Duration::from_secs(40),
            hedge_delay: Duration::from_millis(2500),
            max_peers: 3,
            stall_timeout: Duration::from_secs(20),
            prebuffer_seconds: 10,
        }
    }

    #[test]
    fn shared_path_components_cannot_escape_the_share_root() {
        assert_eq!(safe_path_component("../Panic!\\Album"), "_Panic!_Album");
        assert_eq!(safe_path_component("  .  "), "Unknown");
    }

    #[cfg(unix)]
    #[test]
    fn an_inherited_setgid_mode_is_never_chmodded_again() {
        // The production share roots are 2770, so every child inherits 2770.
        // Re-requesting it is refused under `RestrictSUIDSGID=yes`, which used
        // to discard the destination and stop acquisitions from ever being
        // published.
        assert_eq!(widened_dir_mode(0o2770), None);
        assert_eq!(widened_dir_mode(0o0770), None);
        // A child that really is missing group access keeps whatever high bits
        // it inherited, and the caller retries without them if that is refused.
        assert_eq!(widened_dir_mode(0o2755), Some(0o2770));
        assert_eq!(widened_dir_mode(0o0700), Some(0o0770));
    }

    #[tokio::test]
    async fn a_cached_recording_survives_configuring_a_shared_music_directory() {
        let root = tempfile::tempdir().unwrap();
        let mut addon = addon();
        addon.cache_dir = root
            .path()
            .join("private");
        tokio::fs::create_dir_all(&addon.cache_dir)
            .await
            .unwrap();
        let key = Uuid::new_v4();
        let audio = addon
            .cache_dir
            .join(format!("{key}.audio"));
        tokio::fs::write(&audio, b"audio bytes")
            .await
            .unwrap();
        let info = StreamInfo {
            descriptor: StreamDescriptor::Local(audio),
            size: Some(11),
            probe_data: Some(Default::default()),
            ..Default::default()
        };
        tokio::fs::write(
            addon
                .cache_dir
                .join(format!("{key}.json")),
            serde_json::to_vec(&info).unwrap(),
        )
        .await
        .unwrap();

        assert!(
            addon
                .cached(key)
                .await
                .is_some()
        );
        // Turning on sharing must not orphan everything acquired before it.
        addon.shared_music_dirs = vec![
            root.path()
                .join("shared"),
        ];
        assert!(
            addon
                .cached(key)
                .await
                .is_some(),
            "a manifest in the private cache directory is still a valid source"
        );
    }

    #[tokio::test]
    async fn racing_peers_hands_over_the_one_that_is_actually_sending() {
        let root = tempfile::tempdir().unwrap();
        let (addon, state, server) = fake_slskd(
            root.path()
                .to_owned(),
        )
        .await;
        let size = state
            .audio
            .len();
        let (_, candidate, mut guard) = addon
            .start_responsive_batch(
                &[fixture_candidate("stalled", size), fixture_candidate("good", size)],
                Uuid::new_v4(),
                Instant::now() + Duration::from_secs(5),
            )
            .await
            .unwrap();
        guard.disarm();
        assert_eq!(candidate.username, "good");
        // Both peers were tried, and the queued one was cancelled rather than
        // handed to the client.
        assert_eq!(
            state
                .enqueues
                .load(std::sync::atomic::Ordering::SeqCst),
            2
        );
        server.abort();
    }

    #[tokio::test]
    async fn a_peer_that_never_sends_is_refused_rather_than_raced_forever() {
        let root = tempfile::tempdir().unwrap();
        let (addon, state, server) = fake_slskd(
            root.path()
                .to_owned(),
        )
        .await;
        let result = addon
            .start_responsive_batch(
                &[fixture_candidate(
                    "stalled",
                    state
                        .audio
                        .len(),
                )],
                Uuid::new_v4(),
                Instant::now() + Duration::from_millis(300),
            )
            .await;
        // No stream at all lets the resolver try another provider; a descriptor
        // pointing at a queued peer would only strand the player.
        assert!(
            result.is_err(),
            "a peer that delivered nothing must not become the stream"
        );
        server.abort();
    }

    #[test]
    fn peer_memory_ages_out_so_one_bad_night_is_not_a_ban() {
        let now = unix_now();
        let mut peer = PeerRecord::default();
        assert_eq!(peer.tier(now), 1, "an unseen peer is merely unknown");

        peer.record(PeerOutcome::Stalled, now);
        peer.record(PeerOutcome::Refused, now);
        assert_eq!(peer.tier(now), 2, "two bad jobs in a row make a peer suspect");

        // Four half-lives later the same record is close to neutral again.
        let later = now + (PEER_HALF_LIFE_SECS as i64) * 4;
        assert_eq!(peer.tier(later), 1);

        let mut good = PeerRecord::default();
        good.record(
            PeerOutcome::Delivered {
                bytes: 10_000_000,
                elapsed: Duration::from_secs(10),
            },
            now,
        );
        assert_eq!(good.tier(now), 0);
        assert_eq!(good.rate, 1_000_000, "throughput is measured, not advertised");
    }

    #[test]
    fn remembered_peers_outrank_unknown_ones_without_reshuffling_the_rest() {
        let mut candidates = vec![
            fixture_candidate("suspect", 1),
            fixture_candidate("unknown-a", 1),
            fixture_candidate("unknown-b", 1),
            fixture_candidate("slow-but-good", 1),
            fixture_candidate("fast-and-good", 1),
        ];
        let history = HashMap::from([
            ("suspect".to_string(), (2u8, 0u64)),
            ("slow-but-good".to_string(), (0, 200_000)),
            ("fast-and-good".to_string(), (0, 4_000_000)),
        ]);

        prefer_known_good_peers(&mut candidates, &history);

        let order: Vec<&str> = candidates
            .iter()
            .map(|candidate| {
                candidate
                    .username
                    .as_str()
            })
            .collect();
        assert_eq!(
            order,
            [
                "fast-and-good",
                "slow-but-good",
                "unknown-a",
                "unknown-b",
                "suspect"
            ],
            "proven peers first, fastest first among them; unknown peers keep \
             the search ranking's order; a suspect peer is last but still tried"
        );
    }

    #[tokio::test]
    async fn peer_memory_survives_a_restart() {
        let root = tempfile::tempdir().unwrap();
        let path = root
            .path()
            .join("peers.json");
        let now = unix_now();

        let mut book = PeerBook::load(path.clone()).await;
        book.record("reliable", PeerOutcome::Delivered {
            bytes: 5_000_000,
            elapsed: Duration::from_secs(5),
        }, now);
        book.record("hopeless", PeerOutcome::Stalled, now);
        book.record("hopeless", PeerOutcome::Refused, now);
        book.flush()
            .await;

        let reloaded = PeerBook::load(path).await;
        assert_eq!(
            reloaded
                .peers
                .get("reliable")
                .unwrap()
                .tier(now),
            0
        );
        assert_eq!(
            reloaded
                .peers
                .get("hopeless")
                .unwrap()
                .tier(now),
            2
        );
    }

    #[tokio::test]
    async fn a_stall_is_remembered_against_the_peer_for_every_other_track() {
        let root = tempfile::tempdir().unwrap();
        let mut addon = addon();
        // The peer book is global and keyed by addon; keep this test's book to
        // itself.
        addon.addon_id = Uuid::new_v4();
        addon.cache_dir = root
            .path()
            .to_owned();

        addon
            .record_peer("deadweight", PeerOutcome::Stalled)
            .await;
        addon
            .record_peer("deadweight", PeerOutcome::Stalled)
            .await;
        let history = addon
            .peer_history(&["deadweight".to_string()])
            .await;

        assert_eq!(
            history
                .get("deadweight")
                .map(|(tier, _)| *tier),
            Some(2),
            "a peer that stalled twice is demoted for every recording, not just \
             the one it ruined"
        );
    }

    #[test]
    fn a_peer_slower_than_the_recording_plays_is_judged_too_slow() {
        let past_grace = RATE_GRACE * 2;
        let seconds = past_grace.as_secs();

        // Nothing is judged inside the grace period: a slow handshake and
        // slskd's first flush are not a verdict on the peer.
        assert!(!falls_behind(0, RATE_GRACE / 2, 100_000));
        // Exactly real time is good enough; the bar is 1.0x, not a margin above.
        assert!(!falls_behind(100_000 * seconds, past_grace, 100_000));
        // Half real time never stalls, so without this check the peer was kept
        // and the player underran for the whole track.
        assert!(falls_behind(50_000 * seconds, past_grace, 100_000));
        // An unknown duration means there is no bar to apply.
        assert!(!falls_behind(1, past_grace, 0));
    }

    #[tokio::test]
    async fn a_playback_lead_is_built_before_the_response_is_answered() {
        use http_body_util::BodyExt;

        let root = tempfile::tempdir().unwrap();
        let (mut addon, state, server) = fake_slskd(
            root.path()
                .to_owned(),
        )
        .await;
        addon.addon_id = Uuid::new_v4();
        addon.prebuffer_seconds = 2;
        let partial = root
            .path()
            .join("growing.flac");
        tokio::fs::write(&partial, vec![1u8; 4_096])
            .await
            .unwrap();
        let batch_id = Uuid::new_v4();
        let filename = "artist\\album\\track.flac";
        state
            .batches
            .lock()
            .await
            .insert(
                batch_id.to_string(),
                serde_json::json!({
                    "transfers": [{
                        "id": Uuid::new_v4().to_string(),
                        "filename": filename,
                        "state": "InProgress",
                        "incompleteFilename": partial,
                        "bytesTransferred": 4_096
                    }]
                }),
            );

        // Two seconds of lead at 10 KiB/s of audio is 20 KiB; only 4 KiB exists.
        let writer = partial.clone();
        let state_for_writer = state.clone();
        let batch_for_writer = batch_id.to_string();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(250)).await;
            tokio::fs::write(&writer, vec![1u8; 40_960])
                .await
                .unwrap();
            let mut batches = state_for_writer
                .batches
                .lock()
                .await;
            let batch = batches
                .get_mut(&batch_for_writer)
                .unwrap();
            batch["transfers"][0]["bytesTransferred"] =
                serde_json::json!(40_960);
            batch["transfers"][0]["state"] =
                serde_json::json!("Completed, Succeeded");
            batch["transfers"][0]["localFilename"] =
                serde_json::json!(writer);
        });

        let started = Instant::now();
        let response = addon
            .serve_growing(
                &StreamDescriptor::SlskdGrowing {
                    addon_id: addon.addon_id,
                    batch_id,
                    cache_key: Uuid::new_v4(),
                    username: "peer".into(),
                    filename: filename.into(),
                    size: 40_960,
                    required_rate: 10_240,
                },
                &http::HeaderMap::new(),
            )
            .await
            .unwrap();

        assert!(
            started.elapsed() >= Duration::from_millis(200),
            "answering on the first chunk leaves the player with no buffer at \
             all; the response must wait for the configured lead"
        );
        let body = response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(body.len(), 40_960);
        server.abort();
    }

    #[tokio::test]
    async fn a_completed_transfer_follows_its_file_into_the_published_location() {
        use http_body_util::BodyExt;

        let root = tempfile::tempdir().unwrap();
        let (mut addon, state, server) = fake_slskd(
            root.path()
                .to_owned(),
        )
        .await;
        addon.stall_timeout = Duration::from_secs(5);
        tokio::fs::create_dir_all(&addon.cache_dir)
            .await
            .unwrap();
        let batch_id = Uuid::new_v4();
        let cache_key = Uuid::new_v4();
        let filename = "artist\\album\\test.flac";
        // A succeeded transfer whose staging file is already gone: exactly the
        // window in which publication moves the recording to its permanent
        // home. Condemning the peer here failed playbacks that had just
        // succeeded.
        state
            .batches
            .lock()
            .await
            .insert(
                batch_id.to_string(),
                serde_json::json!({
                    "transfers": [{
                        "id": Uuid::new_v4().to_string(),
                        "filename": filename,
                        "state": "Completed, Succeeded",
                        "localFilename": root.path().join("already-moved.flac"),
                        "bytesTransferred": 4
                    }]
                }),
            );

        let published = addon
            .cache_dir
            .join(format!("{cache_key}.audio"));
        let publisher = addon.clone();
        let published_for_writer = published.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            tokio::fs::write(&published_for_writer, b"abcd")
                .await
                .unwrap();
            let info = StreamInfo {
                descriptor: StreamDescriptor::Local(published_for_writer),
                size: Some(4),
                probe_data: Some(Default::default()),
                ..Default::default()
            };
            tokio::fs::write(
                publisher
                    .cache_dir
                    .join(format!("{cache_key}.json")),
                serde_json::to_vec(&info).unwrap(),
            )
            .await
            .unwrap();
        });

        let response = addon
            .serve_growing(
                &StreamDescriptor::SlskdGrowing {
                    addon_id: addon.addon_id,
                    batch_id,
                    cache_key,
                    username: "good".into(),
                    filename: filename.into(),
                    size: 4,
                    required_rate: 0,
                },
                &http::HeaderMap::new(),
            )
            .await
            .expect("publication must not fail a completed playback");
        let body = response
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes();
        assert_eq!(&body[..], b"abcd");
        assert!(
            !addon
                .candidate_is_failed(cache_key, &fixture_candidate("good", 4))
                .await,
            "the peer delivered the whole recording and must not be retired"
        );
        server.abort();
    }

    #[tokio::test]
    async fn a_stalled_peer_is_retired_instead_of_hanging_the_response() {
        let root = tempfile::tempdir().unwrap();
        let (mut addon, state, server) = fake_slskd(
            root.path()
                .to_owned(),
        )
        .await;
        addon.stall_timeout = Duration::from_millis(200);
        // The peer book is global and keyed by addon; keep this test's book to
        // itself.
        addon.addon_id = Uuid::new_v4();
        let batch_id = Uuid::new_v4();
        let cache_key = Uuid::new_v4();
        let filename = "artist\\album\\test.flac";
        state
            .batches
            .lock()
            .await
            .insert(
                batch_id.to_string(),
                serde_json::json!({
                    "transfers": [{
                        "id": Uuid::new_v4().to_string(),
                        "filename": filename,
                        "state": "InProgress",
                        "bytesTransferred": 0
                    }]
                }),
            );
        let descriptor = StreamDescriptor::SlskdGrowing {
            addon_id: addon.addon_id,
            batch_id,
            cache_key,
            username: "stalled".into(),
            filename: filename.into(),
            size: 4096,
            required_rate: 0,
        };
        ACTIVE_ACQUISITIONS
            .lock()
            .await
            .insert(cache_key, StreamInfo {
                descriptor: descriptor.clone(),
                ..Default::default()
            });

        let started = Instant::now();
        let result = addon
            .serve_growing(&descriptor, &http::HeaderMap::new())
            .await;

        assert!(
            result.is_err(),
            "the response must fail instead of promising bytes that never come"
        );
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "a stalled peer must not hold the request open"
        );
        assert!(
            addon
                .candidate_is_failed(
                    cache_key,
                    &fixture_candidate("stalled", 4096)
                )
                .await,
            "the dead peer is excluded from the retry"
        );
        assert!(
            !ACTIVE_ACQUISITIONS
                .lock()
                .await
                .contains_key(&cache_key),
            "and the retry must not be answered with the same dead descriptor"
        );
        server.abort();
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reuses_existing_shared_artist_directory_without_chmod() {
        use std::os::unix::fs::PermissionsExt;

        let root = tempfile::tempdir().unwrap();
        let artist = root
            .path()
            .join("Panic! at the Disco");
        tokio::fs::create_dir(&artist)
            .await
            .unwrap();
        tokio::fs::set_permissions(&artist, std::fs::Permissions::from_mode(0o2750))
            .await
            .unwrap();

        let resolved = ensure_shared_artist_dir(root.path(), "Panic! at the Disco")
            .await
            .unwrap();

        assert_eq!(resolved, artist);
        assert_eq!(
            tokio::fs::metadata(resolved)
                .await
                .unwrap()
                .permissions()
                .mode()
                & 0o7777,
            0o2750
        );
    }

    fn track() -> db::Media {
        db::Media {
            title: "Weird Fishes".into(),
            runtime: Some(321),
            ..Default::default()
        }
    }

    fn response(
        username: &str,
        free: bool,
        queue: i64,
        speed: i64,
        files: Vec<SearchFile>,
    ) -> SearchResponse {
        SearchResponse {
            username: username.into(),
            has_free_upload_slot: free,
            upload_speed: speed,
            queue_length: queue,
            files,
        }
    }

    fn file(filename: &str, size: i64, length: Option<i64>) -> SearchFile {
        SearchFile {
            filename: filename.into(),
            size,
            length,
            bit_rate: None,
            bit_depth: Some(16),
            sample_rate: Some(44100),
            is_locked: false,
        }
    }

    #[test]
    fn recording_match_requires_title_in_filename_and_artist_in_path() {
        assert!(matches_recording(
            "Music\\Radiohead\\In Rainbows\\04 - Weird Fishes.flac",
            "weird fishes",
            Some("radiohead"),
        ));
        // Right song, wrong artist: a cover must not satisfy the request.
        assert!(!matches_recording(
            "Music\\Lounge Covers\\04 - Weird Fishes.flac",
            "weird fishes",
            Some("radiohead"),
        ));
        // Artist present, different song.
        assert!(!matches_recording(
            "Music\\Radiohead\\In Rainbows\\05 - All I Need.flac",
            "weird fishes",
            Some("radiohead"),
        ));
        // Artist in the directory, not the filename — the common Soulseek case.
        assert!(matches_recording(
            "Radiohead\\01 Weird Fishes.flac",
            "weird fishes",
            Some("radiohead"),
        ));
    }

    #[test]
    fn release_suffix_does_not_block_a_match_or_search_title() {
        let title = "Ghost Train (1994/live at Elysée Montmartre, Paris)";
        let variants = music_title_variants(title);
        assert_eq!(core_search_title(title), "Ghost Train");
        assert!(matches_recording_variants(
            "Music\\Counting Crows\\08 - Ghost Train.flac",
            &variants,
            Some("counting crows"),
        ));
    }

    #[test]
    fn typographic_variants_still_match() {
        // Soulseek filenames use whatever apostrophe the ripper emitted.
        assert!(matches_recording(
            "Adele\\21\\03 Don\u{2019}t You Remember.flac",
            &normalize_music_identity("Don't You Remember"),
            Some("adele"),
        ));
    }

    /// A title containing a character that is illegal in a filename used to be
    /// unmatchable: no peer can share `In the Flesh?` under that name, so every
    /// offer was rejected and the track was reported unavailable forever.
    #[test]
    fn filename_illegal_characters_in_a_title_still_match() {
        let variants = music_title_variants("In the Flesh?");
        // Peers drop the character, or substitute a separator for it.
        for filename in [
            "Pink Floyd\\The Wall\\01 - In the Flesh.flac",
            "Pink Floyd\\The Wall\\01 In the Flesh-.flac",
            "Pink Floyd\\The Wall\\1. In The Flesh_.flac",
        ] {
            assert!(
                matches_recording_variants(filename, &variants, Some("pink floyd")),
                "{filename} should match a title whose '?' cannot be filed"
            );
        }
        // A different song on the same album must still be rejected.
        assert!(!matches_recording_variants(
            "Pink Floyd\\The Wall\\02 - The Thin Ice.flac",
            &variants,
            Some("pink floyd"),
        ));
    }

    /// The substitution has to converge from both directions, and an artist
    /// whose name carries a slash is filed the same inconsistent way.
    #[test]
    fn separator_substitutions_converge() {
        let variants = music_title_variants("Pop Sh*t (feat. Pharrell)");
        for filename in [
            "Tyler\\05 - Pop Sh-t.flac",
            "Tyler\\05 - Pop Sh_t.flac",
            "Tyler\\05 - Pop Sht.flac",
        ] {
            assert!(
                matches_recording_variants(filename, &variants, Some("tyler")),
                "{filename} should match 'Pop Sh*t'"
            );
        }
        assert_eq!(normalize_filename_identity("AC/DC"), "acdc");
        assert!(matches_recording_variants(
            "AC-DC\\Back in Black\\06 - Back in Black.flac",
            &music_title_variants("Back in Black"),
            Some(&normalize_filename_identity("AC/DC")),
        ));
    }

    #[test]
    fn a_logging_in_session_is_not_a_usable_one() {
        let logged_in = |state: &str| {
            ServerSession {
                state: state.into(),
            }
            .is_logged_in()
        };
        assert!(logged_in("Connected, LoggedIn"));
        assert!(logged_in("connected, loggedin"));
        // The states that made every search fail with HTTP 409.
        assert!(!logged_in("Connected, LoggingIn"));
        assert!(!logged_in("Disconnected"));
        assert!(!logged_in(""));
    }

    /// A down session must be reported as a failure, not as "no peers have it" —
    /// otherwise a relogin window looks exactly like an unavailable recording.
    #[tokio::test]
    async fn a_down_soulseek_session_fails_instead_of_reporting_no_streams() {
        use axum::{routing::get, Router};
        let router = Router::new().route(
            "/api/v0/application",
            get(|| async { axum::Json(serde_json::json!({"server":{"state":"Connected, LoggingIn"}})) }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap();
        let mut addon = addon();
        addon.base_url = format!(
            "http://{}",
            listener
                .local_addr()
                .unwrap()
        );
        tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .unwrap()
        });
        let error = addon
            .await_session(Instant::now() + Duration::from_millis(300))
            .await
            .expect_err("a session that is still logging in must not look searchable");
        assert!(
            error
                .to_string()
                .contains("not logged in"),
            "unexpected error: {error:#}"
        );
    }

    /// slskd's own API being unreachable must not become a second failure mode:
    /// fall through and let the search report the real problem.
    #[tokio::test]
    async fn an_unreadable_application_endpoint_does_not_block_a_search() {
        let mut addon = addon();
        addon.base_url = "http://127.0.0.1:1".into();
        addon
            .await_session(Instant::now() + Duration::from_millis(200))
            .await
            .expect("an unreadable /application must not fail the acquisition");
    }

    #[test]
    fn ranking_prefers_format_then_a_free_slot_over_raw_speed() {
        let addon = addon();
        let media = track();
        let ranked = addon.candidates(
            &[
                response(
                    "fast-but-queued",
                    false,
                    12,
                    9_000_000,
                    vec![file("Radiohead\\Weird Fishes.flac", 40_000_000, Some(321))],
                ),
                response(
                    "free-slot",
                    true,
                    0,
                    400_000,
                    vec![file("Radiohead\\Weird Fishes.flac", 40_000_000, Some(321))],
                ),
                response(
                    "lossy",
                    true,
                    0,
                    9_000_000,
                    vec![file("Radiohead\\Weird Fishes.mp3", 8_000_000, Some(321))],
                ),
            ],
            &media,
            Some("Radiohead"),
        );
        let order: Vec<&str> = ranked
            .iter()
            .map(|candidate| {
                candidate
                    .username
                    .as_str()
            })
            .collect();
        assert_eq!(order, ["free-slot", "fast-but-queued", "lossy"]);
    }

    #[test]
    fn ranking_prefers_a_faster_same_format_copy_over_higher_resolution() {
        let addon = addon();
        let media = track();
        let mut high_resolution = file(
            "Radiohead\\Weird Fishes (24bit-96kHz).flac",
            85_000_000,
            Some(321),
        );
        high_resolution.bit_depth = Some(24);
        high_resolution.sample_rate = Some(96_000);
        let ranked = addon.candidates(
            &[response(
                "peer",
                true,
                0,
                1_000_000,
                vec![
                    high_resolution,
                    file("Radiohead\\Weird Fishes (CD).flac", 27_000_000, Some(321)),
                ],
            )],
            &media,
            Some("Radiohead"),
        );
        assert!(
            ranked[0]
                .filename
                .ends_with("(CD).flac")
        );
    }

    #[test]
    fn rejects_locked_unlisted_formats_and_wrong_durations() {
        let addon = addon();
        let media = track();
        let mut locked = file("Radiohead\\Weird Fishes.flac", 40_000_000, Some(321));
        locked.is_locked = true;
        let ranked = addon.candidates(
            &[response(
                "peer",
                true,
                0,
                1,
                vec![
                    locked,
                    // Unlisted format.
                    file("Radiohead\\Weird Fishes.wav", 90_000_000, Some(321)),
                    // A whole-album file wearing the track's name.
                    file("Radiohead\\Weird Fishes.flac", 400_000_000, Some(2702)),
                ],
            )],
            &media,
            Some("Radiohead"),
        );
        assert!(ranked.is_empty());
    }

    #[test]
    fn rejects_lossy_below_the_bitrate_floor() {
        let addon = addon();
        let media = track();
        let mut poor = file("Radiohead\\Weird Fishes.mp3", 3_000_000, Some(321));
        poor.bit_rate = Some(128);
        let mut good = file("Radiohead\\Weird Fishes.mp3", 8_000_000, Some(321));
        good.bit_rate = Some(320);
        let ranked = addon.candidates(
            &[response("peer", true, 0, 1, vec![poor, good])],
            &media,
            Some("Radiohead"),
        );
        assert_eq!(ranked.len(), 1);
        assert_eq!(ranked[0].size, 8_000_000);
    }

    #[test]
    fn a_peer_reported_duration_is_optional() {
        let addon = addon();
        let media = track();
        let ranked = addon.candidates(
            &[response(
                "peer",
                true,
                0,
                1,
                vec![file("Radiohead\\Weird Fishes.flac", 40_000_000, None)],
            )],
            &media,
            Some("Radiohead"),
        );
        assert_eq!(ranked.len(), 1);
    }

    /// `await_session` decides whether waiting can help from these three real
    /// `/application` shapes, so a field rename upstream must fail here rather
    /// than silently turning every reconnect window back into a hard failure.
    #[test]
    fn application_state_exposes_the_reconnect_schedule() {
        let healthy: ApplicationState = serde_json::from_str(
            r#"{"server":{"state":"Connected, LoggedIn","isLoggedIn":true},
                "connectionWatchdog":{"isEnabled":false,"isAttemptingConnection":false}}"#,
        )
        .expect("healthy state");
        assert!(
            healthy
                .server
                .is_logged_in()
        );

        let scheduled: ApplicationState = serde_json::from_str(
            r#"{"server":{"state":"Disconnected"},
                "connectionWatchdog":{"isEnabled":true,"isAttemptingConnection":true,
                "nextAttemptAt":"2026-10-16T04:05:06Z"}}"#,
        )
        .expect("scheduled retry");
        assert!(
            !scheduled
                .server
                .is_logged_in()
        );
        assert!(
            scheduled
                .connection_watchdog
                .is_attempting_connection
        );
        assert!(
            scheduled
                .connection_watchdog
                .next_attempt_at
                .is_some()
        );

        // An attempt in flight reports no next time; a half-established login
        // is still not usable for searching.
        let in_flight: ApplicationState = serde_json::from_str(
            r#"{"server":{"state":"Connected, LoggingIn"},
                "connectionWatchdog":{"isEnabled":true,"isAttemptingConnection":true}}"#,
        )
        .expect("in-flight attempt");
        assert!(
            !in_flight
                .server
                .is_logged_in()
        );
        assert!(
            in_flight
                .connection_watchdog
                .next_attempt_at
                .is_none()
        );

        // A payload with no watchdog key at all must not fail to parse: that
        // would turn a session check into a hard error on older slskd builds.
        let legacy: ApplicationState =
            serde_json::from_str(r#"{"server":{"state":"Disconnected"}}"#)
                .expect("legacy payload");
        assert!(
            !legacy
                .connection_watchdog
                .is_attempting_connection
        );
    }

    /// A share scan starves slskd's search handling for three to four minutes,
    /// so it must not start while a listener is still pulling tracks.
    /// A refusal and a failed decode are different failures and must be
    /// treated differently: the first peer might work next time, the second
    /// never will.
    #[tokio::test]
    async fn a_copy_that_failed_to_decode_is_barred_far_longer_than_a_refusal() {
        let addon = addon();
        let key = Uuid::new_v4();
        let refused = fixture_candidate("refused_peer", 10);
        let mut undecodable = fixture_candidate("bad_file_peer", 10);
        undecodable.filename = "artist\\album\\broken.flac".into();

        addon
            .mark_candidate_failed(key, &refused.username, &refused.filename)
            .await;
        addon
            .mark_candidate_unusable(key, &undecodable.username, &undecodable.filename)
            .await;

        assert_eq!(
            addon
                .candidate_failure(key, &refused)
                .await,
            Some(FailedKind::Transient),
            "a refusal stays a last resort"
        );
        assert_eq!(
            addon
                .candidate_failure(key, &undecodable)
                .await,
            Some(FailedKind::Unusable),
            "a file that did not decode is not a last resort"
        );
        // The bar is per (recording, peer, file): the same peer offering a
        // different file, and a different recording entirely, stay eligible.
        let other_file = fixture_candidate("bad_file_peer", 10);
        assert_eq!(
            addon
                .candidate_failure(key, &other_file)
                .await,
            None,
            "only the one bad copy is barred, not the peer"
        );
        assert_eq!(
            addon
                .candidate_failure(Uuid::new_v4(), &undecodable)
                .await,
            None,
            "another recording is unaffected"
        );
        assert!(
            UNUSABLE_CANDIDATE_TTL > FAILED_CANDIDATE_TTL * 10,
            "a retry must not outlive the bar the way it outlived the 30 minute one"
        );
    }

    /// The funnel counts are the only way a thin candidate pool is visible in
    /// the log, so each filter must report the stage it rejected at.
    #[test]
    fn rejected_offers_report_which_filter_removed_them() {
        let addon = addon();
        let media = track();
        let titles = music_title_variants(&media.title);
        let resp = response("peer", true, 0, 1, vec![]);

        let reason = |f: SearchFile| {
            addon
                .candidate(&resp, &f, &media, &titles, Some("radiohead"))
                .err()
        };

        // Wrong extension entirely.
        assert_eq!(
            reason(file("Radiohead\\Weird Fishes.txt", 1000, Some(321))),
            Some(Reject::Format)
        );
        // Right name, duration far from the recording's 321 s.
        assert_eq!(
            reason(file("Radiohead\\Weird Fishes.flac", 1000, Some(120))),
            Some(Reject::Duration)
        );
        // A different recording by the same artist.
        assert_eq!(
            reason(file("Radiohead\\Bodysnatchers.flac", 1000, Some(321))),
            Some(Reject::Title)
        );
        // Locked files are unusable before any other check.
        let mut locked = file("Radiohead\\Weird Fishes.flac", 1000, Some(321));
        locked.is_locked = true;
        assert_eq!(reason(locked), Some(Reject::Unusable));
        // And a good offer still survives.
        assert!(
            addon
                .candidate(
                    &resp,
                    &file("Radiohead\\Weird Fishes.flac", 1000, Some(321)),
                    &media,
                    &titles,
                    Some("radiohead")
                )
                .is_ok()
        );
    }

    #[test]
    fn a_share_scan_waits_for_acquisitions_to_stop() {
        let quiet = SlskdAddon::SCAN_QUIET_PERIOD;

        // Nothing happening for long enough: scan.
        assert!(SlskdAddon::scan_window_ready(quiet, false));
        assert!(SlskdAddon::scan_window_ready(
            quiet + Duration::from_secs(60),
            false
        ));

        // A transfer in flight blocks the scan however long the gap has been;
        // this is the album-track-two case that used to break.
        assert!(!SlskdAddon::scan_window_ready(
            quiet + Duration::from_secs(600),
            true
        ));

        // Idle but not for long enough: the next track is probably still coming.
        assert!(!SlskdAddon::scan_window_ready(
            quiet - Duration::from_secs(1),
            false
        ));
        assert!(!SlskdAddon::scan_window_ready(Duration::ZERO, false));
    }

    #[test]
    fn transfer_states_separate_queued_from_dead() {
        let queued = Transfer {
            id: "1".into(),
            filename: "a".into(),
            state: "Queued, Remotely".into(),
            bytes_transferred: 0,
            incomplete_filename: None,
            local_filename: None,
        };
        assert!(!queued.succeeded() && !queued.failed());
        let progressing = Transfer {
            state: "InProgress".into(),
            ..queued.clone()
        };
        assert!(!progressing.succeeded() && !progressing.failed());
        let done = Transfer {
            state: "Completed, Succeeded".into(),
            ..queued.clone()
        };
        assert!(done.succeeded() && !done.failed());
        for state in [
            "Completed, Errored",
            "Completed, Cancelled",
            "Completed, Rejected",
            "Completed, TimedOut",
        ] {
            let dead = Transfer {
                state: state.into(),
                ..queued.clone()
            };
            assert!(dead.failed(), "{state} should be terminal");
        }
    }

    #[test]
    fn extensions_are_parsed_from_windows_style_paths() {
        assert_eq!(extension_of("a\\b\\c.FLAC").as_deref(), Some("flac"));
        assert_eq!(extension_of("a\\b\\noextension"), None);
        assert_eq!(extension_of("a\\b\\c.toolongextension"), None);
    }
    #[derive(Clone)]
    struct FakeSlskd {
        root: PathBuf,
        audio: Arc<Vec<u8>>,
        batches: Arc<
            tokio::sync::Mutex<std::collections::HashMap<String, serde_json::Value>>,
        >,
        enqueues: Arc<std::sync::atomic::AtomicUsize>,
        cancels: Arc<std::sync::atomic::AtomicUsize>,
    }

    async fn fake_slskd(
        root: PathBuf,
    ) -> (SlskdAddon, FakeSlskd, tokio::task::JoinHandle<()>) {
        use axum::{
            Json, Router,
            extract::{Path, State},
            routing::{delete, get, post},
        };
        let audio_path = root.join("fixture.flac");
        let status = tokio::process::Command::new("ffmpeg")
            .args([
                "-nostdin",
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "sine=frequency=440:duration=1",
                "-y",
            ])
            .arg(&audio_path)
            .status()
            .await
            .unwrap();
        assert!(status.success());
        let state = FakeSlskd {
            root: root.clone(),
            audio: Arc::new(
                tokio::fs::read(audio_path)
                    .await
                    .unwrap(),
            ),
            batches: Default::default(),
            enqueues: Default::default(),
            cancels: Default::default(),
        };
        async fn enqueue(
            State(s): State<FakeSlskd>,
            Json(body): Json<serde_json::Value>,
        ) -> Json<serde_json::Value> {
            s.enqueues
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let id = body["id"]
                .as_str()
                .unwrap();
            let directory = s
                .root
                .join(
                    body["options"]["destination"]
                        .as_str()
                        .unwrap(),
                );
            tokio::fs::create_dir_all(&directory)
                .await
                .unwrap();
            let stalled = body["username"] == "stalled";
            let bad = body["username"] == "bad";
            if !stalled {
                let bytes = if bad {
                    vec![
                        0u8;
                        s.audio
                            .len()
                    ]
                } else {
                    s.audio
                        .as_ref()
                        .clone()
                };
                tokio::fs::write(directory.join("sanitized.flac"), bytes)
                    .await
                    .unwrap();
            }
            s.batches.lock().await.insert(id.to_owned(), serde_json::json!({"transfers": [{
                "id": id, "filename": body["files"][0]["filename"],
                "state": if stalled { "Queued, Remotely" } else { "Completed, Succeeded" }
            }]}));
            Json(serde_json::json!({}))
        }
        async fn batch(
            State(s): State<FakeSlskd>,
            Path(id): Path<String>,
        ) -> Json<serde_json::Value> {
            Json(
                s.batches
                    .lock()
                    .await
                    .get(&id)
                    .cloned()
                    .unwrap(),
            )
        }
        async fn cancel(State(s): State<FakeSlskd>) -> axum::http::StatusCode {
            s.cancels
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            axum::http::StatusCode::NO_CONTENT
        }
        let router = Router::new()
            .route("/api/v0/transfers/downloads/batches", post(enqueue))
            .route("/api/v0/transfers/downloads/batches/{id}", get(batch))
            .route(
                "/api/v0/transfers/downloads/{username}/{id}",
                delete(cancel),
            )
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap();
        let mut addon = addon();
        addon.base_url = format!(
            "http://{}",
            listener
                .local_addr()
                .unwrap()
        );
        addon.download_dir = root.clone();
        addon.cache_dir = root.join("persistent");
        addon.hedge_delay = Duration::from_millis(10);
        let server = tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .unwrap()
        });
        (addon, state, server)
    }

    #[tokio::test]
    async fn growing_slskd_stream_delivers_partial_range_before_download_finishes() {
        use http_body_util::BodyExt;
        use std::str::FromStr;

        let root = tempfile::tempdir().unwrap();
        let (addon, state, server) = fake_slskd(
            root.path()
                .to_owned(),
        )
        .await;
        let partial = root
            .path()
            .join("incoming.flac");
        tokio::fs::write(&partial, b"ab")
            .await
            .unwrap();
        let batch_id = Uuid::new_v4();
        let filename = "Artist - Track.flac";
        state
            .batches
            .lock()
            .await
            .insert(
                batch_id.to_string(),
                serde_json::json!({
                    "transfers": [{
                        "id": Uuid::new_v4().to_string(),
                        "filename": filename,
                        "state": "InProgress",
                        "incompleteFilename": partial,
                        "bytesTransferred": 2
                    }]
                }),
            );

        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::RANGE,
            http::HeaderValue::from_str("bytes=0-3").unwrap(),
        );
        let response = addon
            .serve_growing(
                &StreamDescriptor::SlskdGrowing {
                    addon_id: addon.addon_id,
                    batch_id,
                    cache_key: Uuid::new_v4(),
                    username: "peer".into(),
                    filename: filename.into(),
                    size: 4,
                    required_rate: 0,
                },
                &headers,
            )
            .await
            .unwrap();
        assert_eq!(response.status(), http::StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            response.headers()[http::header::CONTENT_RANGE],
            "bytes 0-3/4"
        );

        let state_for_writer = state.clone();
        let partial_for_writer = partial.clone();
        let batch_id_for_writer = batch_id.to_string();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            use tokio::io::AsyncWriteExt;
            let mut file = tokio::fs::OpenOptions::new()
                .append(true)
                .open(partial_for_writer)
                .await
                .unwrap();
            file.write_all(b"cd")
                .await
                .unwrap();
            let mut batches = state_for_writer
                .batches
                .lock()
                .await;
            batches
                .get_mut(&batch_id_for_writer)
                .unwrap()["transfers"][0]["state"] =
                serde_json::json!("Completed, Succeeded");
        });

        let mut body = response
            .into_body()
            .into_data_stream();
        let first = tokio::time::timeout(Duration::from_millis(100), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(&first[..], b"ab");
        let second = tokio::time::timeout(Duration::from_secs(1), body.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(&second[..], b"cd");
        assert!(
            body.next()
                .await
                .is_none()
        );
        server.abort();
    }

    fn fixture_candidate(peer: &str, size: usize) -> Candidate {
        Candidate {
            username: peer.into(),
            filename: "artist\\album\\test.flac".into(),
            size: size as i64,
            format_rank: 0,
            free_slot: true,
            queue_length: 0,
            upload_speed: 1000,
            quality_rank: 0,
            extension: "flac".into(),
        }
    }

    #[tokio::test]
    async fn batch_acquisition_decodes_and_replays_offline_after_restart() {
        let root = tempfile::tempdir().unwrap();
        let (addon, state, server) = fake_slskd(
            root.path()
                .to_owned(),
        )
        .await;
        let media = db::Media {
            id: Uuid::new_v4(),
            title: "test".into(),
            runtime: Some(1),
            ..Default::default()
        };
        let info = addon
            .acquire(
                vec![fixture_candidate(
                    "good",
                    state
                        .audio
                        .len(),
                )],
                &media,
            )
            .await
            .unwrap();
        let key = addon.cache_key(&media);
        let StreamDescriptor::Local(ref path) = info.descriptor else {
            panic!()
        };
        assert_eq!(
            tokio::fs::read(path)
                .await
                .unwrap(),
            *state.audio
        );
        server.abort();
        let restarted = addon.clone();
        let start = Instant::now();
        for _ in 0..100 {
            assert!(
                restarted
                    .cached(key)
                    .await
                    .is_some()
            );
        }
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "warm lookup averaged over 20 ms"
        );
        assert_eq!(
            state
                .enqueues
                .load(std::sync::atomic::Ordering::SeqCst),
            1
        );
        tokio::fs::write(path, b"truncated")
            .await
            .unwrap();
        assert!(
            restarted
                .cached(key)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn publishing_leaves_no_staged_copy_behind() {
        let root = tempfile::tempdir().unwrap();
        let (addon, state, server) = fake_slskd(
            root.path()
                .to_owned(),
        )
        .await;
        let media = db::Media {
            id: Uuid::new_v4(),
            title: "test".into(),
            runtime: Some(1),
            ..Default::default()
        };
        addon
            .acquire(
                vec![fixture_candidate(
                    "good",
                    state
                        .audio
                        .len(),
                )],
                &media,
            )
            .await
            .unwrap();

        // Staging holds a full-size copy of every recording. Leaving it behind
        // is an unbounded disk leak, and it used to be unbounded *silently*
        // because slskd owned the directory and both cleanup paths discarded
        // their errors.
        let staged: Vec<_> = walk_files(
            &root
                .path()
                .join("remux-acquire"),
        )
        .await;
        assert!(
            staged.is_empty(),
            "staged downloads survived publication: {staged:?}"
        );
        server.abort();
    }

    async fn walk_files(root: &Path) -> Vec<PathBuf> {
        let mut found = Vec::new();
        let mut queue = vec![root.to_owned()];
        while let Some(directory) = queue.pop() {
            let Ok(mut entries) = tokio::fs::read_dir(&directory).await else {
                continue;
            };
            while let Ok(Some(entry)) = entries
                .next_entry()
                .await
            {
                match entry
                    .file_type()
                    .await
                {
                    Ok(kind) if kind.is_dir() => queue.push(entry.path()),
                    Ok(_) => found.push(entry.path()),
                    Err(_) => {}
                }
            }
        }
        found
    }

    #[tokio::test]
    async fn invalid_audio_falls_through_and_cancelled_race_cleans_up() {
        let root = tempfile::tempdir().unwrap();
        let (addon, state, server) = fake_slskd(
            root.path()
                .to_owned(),
        )
        .await;
        let media = db::Media {
            runtime: Some(1),
            ..Default::default()
        };
        let info = addon
            .acquire(
                vec![
                    fixture_candidate(
                        "bad",
                        state
                            .audio
                            .len(),
                    ),
                    fixture_candidate(
                        "stalled",
                        state
                            .audio
                            .len(),
                    ),
                    fixture_candidate(
                        "good",
                        state
                            .audio
                            .len(),
                    ),
                ],
                &media,
            )
            .await
            .unwrap();
        assert_eq!(
            info.description
                .as_deref(),
            Some("via good")
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            state
                .cancels
                .load(std::sync::atomic::Ordering::SeqCst)
                >= 3
        );
        let result = tokio::time::timeout(
            Duration::from_millis(100),
            addon.acquire(
                vec![fixture_candidate(
                    "stalled",
                    state
                        .audio
                        .len(),
                )],
                &media,
            ),
        )
        .await;
        assert!(result.is_err());
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            state
                .cancels
                .load(std::sync::atomic::Ordering::SeqCst)
                >= 4
        );
        server.abort();
    }
}
