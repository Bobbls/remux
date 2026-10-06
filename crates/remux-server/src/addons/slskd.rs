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
type FailedCandidateKey = (Uuid, String, String);
static FAILED_CANDIDATES: LazyLock<
    tokio::sync::Mutex<HashMap<FailedCandidateKey, Instant>>,
> = LazyLock::new(Default::default);
const FAILED_CANDIDATE_TTL: Duration = Duration::from_secs(2 * 60);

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
}
impl Drop for BatchGuard {
    fn drop(&mut self) {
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
            let _ = tokio::fs::remove_dir_all(
                addon
                    .download_dir
                    .join(format!("remux-acquire/{id}")),
            )
            .await;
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
}

impl SlskdAddon {
    async fn mark_candidate_failed(&self, key: Uuid, username: &str, filename: &str) {
        let now = Instant::now();
        let mut failed = FAILED_CANDIDATES
            .lock()
            .await;
        failed.retain(|_, expires| *expires > now);
        failed.insert(
            (key, username.to_owned(), filename.to_owned()),
            now + FAILED_CANDIDATE_TTL,
        );
    }

    async fn candidate_is_failed(&self, key: Uuid, candidate: &Candidate) -> bool {
        let now = Instant::now();
        let mut failed = FAILED_CANDIDATES
            .lock()
            .await;
        failed.retain(|_, expires| *expires > now);
        failed.contains_key(&(
            key,
            candidate
                .username
                .clone(),
            candidate
                .filename
                .clone(),
        ))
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
        let search_deadline = deadline.min(Instant::now() + COLLECTION_WINDOW);
        loop {
            tokio::time::sleep(Duration::from_millis(100)).await;
            let state: SearchState = self
                .get(&path)
                .await?;
            if state.is_complete() {
                break;
            }
            if state.response_count >= RESPONSE_TARGET
                || Instant::now() >= search_deadline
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
            .map(normalize_music_identity)
            .filter(|value| !value.is_empty());
        let mut candidates: Vec<Candidate> = responses
            .iter()
            .flat_map(|response| {
                response
                    .files
                    .iter()
                    .filter_map(|file| {
                        self.candidate(
                            response,
                            file,
                            media,
                            &titles,
                            artist.as_deref(),
                        )
                    })
            })
            .collect();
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

    fn candidate(
        &self,
        response: &SearchResponse,
        file: &SearchFile,
        media: &db::Media,
        titles: &[String],
        artist: Option<&str>,
    ) -> Option<Candidate> {
        if file.is_locked || file.size <= 0 || file.size as u64 > self.max_bytes {
            return None;
        }
        let extension = extension_of(&file.filename)?;
        let format_rank = self
            .formats
            .iter()
            .position(|format| *format == extension)?;

        // A lossy file below the floor is worse than the local silence it would
        // replace, and it would also be cached forever.
        if is_lossy(&extension)
            && self.min_bitrate > 0
            && file
                .bit_rate
                .is_some_and(|rate| rate < self.min_bitrate)
        {
            return None;
        }

        if !matches_recording_variants(&file.filename, titles, artist) {
            return None;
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
            return None;
        }

        Some(Candidate {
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
        let _cleanup = BatchGuard {
            addon: self.clone(),
            id,
            username: candidate
                .username
                .clone(),
        };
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
        let directory = self
            .download_dir
            .join(destination);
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

    async fn start_batch(&self, candidate: &Candidate) -> Result<Uuid> {
        let id = Uuid::new_v4();
        self.send(
            reqwest::Method::POST,
            "/transfers/downloads/batches",
            Some(serde_json::json!({
                "id": id, "username": candidate.username,
                "files": [{ "filename": candidate.filename, "size": candidate.size }],
                "options": { "destination": format!("remux-acquire/{id}") }
            })),
        )
        .await
        .context("enqueue slskd batch (batch API required)")?;
        Ok(id)
    }

    async fn finish_started_batch(
        &self,
        id: Uuid,
        candidate: Candidate,
        media: db::Media,
        key: Uuid,
    ) -> Result<StreamInfo> {
        let _cleanup = BatchGuard {
            addon: self.clone(),
            id,
            username: candidate
                .username
                .clone(),
        };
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
        let addon = self.clone();
        let batch_id = *batch_id;
        let cache_key = *cache_key;
        let _username = username.clone();
        let filename = filename.clone();
        let content_type = crate::stream::mime_from_path(Path::new(&filename));
        let expected_size = *size;
        let body_stream: std::pin::Pin<
            Box<
                dyn futures_util::Stream<
                        Item = std::result::Result<bytes::Bytes, std::io::Error>,
                    > + Send,
            >,
        > = Box::pin(async_stream::try_stream! {
            use tokio::io::{AsyncReadExt, AsyncSeekExt};
            let mut cursor = start;
            let mut remaining = length;
            let mut opened_path: Option<PathBuf> = None;
            let mut file: Option<tokio::fs::File> = None;
            let mut transfer_state: Option<Transfer> = None;
            let mut last_status = Instant::now() - Duration::from_secs(1);
            let mut buffer = vec![0u8; 64 * 1024];
            while remaining > 0 {
                if transfer_state.is_none() || file.is_none() || last_status.elapsed() >= Duration::from_millis(250) {
                    let batch: Batch = addon.get(&format!("/transfers/downloads/batches/{batch_id}")).await.map_err(std::io::Error::other)?;
                    transfer_state = Some(batch.transfers.iter().find(|item| item.filename == filename)
                        .cloned()
                        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::NotFound, "slskd transfer disappeared"))?);
                    last_status = Instant::now();
                }
                let transfer = transfer_state.as_ref().unwrap();
                if transfer.failed() {
                    addon.mark_candidate_failed(cache_key, &_username, &filename).await;
                    Err(std::io::Error::other(format!("Soulseek transfer failed: {}", transfer.state)))?;
                }
                let path = transfer.incomplete_filename.as_ref().filter(|p| p.exists())
                    .or_else(|| transfer.local_filename.as_ref().filter(|p| p.exists())).cloned()
                    ;
                let path = match path {
                    Some(path) => Some(path),
                    None => addon.cached(cache_key).await.and_then(|info| match info.descriptor {
                        StreamDescriptor::Local(path) => Some(path),
                        _ => None,
                    }),
                };
                if let Some(path) = path {
                    if opened_path.as_ref() != Some(&path) {
                        file = Some(tokio::fs::File::open(&path).await?);
                        file.as_mut().unwrap().seek(std::io::SeekFrom::Start(cursor)).await?;
                        opened_path = Some(path);
                    }
                    let current = file.as_mut().unwrap();
                    let available = current.metadata().await?.len().saturating_sub(cursor);
                    if available > 0 {
                        let count = (available.min(remaining).min(buffer.len() as u64)) as usize;
                        let read = current.read(&mut buffer[..count]).await?;
                        if read > 0 {
                            cursor += read as u64;
                            remaining -= read as u64;
                            yield bytes::Bytes::copy_from_slice(&buffer[..read]);
                            continue;
                        }
                    }
                }
                if transfer.succeeded() && cursor >= expected_size { break; }
                tokio::time::sleep(Duration::from_millis(40)).await;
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
        let expected = if self
            .shared_music_dirs
            .is_empty()
        {
            *path
                == self
                    .cache_dir
                    .join(format!("{key}.audio"))
        } else {
            self.shared_music_dirs
                .iter()
                .any(|root| path.starts_with(root))
        };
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
        let StreamDescriptor::Local(ref source) = info.descriptor else {
            bail!("expected local audio");
        };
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
        tokio::fs::copy(source, temporary.path()).await?;
        temporary
            .persist(&path)
            .map_err(|e| e.error)?;
        #[cfg(unix)]
        if shared {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o640))
                .await?;
        }
        let _ = tokio::fs::remove_file(source).await;
        if let Some(parent) = source.parent() {
            let _ = tokio::fs::remove_dir(parent).await;
        }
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
        if shared {
            self.queue_share_scan();
        }
        Ok(info)
    }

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

async fn ensure_shared_artist_dir(root: &Path, artist: &str) -> Result<PathBuf> {
    tokio::fs::create_dir_all(root).await?;
    let path = root.join(artist);
    match tokio::fs::create_dir(&path).await {
        Ok(()) => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                tokio::fs::set_permissions(
                    &path,
                    std::fs::Permissions::from_mode(0o2770),
                )
                .await?;
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error).context("create shared artist directory"),
    }
    Ok(path)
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

fn music_title_variants(title: &str) -> Vec<String> {
    let full = normalize_music_identity(title);
    let core = normalize_music_identity(&core_search_title(title));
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
    let basename = normalize_music_identity(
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
        Some(artist) => normalize_music_identity(&filename.replace(['\\', '/'], " "))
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
            let mut selected = None;
            for option in &candidates {
                if !self.candidate_is_failed(key, option).await {
                    selected = Some(option.clone());
                    break;
                }
            }
            let candidate = selected
                .or_else(|| candidates.first().cloned())
                .context("no Soulseek candidates found")?;
            let batch_id = match self.start_batch(&candidate).await {
                Ok(batch_id) => batch_id,
                Err(error) => {
                    self.mark_candidate_failed(key, &candidate.username, &candidate.filename)
                        .await;
                    return Err(error);
                }
            };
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
                },
                name: Some(format!("Soulseek · {}", candidate.extension.to_uppercase())),
                description: Some(format!("via {}", candidate.username)),
                filename: Some(candidate.filename.rsplit(['\\', '/']).next().unwrap_or(&candidate.filename).to_string()),
                duration: media.runtime,
                size: Some(candidate.size),
                probe_data: Some(probe),
                ..Default::default()
            };
            ACTIVE_ACQUISITIONS.lock().await.insert(key, info.clone());
            let addon = self.clone();
            let worker_media = media.clone();
            let worker_candidate = candidate.clone();
            let failed_candidate = (candidate.username.clone(), candidate.filename.clone());
            let item_id = media.id;
            tokio::spawn(async move {
                let _slot = slot;
                let result = tokio::time::timeout(
                    Duration::from_secs(15 * 60),
                    addon.finish_started_batch(batch_id, worker_candidate, worker_media, key),
                ).await;
                match result {
                    Ok(Ok(_)) => info!(item_id = %item_id, "Soulseek track verified, cached, and shared"),
                    Ok(Err(error)) => {
                        addon.mark_candidate_failed(key, &failed_candidate.0, &failed_candidate.1).await;
                        warn!(item_id = %item_id, %error, "Soulseek progressive acquisition failed");
                    }
                    Err(_) => {
                        addon.mark_candidate_failed(key, &failed_candidate.0, &failed_candidate.1).await;
                        warn!(item_id = %item_id, "Soulseek progressive acquisition exceeded 15 minute limit");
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
        }
    }

    #[test]
    fn shared_path_components_cannot_escape_the_share_root() {
        assert_eq!(safe_path_component("../Panic!\\Album"), "_Panic!_Album");
        assert_eq!(safe_path_component("  .  "), "Unknown");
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
