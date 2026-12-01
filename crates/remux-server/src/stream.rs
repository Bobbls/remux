use crate::ResultExt;
use async_trait::async_trait;
use axum::{body::Body, http::HeaderMap, response::Response};
use axum_anyhow::ApiResult as Result;
use futures_util::{StreamExt, TryStreamExt};
use http_body_util::{BodyExt, Empty};
use hyper_rustls::HttpsConnector;
use hyper_util::{
    client::legacy::{Client as HyperClient, connect::HttpConnector},
    rt::TokioExecutor,
};
use nutype::nutype;
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    io,
    path::PathBuf,
    sync::{Arc, LazyLock},
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio_util::io::ReaderStream;
use uuid::Uuid;

use crate::AppState;

#[nutype(
    validate(predicate = is_tracker_url),
    derive(Clone, Debug, Display, PartialEq, Eq, Hash, AsRef, Serialize, Deserialize)
)]
pub struct TrackerUrl(String);

pub fn is_tracker_url(s: &str) -> bool {
    let Ok(url) = url::Url::parse(s.trim()) else {
        return false;
    };
    let Some(_) = url.host_str() else {
        return false;
    };
    match url.scheme() {
        "udp" => url
            .port()
            .is_some(),
        "http" | "https" => {
            !url.path()
                .is_empty()
                && url.path() != "/"
        }
        _ => false,
    }
}

/// Typed representation of how a stream is accessed (transport mechanism).
///
/// Each variant maps to a [`StreamSource`] implementation via [`into_source`],
/// or for addon-owned streams, to the addon's [`AddonKind::serve_stream`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub enum StreamDescriptor {
    Http {
        url: String,
        /// HTTP request headers to send when fetching this stream.
        #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
        request_headers: std::collections::HashMap<String, String>,
        /// HTTP response headers to forward to the client.
        #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
        response_headers: std::collections::HashMap<String, String>,
    },
    Local(PathBuf),
    Rtsp {
        url: String,
    },
    Torrent {
        info_hash: String,
        /// Filename hint for multi-file torrents (matched by name).
        file_hint: Option<String>,
        /// Direct file index within the torrent (takes precedence over file_hint).
        file_idx: Option<usize>,
        /// Tracker announce URLs (populated from the stream's `sources`).
        #[serde(default)]
        trackers: Vec<String>,
    },
    Opendal {
        addon_id: Uuid,
        path: String,
    },
    /// A slskd download being written to disk. The owning addon serves bytes
    /// as they arrive and continues the download into the permanent cache.
    SlskdGrowing {
        addon_id: Uuid,
        batch_id: Uuid,
        cache_key: Uuid,
        username: String,
        filename: String,
        size: u64,
        /// Bytes per second the recording needs to play in real time, or zero
        /// when its duration is unknown. A peer that falls far below this is
        /// abandoned so the client's retry can pick a faster one.
        #[serde(default)]
        required_rate: u64,
    },
}

impl Default for StreamDescriptor {
    fn default() -> Self {
        Self::Http {
            url: String::new(),
            request_headers: Default::default(),
            response_headers: Default::default(),
        }
    }
}

impl StreamDescriptor {
    /// True only for a genuine on-disk file — reading it costs nothing beyond
    /// local disk I/O. Every other variant (`Http`/`Rtsp`/`Torrent`/`Opendal`)
    /// means network I/O of some form, even when proxied through our own
    /// stream endpoint. Used to gate operations that are cheap for local files
    /// but expensive (a full remote read) for anything else — e.g. on-demand
    /// subtitle extraction.
    pub fn is_local(&self) -> bool {
        matches!(self, Self::Local(_))
    }

    pub fn http(url: impl Into<String>) -> Self {
        Self::Http {
            url: url.into(),
            request_headers: Default::default(),
            response_headers: Default::default(),
        }
    }

    pub fn rtsp(url: impl Into<String>) -> Self {
        Self::Rtsp { url: url.into() }
    }

    /// The URL of an HTTP source a client can open itself: on a host it can
    /// reach, needing no request headers only we would send.
    pub fn client_reachable_url(&self) -> Option<&str> {
        let Self::Http {
            url,
            request_headers,
            ..
        } = self
        else {
            return None;
        };
        if !request_headers.is_empty() {
            return None;
        }
        url::Url::parse(url)
            .ok()?
            .host_str()
            .is_some_and(|host| !is_internal_host(host))
            .then_some(url.as_str())
    }

    /// The `-headers` value ffprobe expects (`"Name: value\r\n"` lines) for a
    /// stream whose upstream needs request headers. `None` when there are no
    /// headers to send, so a plain HTTP source still probes with the URL alone.
    pub fn request_headers_string(&self) -> Option<String> {
        let Self::Http {
            request_headers, ..
        } = self
        else {
            return None;
        };
        if request_headers.is_empty() {
            return None;
        }
        let mut headers = String::new();
        for (name, value) in request_headers {
            headers.push_str(name);
            headers.push_str(": ");
            headers.push_str(value);
            headers.push_str("\r\n");
        }
        Some(headers)
    }

    /// The URL of an HLS playlist a client can open itself: an `.m3u8` it can
    /// reach (see `client_reachable_url`). A live master playlist ffmpeg
    /// refuses by mistake is handed to the client this way (see
    /// `is_rejected_master_playlist`).
    pub fn passthrough_hls_url(&self) -> Option<&str> {
        self.client_reachable_url()
            .filter(|url| {
                url::Url::parse(url).is_ok_and(|parsed| {
                    parsed
                        .path()
                        .to_ascii_lowercase()
                        .ends_with(".m3u8")
                })
            })
    }

    /// Input URL/path for ffprobe and ffmpeg (server-side tools).
    /// Routes remote sources through the local stream proxy so ffprobe and
    /// ffmpeg share the same reqwest connection pool — the probe's idle
    /// connection is reused for playback, avoiding a second TCP/TLS handshake
    /// that can trigger rate limiting on gateways like stremio.obby.ca.
    /// `Local` → raw filesystem path. `Rtsp` → URL as-is (ffmpeg handles RTSP natively).
    pub fn server_input(&self, media_id: Uuid, port: u16) -> String {
        match self {
            Self::Http { .. } => {
                format!("http://127.0.0.1:{}/stream/{}", port, media_id)
            }
            Self::Rtsp { url } => url.clone(),
            Self::Local(path) => path
                .to_string_lossy()
                .into_owned(),
            Self::Torrent { .. } | Self::Opendal { .. } | Self::SlskdGrowing { .. } => {
                format!("http://127.0.0.1:{}/stream/{}", port, media_id)
            }
        }
    }

    /// URL to hand to the Jellyfin client for direct play.
    /// `Http` streams play directly. Everything else routes through our stream proxy
    /// (client can't access local FS; Torrent/Opendal need server-side resolution).
    pub fn client_url(&self, media_id: Uuid, server_base: &str) -> String {
        match self {
            Self::Http { url, .. } => url.clone(),
            _ => format!("{}/stream/{}", server_base.trim_end_matches('/'), media_id),
        }
    }

    /// The raw HTTP URL for `Http` variants, or `None` for everything else.
    pub fn as_http_url(&self) -> Option<&str> {
        match self {
            Self::Http { url, .. } => Some(url),
            _ => None,
        }
    }

    /// If this descriptor is owned by an addon (needs its credentials/config to
    /// serve), return the addon's ID so the endpoint can dispatch to
    /// `AddonKind::serve_stream` instead of `into_source`.
    pub fn addon_id(&self) -> Option<Uuid> {
        match self {
            Self::Opendal { addon_id, .. } | Self::SlskdGrowing { addon_id, .. } => {
                Some(*addon_id)
            }
            _ => None,
        }

        // Read only until the magic-number prefix is available; servers that
        // ignore Range must not trigger a full download.
        let mut head = Vec::with_capacity(8);
        while head.len() < 8 {
            match response
                .chunk()
                .await
            {
                Ok(Some(chunk)) => head.extend_from_slice(&chunk),
                _ => break,
            }
        }
        Some(
            !ARCHIVE_MAGIC
                .iter()
                .any(|magic| head.starts_with(magic)),
        )
    }

    /// Instantiate the runtime service for self-contained variants.
    /// Do **not** call this for `Opendal` — those must go through the addon.
    pub fn into_source(self) -> Box<dyn StreamSource> {
        match self {
            Self::Http {
                url,
                request_headers,
                response_headers,
            } => Box::new(HttpSource {
                url,
                request_headers,
                response_headers,
            }),
            Self::Local(path) => Box::new(LocalSource { path }),
            Self::Torrent {
                info_hash,
                file_hint,
                file_idx,
                trackers,
            } => Box::new(TorrentSource {
                info_hash,
                file_hint,
                file_idx,
                trackers,
            }),
            Self::Rtsp { .. } => {
                panic!("Rtsp descriptors must be served through the transcode path")
            }
            Self::Opendal { .. } => {
                panic!("Opendal descriptors must be served through their addon")
            }
            Self::SlskdGrowing { .. } => {
                panic!("SlskdGrowing descriptors must be served through their addon")
            }
        }
    }
}

/// Combined stream descriptor and provider metadata stored in `db::Media.stream_info`.
///
/// Replaces the old split between `db::Media.url` (transport) and
/// `db::Media.provider_info` (Stremio metadata). All addons populate whichever
/// fields they have; the rest are `None` / empty.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct StreamInfo {
    /// Access scope for a verified music cache object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_user_id: Option<Uuid>,
    pub descriptor: StreamDescriptor,
    /// Latest time this descriptor is expected to remain usable.
    ///
    /// Addons should populate this when they mint or receive a signed URL.
    /// Older persisted descriptors may omit it; for common HTTP signatures we
    /// also derive it from the URL query without exposing the query itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_until: Option<chrono::DateTime<chrono::Utc>>,
    /// Filename from the provider (e.g. "Movie.2021.1080p.BluRay.mkv").
    /// Used for resolution matching during probe fallback.
    pub filename: Option<String>,
    pub name: Option<String>,
    pub description: Option<String>,
    /// Addon that produced this stream (stamped by the service layer).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// UUID of the addon that produced this stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub addon_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binge_group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream_addon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_id: Option<String>,
    /// Whether the upstream service confirmed this stream is cached. Missing
    /// metadata is not a cache hit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_cached: Option<bool>,
    pub seeders: Option<i64>,
    pub size: Option<i64>,
    pub duration: Option<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subtitles: Vec<crate::sdks::stremio::Subtitle>,
    /// Catchup URL template from M3U `catchup-source` attribute.
    /// `{utc}` / `{utcend}` placeholders are substituted at playback time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catchup_source: Option<String>,
    /// Number of days of catchup available (`catchup-days` attribute).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catchup_days: Option<i64>,
    /// Usenet NZB GUID (the `id` query param from the nzb_url). Used for RemuxDB matching.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usenet_guid: Option<String>,
    /// Usenet indexer name (e.g. "NZBgeek"). Used for RemuxDB matching.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usenet_indexer: Option<String>,
    /// Raw NZB URL (from AIOStreams streamData). Used for RemuxDB matching via indexer_guid.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nzb_url: Option<String>,
    /// Torrent info-hash for the source release (from AIOStreams streamData).
    /// Stored independently of the descriptor so debrid Http streams can match and submit by hash.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub torrent_info_hash: Option<String>,
    /// File index within the torrent (from AIOStreams streamData).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub torrent_file_idx: Option<i32>,
    /// Pre-probed codec/bitrate metadata from the addon.
    /// Extracted into `db::Media.probe_data` on conversion; not persisted here.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_data: Option<crate::api::MediaSourceInfo>,
    /// Stremio `behaviorHints.notWebReady`: the URL is not meant to be opened
    /// directly by a client (it needs a proxy, headers, or a referer).
    #[serde(default, skip_serializing_if = "is_false")]
    pub not_web_ready: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Sizes shown to three significant digits ("11.9 GB") are off by up to 1/200.
const LISTED_SIZE_PRECISION_DIVISOR: u64 = 200;
/// ±0.005 GiB: sizes shown in GiB to two decimals ("0.68 GB") are off by up to
/// half a step, which exceeds 1/200 below 1 GiB.
const LISTED_SIZE_ROUNDING_FLOOR: u64 = (1 << 30) / 200;

impl StreamInfo {
    pub fn is_p2p(&self) -> bool {
        matches!(self.descriptor, StreamDescriptor::Torrent { .. })
    }

    /// True when the file is fetched as it is, with no service in between:
    /// not a torrent, not an NZB, and no debrid service named or reporting a
    /// cache state. Such a stream is as ready to play as a confirmed cache
    /// hit. Seeders or a torrent hash on an HTTP stream mean a torrent
    /// fetched through a service that didn't name itself, so they count as
    /// a service too. `usenet_indexer` doesn't: some addons fill it with the
    /// source of any stream, plain HTTP included. Also holds on the
    /// `to_public_json` view.
    pub fn is_direct(&self) -> bool {
        !self.is_p2p()
            && self
                .service_id
                .is_none()
            && self
                .service_cached
                .is_none()
            && self
                .seeders
                .is_none()
            && self
                .torrent_info_hash
                .is_none()
            && self
                .nzb_url
                .is_none()
            && self
                .usenet_guid
                .is_none()
    }

    /// The URL a client can open itself, or `None` when Stremio marked the
    /// stream `notWebReady`: those URLs are for a proxy, not the client.
    pub fn client_reachable_url(&self) -> Option<&str> {
        if self.not_web_ready {
            None
        } else {
            self.descriptor
                .client_reachable_url()
        }
    }

    pub fn passthrough_hls_url(&self) -> Option<&str> {
        if self.not_web_ready {
            None
        } else {
            self.descriptor
                .passthrough_hls_url()
        }
    }

    /// Redacted view for `remux.provider_info` in API responses. `descriptor`
    /// carries provider credentials (debrid keys in the URL, IPTV
    /// username/password, upstream request headers) that must never reach a
    /// non-admin client — no client reads it, the only consumer is
    /// `device_profile.rs` reading `filename` back out, which stays. A torrent
    /// keeps only its kind and info hash (trackers can carry passkeys), so
    /// ranking can tell it from a direct link. Internal
    /// persistence (`db::Media.stream_info`) uses `StreamInfo`'s own
    /// `Serialize` impl directly and keeps `descriptor` intact.
    pub fn to_public_json(&self) -> Option<serde_json::Value> {
        let mut value = serde_json::to_value(self).ok()?;
        if let Some(obj) = value.as_object_mut() {
            obj.remove("descriptor");
            if let StreamDescriptor::Torrent { info_hash, .. } = &self.descriptor {
                let torrent = StreamDescriptor::Torrent {
                    info_hash: info_hash.clone(),
                    file_hint: None,
                    file_idx: None,
                    trackers: Vec::new(),
                };
                obj.insert(
                    "descriptor".to_string(),
                    serde_json::to_value(torrent).ok()?,
                );
            }
        }
        Some(value)
    }

    /// Torrent identity used for RemuxDB lookup and submission.
    ///
    /// A `Torrent` descriptor is authoritative. Any other transport (notably a
    /// debrid `Http` stream) falls back to the identity preserved from
    /// AIOStreams `streamData.torrent`. `None` when the stream has no torrent
    /// identity at all.
    pub fn torrent_identity(&self) -> Option<(&str, Option<i32>)> {
        match &self.descriptor {
            StreamDescriptor::Torrent {
                info_hash,
                file_idx,
                ..
            } => Some((
                info_hash.as_str(),
                // Indices beyond i32 can't be represented in RemuxDB; treat as unknown.
                file_idx.and_then(|i| i32::try_from(i).ok()),
            )),
            _ => self
                .torrent_info_hash
                .as_deref()
                .map(|hash| (hash, self.torrent_file_idx)),
        }
    }

    /// Whether a probed file of `probed_size` bytes can't be the listed one,
    /// i.e. a resolver failover served another release. remux's own torrent
    /// engine never fails over to another release.
    pub fn is_other_file(&self, probed_size: Option<i64>) -> bool {
        let (Some(listed), Some(probed)) = (
            self.size
                .filter(|&s| s > 0),
            probed_size.filter(|&s| s > 0),
        ) else {
            return false;
        };
        let tolerance = (listed.max(probed) as u64 / LISTED_SIZE_PRECISION_DIVISOR)
            .max(LISTED_SIZE_ROUNDING_FLOOR);
        !self.is_p2p()
            && listed.abs_diff(probed) > tolerance
            && (probed > listed || !self.may_list_release())
    }

    /// NZBs and torrents without a file index may list the whole release,
    /// which no file in it can exceed.
    fn may_list_release(&self) -> bool {
        self.usenet_guid
            .is_some()
            || self
                .nzb_url
                .is_some()
            || matches!(self.torrent_identity(), Some((_, None)))
    }

    pub fn resolution_tag(&self) -> Option<String> {
        let src = self
            .filename
            .as_deref()
            .or(self
                .name
                .as_deref())?;
        crate::db::normalized_screen_size(&hunch::hunch(src), src)
    }

    /// Fill an absent explicit expiry from common absolute UNIX timestamp
    /// query parameters used by signed media URLs.
    pub fn infer_valid_until(&mut self) {
        if self
            .valid_until
            .is_some()
        {
            return;
        }
        let Some(raw_url) = self
            .descriptor
            .as_http_url()
        else {
            return;
        };
        let Ok(url) = url::Url::parse(raw_url) else {
            return;
        };
        self.valid_until = url
            .query_pairs()
            .find_map(|(key, value)| {
                let key = key.to_ascii_lowercase();
                if !matches!(
                    key.as_str(),
                    "expires" | "expire" | "expiry" | "exp" | "etsp"
                ) {
                    return None;
                }
                let raw = value
                    .parse::<i64>()
                    .ok()?;
                // A few providers serialize epoch milliseconds.
                let seconds = if raw > 100_000_000_000 {
                    raw / 1_000
                } else {
                    raw
                };
                chrono::DateTime::from_timestamp(seconds, 0)
            });
    }

    /// Whether a scoped PlaybackInfo request can safely reuse this persisted
    /// descriptor without synchronously contacting every stream addon.
    pub fn is_valid_for(&self, duration: Duration) -> bool {
        match self.descriptor {
            StreamDescriptor::Local(_)
            | StreamDescriptor::Rtsp { .. }
            | StreamDescriptor::Torrent { .. }
            | StreamDescriptor::Opendal { .. } => true,
            StreamDescriptor::SlskdGrowing { .. } => false,
            StreamDescriptor::Http { .. } => {
                let mut effective = self.clone();
                effective.infer_valid_until();
                effective
                    .valid_until
                    .is_some_and(|expiry| {
                        expiry
                            .signed_duration_since(chrono::Utc::now())
                            .to_std()
                            .is_ok_and(|remaining| remaining >= duration)
                    })
            }
        }
    }
}

/// A runtime service that can serve stream bytes as an HTTP response.
///
/// Implemented by self-contained variants (`Http`, `Local`, `Torrent`).
/// Addon-owned variants (`Opendal`) are served through `AddonKind::serve_stream`.
#[async_trait]
pub trait StreamSource: Send + Sync {
    async fn serve(&self, state: &AppState, headers: &HeaderMap) -> Result<Response>;
}

static STREAM_PROXY_CLIENT: std::sync::LazyLock<reqwest::Client> =
    std::sync::LazyLock::new(|| {
        reqwest::Client::builder()
            .user_agent("remux-server/1.0")
            .connect_timeout(std::time::Duration::from_secs(10))
            .read_timeout(std::time::Duration::from_secs(30))
            .pool_max_idle_per_host(20)
            .pool_idle_timeout(std::time::Duration::from_secs(90))
            .tcp_keepalive(std::time::Duration::from_secs(60))
            .build()
            .expect("failed to build stream proxy client")
    });

type TolerantConnector = HttpsConnector<HttpConnector>;
type TolerantClient = HyperClient<TolerantConnector, Empty<bytes::Bytes>>;

/// Reqwest does not expose Hyper's HTTP/1 response-header count setting. Some
/// Akamai music responses intermittently exceed Hyper's default of 100 headers,
/// so retain reqwest as the fast path and use this bounded client for a single
/// retry when the response head cannot be read.
static TOLERANT_STREAM_PROXY_CLIENT: LazyLock<TolerantClient> = LazyLock::new(|| {
    let connector = hyper_rustls::HttpsConnectorBuilder::new()
        .with_provider_and_native_roots(rustls::crypto::aws_lc_rs::default_provider())
        .expect("failed to load native TLS roots")
        .https_or_http()
        .enable_http1()
        .build();
    let mut builder = HyperClient::builder(TokioExecutor::new());
    builder
        .http1_max_headers(256)
        .pool_max_idle_per_host(20)
        .pool_idle_timeout(Duration::from_secs(90));
    builder.build(connector)
});

pub struct HttpSource {
    pub url: String,
    pub request_headers: std::collections::HashMap<String, String>,
    pub response_headers: std::collections::HashMap<String, String>,
}

// Only the explicitly global gateway budget refusal belongs here. Per-user,
// per-title and ordinary provider failures must never block another viewer.
static GATEWAY_BUDGET_BACKOFF: LazyLock<std::sync::Mutex<HashMap<String, Instant>>> =
    LazyLock::new(|| std::sync::Mutex::new(HashMap::new()));

pub(crate) fn gateway_budget_backoff(url: &str) -> Option<Duration> {
    let origin = url::Url::parse(url)
        .ok()?
        .origin()
        .ascii_serialization();
    let mut backoffs = GATEWAY_BUDGET_BACKOFF
        .lock()
        .ok()?;
    let now = Instant::now();
    backoffs.retain(|_, until| *until > now);
    backoffs
        .get(&origin)
        .map(|until| until.saturating_duration_since(now))
}

fn record_gateway_budget_backoff(url: &str, headers: &HeaderMap) {
    if headers
        .get("x-obnoxioustv-error")
        .and_then(|v| {
            v.to_str()
                .ok()
        })
        != Some("provider_budget_exhausted")
    {
        return;
    }
    let Some(seconds) = headers
        .get(http::header::RETRY_AFTER)
        .and_then(|v| {
            v.to_str()
                .ok()
        })
        .and_then(|v| {
            v.parse::<u64>()
                .ok()
        })
    else {
        return;
    };
    let Ok(url) = url::Url::parse(url) else {
        return;
    };
    let Ok(mut backoffs) = GATEWAY_BUDGET_BACKOFF.lock() else {
        return;
    };
    backoffs.retain(|_, until| *until > Instant::now());
    if backoffs.len() < 256 {
        backoffs.insert(
            url.origin()
                .ascii_serialization(),
            Instant::now() + Duration::from_secs(seconds.min(3600)),
        );
    }
}

#[derive(Clone)]
struct SegmentedMp4Layout {
    discovered_at: Instant,
    lengths: Arc<[u64]>,
}

/// Tidal's lossless delivery URLs expose one fragmented-MP4 resource per
/// segment (`0.mp4` is only the initialization fragment). Jellyfin clients,
/// however, request `/Items/{id}/File` as one seekable byte resource. Cache the
/// small header-derived virtual layout so AVFoundation's initial 0-1 probe and
/// subsequent range requests do not rediscover every segment.
static SEGMENTED_MP4_LAYOUTS: LazyLock<
    tokio::sync::RwLock<HashMap<String, SegmentedMp4Layout>>,
> = LazyLock::new(|| tokio::sync::RwLock::new(HashMap::new()));

const SEGMENTED_LAYOUT_TTL: Duration = Duration::from_secs(5 * 60);
const SEGMENTED_LAYOUT_LIMIT: usize = 256;
const MAX_SEGMENT_COUNT: usize = 2048;
const MAX_INIT_SEGMENT_BYTES: u64 = 128 * 1024;
const SEGMENT_DISCOVERY_BATCH_SIZE: usize = 4;
static SEGMENT_LAYOUT_LOCKS: crate::keyed_lock::KeyedLock<String> =
    crate::keyed_lock::KeyedLock::new();

fn tidal_segment_zero_url(raw: &str) -> Option<url::Url> {
    let parsed = url::Url::parse(raw).ok()?;
    let host = parsed.host_str()?;
    if host != "audio.tidal.com" && !host.ends_with(".audio.tidal.com") {
        return None;
    }
    parsed
        .path()
        .ends_with("/0.mp4")
        .then_some(parsed)
}

fn numbered_segment_url(base: &url::Url, index: usize) -> url::Url {
    let mut url = base.clone();
    let prefix = base
        .path()
        .strip_suffix("0.mp4")
        .expect("numbered_segment_url requires a segment-zero URL");
    url.set_path(&format!("{prefix}{index}.mp4"));
    url
}

fn upstream_resource_length(response: &reqwest::Response) -> Option<u64> {
    response
        .headers()
        .get(http::header::CONTENT_RANGE)
        .and_then(|value| {
            value
                .to_str()
                .ok()
        })
        .and_then(|value| value.rsplit_once('/'))
        .and_then(|(_, total)| {
            total
                .parse::<u64>()
                .ok()
        })
        .or_else(|| response.content_length())
        .filter(|length| *length > 0)
}

/// Convert one virtual byte range into concrete per-segment ranges.
fn segmented_ranges(lengths: &[u64], start: u64, end: u64) -> Vec<(usize, u64, u64)> {
    let mut ranges = Vec::new();
    let mut offset = 0_u64;
    for (index, length) in lengths
        .iter()
        .copied()
        .enumerate()
    {
        let segment_start = offset;
        let segment_end = offset + length.saturating_sub(1);
        offset = offset.saturating_add(length);
        if length == 0 || end < segment_start {
            break;
        }
        if start > segment_end {
            continue;
        }
        ranges.push((
            index,
            start.saturating_sub(segment_start),
            end.min(segment_end) - segment_start,
        ));
    }
    ranges
}

pub struct LocalSource {
    pub path: PathBuf,
}

/// Public trackers used as fallback when a torrent stream provides none.
/// Sourced from https://github.com/ngosang/trackerslist (trackers_best).
const DEFAULT_TRACKERS: &[&str] = &[
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.demonii.com:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://tracker.qu.ax:6969/announce",
    "udp://wepzone.net:6969/announce",
    "udp://tracker.srv00.com:6969/announce",
];

pub struct TorrentSource {
    pub info_hash: String,
    pub file_hint: Option<String>,
    pub file_idx: Option<usize>,
    pub trackers: Vec<String>,
}

impl TorrentSource {
    fn to_magnet(&self) -> String {
        let mut m = format!("magnet:?xt=urn:btih:{}", self.info_hash);
        let trackers: &[String] = &self.trackers;
        if trackers.is_empty() {
            for t in DEFAULT_TRACKERS {
                m.push_str(&format!("&tr={}", urlencoding::encode(t)));
            }
        } else {
            for t in trackers {
                m.push_str(&format!("&tr={}", urlencoding::encode(t)));
            }
        }
        if let Some(idx) = self.file_idx {
            m.push_str(&format!("&file_idx={}", idx));
        }
        if let Some(hint) = &self.file_hint {
            m.push_str(&format!("&file={}", urlencoding::encode(hint)));
        }
        m
    }
}

impl HttpSource {
    fn apply_request_headers(
        &self,
        mut request: reqwest::RequestBuilder,
    ) -> reqwest::RequestBuilder {
        for (name, value) in &self.request_headers {
            request = request.header(name.as_str(), value.as_str());
        }
        request
    }

    fn sanitized_host(&self) -> String {
        url::Url::parse(&self.url)
            .ok()
            .and_then(|url| {
                url.host_str()
                    .map(str::to_owned)
            })
            .unwrap_or_else(|| "invalid-url".to_string())
    }

    async fn tolerant_request(&self, headers: &HeaderMap) -> Result<Response> {
        let mut current =
            url::Url::parse(&self.url).context_bad_request("invalid upstream URL")?;
        let original_origin = current.origin();

        for redirect_count in 0..=5 {
            let mut request = http::Request::builder()
                .method(http::Method::GET)
                .uri(current.as_str())
                .header(http::header::USER_AGENT, "remux-server/1.0");
            if let Some(value) = headers.get(http::header::RANGE) {
                request = request.header(http::header::RANGE, value);
            }
            for (name, value) in &self.request_headers {
                let Ok(name) = http::header::HeaderName::try_from(name.as_str()) else {
                    continue;
                };
                if current.origin() != original_origin
                    && matches!(
                        name,
                        http::header::AUTHORIZATION
                            | http::header::COOKIE
                            | http::header::PROXY_AUTHORIZATION
                    )
                {
                    continue;
                }
                if let Ok(value) = http::HeaderValue::from_str(value) {
                    request = request.header(name, value);
                }
            }
            let request = request
                .body(Empty::<bytes::Bytes>::new())
                .context_bad_request("failed to build upstream request")?;
            let upstream = TOLERANT_STREAM_PROXY_CLIENT
                .request(request)
                .await
                .context_bad_gateway("upstream retry failed")?;

            if upstream
                .status()
                .is_redirection()
            {
                if redirect_count == 5 {
                    return Err(anyhow::anyhow!("too many upstream redirects"))
                        .context_bad_gateway("upstream redirect failed");
                }
                let Some(location) = upstream
                    .headers()
                    .get(http::header::LOCATION)
                else {
                    return Ok(Self::proxy_hyper_response(
                        upstream,
                        &self.response_headers,
                    ));
                };
                let location = location
                    .to_str()
                    .context_bad_gateway("invalid upstream redirect")?;
                current = current
                    .join(location)
                    .context_bad_gateway("invalid upstream redirect URL")?;
                continue;
            }

            return Ok(Self::proxy_hyper_response(upstream, &self.response_headers));
        }

        unreachable!("redirect loop always returns")
    }

    fn proxy_hyper_response(
        upstream: http::Response<hyper::body::Incoming>,
        response_headers: &HashMap<String, String>,
    ) -> Response {
        let status = upstream.status();
        let upstream_headers = upstream
            .headers()
            .clone();
        let body = Body::from_stream(
            upstream
                .into_body()
                .into_data_stream()
                .map_err(io::Error::other),
        );
        let mut response = Response::builder()
            .status(status)
            .body(body)
            .expect("valid upstream response");
        copy_stream_response_headers(
            response.headers_mut(),
            &upstream_headers,
            response_headers,
        );
        response
    }

    async fn serve_http(&self, headers: &HeaderMap) -> Result<Response> {
        if let Some(remaining) = gateway_budget_backoff(&self.url) {
            return Ok(Response::builder()
                .status(http::StatusCode::SERVICE_UNAVAILABLE)
                .header(http::header::CONTENT_TYPE, "application/json")
                .header(http::header::CACHE_CONTROL, "no-store")
                .header(http::header::RETRY_AFTER, remaining.as_secs().max(1).to_string())
                .body(Body::from(r#"{"error":"Provider bandwidth safety budget is exhausted","code":"provider_budget_exhausted"}"#))
                .expect("valid gateway backoff response"));
        }
        let client = STREAM_PROXY_CLIENT.clone();
        // Retry loop for rate-limited upstreams (429) and transient server errors.
        // Gateway services like stremio.obby.ca proxy to debrid APIs that throttle.
        // A 1-2s backoff lets the rate-limit window expire; ffmpeg's own
        // -reconnect_on_http_error handles errors that occur mid-stream.
        const MAX_RETRIES: u32 = 3;
        let mut last_status: Option<reqwest::StatusCode> = None;
        for attempt in 0..=MAX_RETRIES {
            let mut request = client.get(&self.url);
            if let Some(value) = headers.get(http::header::RANGE) {
                request = request.header(http::header::RANGE, value.clone());
            }
            request = self.apply_request_headers(request);

            let upstream = match request
                .send()
                .await
            {
                Ok(upstream) => upstream,
                Err(error) => {
                    tracing::warn!(
                        upstream_host = self.sanitized_host(),
                        error = %error,
                        attempt,
                        "upstream request failed; retrying with tolerant HTTP/1 parser"
                    );
                    return self
                        .tolerant_request(headers)
                        .await;
                }
            };

            let status = upstream.status();
            let explicit_backoff = upstream
                .headers()
                .contains_key(http::header::RETRY_AFTER);
            if status == reqwest::StatusCode::SERVICE_UNAVAILABLE {
                record_gateway_budget_backoff(&self.url, upstream.headers());
            }
            // Let the caller honor the gateway's deadline. Retrying after 500ms
            // cannot resolve a refusal that explicitly requests minutes.
            if status == reqwest::StatusCode::TOO_MANY_REQUESTS
                && attempt < MAX_RETRIES
                && !explicit_backoff
            {
                let delay = std::time::Duration::from_secs(1u64 << attempt);
                tracing::info!(
                    upstream_host = self.sanitized_host(),
                    attempt,
                    delay_ms = delay.as_millis(),
                    "upstream rate-limited (429); backing off"
                );
                last_status = Some(status);
                tokio::time::sleep(delay).await;
                continue;
            }
            if status.is_server_error() && attempt < MAX_RETRIES && !explicit_backoff {
                let delay =
                    std::time::Duration::from_millis(500 * (attempt as u64 + 1));
                tracing::info!(
                    upstream_host = self.sanitized_host(),
                    status = status.as_u16(),
                    attempt,
                    "upstream server error; retrying"
                );
                last_status = Some(status);
                tokio::time::sleep(delay).await;
                continue;
            }

            let upstream_headers = upstream
                .headers()
                .clone();
            let body = Body::from_stream(
                upstream
                    .bytes_stream()
                    .map_err(io::Error::other),
            );
            let mut response = Response::builder()
                .status(status)
                .body(body)
                .expect("valid upstream response");
            copy_stream_response_headers(
                response.headers_mut(),
                &upstream_headers,
                &self.response_headers,
            );
            return Ok(response);
        }

        // All retries exhausted — return the last error status to the caller
        // so ffmpeg/ffprobe can handle it (e.g. fail fast to next source).
        Err(anyhow::anyhow!(
            "upstream returned {} after {} retries",
            last_status.map_or_else(|| "error".to_string(), |s| s.to_string()),
            MAX_RETRIES
        ))
        .context_bad_gateway("upstream source unavailable")
    }

    async fn segmented_mp4_layout(
        &self,
        client: &reqwest::Client,
        base: &url::Url,
    ) -> Result<Arc<[u64]>> {
        let ordered_headers: std::collections::BTreeMap<_, _> = self
            .request_headers
            .iter()
            .collect();
        let cache_key = Uuid::new_v5(
            &Uuid::NAMESPACE_URL,
            format!("{}:{ordered_headers:?}", self.url).as_bytes(),
        )
        .to_string();
        let _guard = SEGMENT_LAYOUT_LOCKS
            .lock(cache_key.clone())
            .await;
        if let Some(cached) = SEGMENTED_MP4_LAYOUTS
            .read()
            .await
            .get(&cache_key)
            .filter(|layout| {
                layout
                    .discovered_at
                    .elapsed()
                    < SEGMENTED_LAYOUT_TTL
            })
            .cloned()
        {
            return Ok(cached.lengths);
        }

        let mut lengths = Vec::new();
        'discovery: for batch_start in
            (0..MAX_SEGMENT_COUNT).step_by(SEGMENT_DISCOVERY_BATCH_SIZE)
        {
            let batch_end =
                (batch_start + SEGMENT_DISCOVERY_BATCH_SIZE).min(MAX_SEGMENT_COUNT);
            let mut inspected = futures_util::stream::iter(batch_start..batch_end)
                .map(|index| async move {
                    // A 0-0 GET works with CDNs that reject or omit size
                    // metadata from HEAD. If honored, Content-Range supplies
                    // the full segment size; if ignored, Content-Length does.
                    let response = self
                        .apply_request_headers(
                            client
                                .get(numbered_segment_url(base, index))
                                .header(http::header::RANGE, "bytes=0-0"),
                        )
                        .send()
                        .await;
                    (index, response)
                })
                .buffer_unordered(SEGMENT_DISCOVERY_BATCH_SIZE)
                .collect::<Vec<_>>()
                .await;
            inspected.sort_by_key(|(index, _)| *index);

            for (index, response) in inspected {
                let response = response.context_bad_request(
                    "failed to inspect fragmented audio segment",
                )?;
                if response
                    .status()
                    .is_success()
                {
                    let length =
                        upstream_resource_length(&response).ok_or_else(|| {
                            anyhow::anyhow!(
                                "fragmented audio segment {index} has no length"
                            )
                        })?;
                    lengths.push(length);
                    continue;
                }
                if index == 0 {
                    return Err(anyhow::anyhow!(
                        "fragmented audio initialization request returned {}",
                        response.status()
                    )
                    .into());
                }
                if matches!(
                    response.status(),
                    reqwest::StatusCode::NOT_FOUND
                        | reqwest::StatusCode::RANGE_NOT_SATISFIABLE
                ) {
                    break 'discovery;
                }
                return Err(anyhow::anyhow!(
                    "fragmented audio segment {index} request returned {}",
                    response.status()
                )
                .into());
            }
        }

        if lengths.len() < 2 {
            return Err(
                anyhow::anyhow!("fragmented audio has no media segments").into()
            );
        }
        if lengths.len() == MAX_SEGMENT_COUNT {
            return Err(anyhow::anyhow!(
                "fragmented audio exceeded {MAX_SEGMENT_COUNT} segments"
            )
            .into());
        }
        if lengths[0] > MAX_INIT_SEGMENT_BYTES {
            return Err(anyhow::anyhow!(
                "fragmented audio initialization segment is unexpectedly large"
            )
            .into());
        }

        let lengths: Arc<[u64]> = lengths.into();
        let mut cache = SEGMENTED_MP4_LAYOUTS
            .write()
            .await;
        cache.retain(|_, layout| {
            layout
                .discovered_at
                .elapsed()
                < SEGMENTED_LAYOUT_TTL
        });
        if cache.len() >= SEGMENTED_LAYOUT_LIMIT {
            cache.clear();
        }
        cache.insert(
            cache_key,
            SegmentedMp4Layout {
                discovered_at: Instant::now(),
                lengths: lengths.clone(),
            },
        );
        Ok(lengths)
    }

    async fn serve_segmented_mp4(
        &self,
        client: &reqwest::Client,
        headers: &HeaderMap,
        base: url::Url,
    ) -> Result<Response> {
        let lengths = self
            .segmented_mp4_layout(client, &base)
            .await?;
        let total_size = lengths
            .iter()
            .copied()
            .sum::<u64>();
        let requested_range = headers
            .get(http::header::RANGE)
            .and_then(|value| {
                value
                    .to_str()
                    .ok()
            });
        let (start, end, status) = if let Some(range) = requested_range {
            let (start, end) = parse_range(range, total_size)
                .context_bad_request("invalid Range header")?;
            (start, end, http::StatusCode::PARTIAL_CONTENT)
        } else {
            (0, total_size - 1, http::StatusCode::OK)
        };
        let parts = segmented_ranges(&lengths, start, end);
        let body_length = end - start + 1;
        let request_headers = self
            .request_headers
            .clone();
        let stream_client = client.clone();
        let body_stream = async_stream::stream! {
            'segments: for (index, local_start, local_end) in parts {
                let mut request = stream_client
                    .get(numbered_segment_url(&base, index))
                    .header(http::header::RANGE, format!("bytes={local_start}-{local_end}"));
                for (name, value) in &request_headers {
                    request = request.header(name.as_str(), value.as_str());
                }
                let response = match request.send().await {
                    Ok(response) => response,
                    Err(error) => {
                        yield Err::<bytes::Bytes, io::Error>(io::Error::other(error));
                        break;
                    }
                };
                if response.status() != reqwest::StatusCode::PARTIAL_CONTENT
                    && response.status() != reqwest::StatusCode::OK
                {
                    yield Err::<bytes::Bytes, io::Error>(io::Error::other(format!(
                        "fragmented audio segment {index} returned {}",
                        response.status()
                    )));
                    break;
                }
                if response.status() == reqwest::StatusCode::PARTIAL_CONTENT {
                    let expected = format!("bytes {local_start}-{local_end}/{}", lengths[index]);
                    if response.headers().get(http::header::CONTENT_RANGE).and_then(|v| v.to_str().ok()) != Some(expected.as_str()) {
                        yield Err::<bytes::Bytes, io::Error>(io::Error::other("fragmented audio Content-Range mismatch"));
                        break;
                    }
                }
                // Some CDNs ignore Range and answer 200 with the full segment.
                // Preserve the virtual resource's exact byte contract by
                // trimming that response and by never yielding past the
                // requested local end.
                let mut skip = if response.status() == reqwest::StatusCode::OK {
                    local_start
                } else {
                    0
                };
                let mut remaining = local_end - local_start + 1;
                let mut chunks = response.bytes_stream();
                while let Some(chunk) = chunks.next().await {
                    match chunk {
                        Ok(mut chunk) => {
                            if skip >= chunk.len() as u64 {
                                skip -= chunk.len() as u64;
                                continue;
                            }
                            if skip > 0 {
                                chunk = chunk.slice(skip as usize..);
                                skip = 0;
                            }
                            if chunk.len() as u64 > remaining {
                                chunk = chunk.slice(..remaining as usize);
                            }
                            remaining -= chunk.len() as u64;
                            yield Ok::<bytes::Bytes, io::Error>(chunk);
                            if remaining == 0 {
                                break;
                            }
                        }
                        Err(error) => {
                            yield Err::<bytes::Bytes, io::Error>(io::Error::other(error));
                            break 'segments;
                        }
                    }
                }
                if remaining != 0 {
                    yield Err::<bytes::Bytes, io::Error>(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        format!("fragmented audio segment {index} ended {remaining} bytes early"),
                    ));
                    break;
                }
            }
        };

        let mut response = Response::builder()
            .status(status)
            .header(http::header::CONTENT_TYPE, "audio/mp4")
            .header(http::header::CONTENT_LENGTH, body_length)
            .header(http::header::ACCEPT_RANGES, "bytes");
        if status == http::StatusCode::PARTIAL_CONTENT {
            response = response.header(
                http::header::CONTENT_RANGE,
                format!("bytes {start}-{end}/{total_size}"),
            );
        }
        let mut response = response
            .body(Body::from_stream(body_stream))
            .unwrap();
        for (name, value) in &self.response_headers {
            if let (Ok(name), Ok(value)) = (
                http::header::HeaderName::try_from(name.as_str()),
                http::HeaderValue::from_str(value),
            ) {
                response
                    .headers_mut()
                    .insert(name, value);
            }
        }
        Ok(response)
    }
}

#[async_trait]
impl StreamSource for HttpSource {
    async fn serve(&self, _state: &AppState, headers: &HeaderMap) -> Result<Response> {
        self.serve_object(headers)
            .await
    }
}

impl HttpSource {
    pub(crate) async fn serve_object(&self, headers: &HeaderMap) -> Result<Response> {
        let client = STREAM_PROXY_CLIENT.clone();
        if let Some(base) = tidal_segment_zero_url(&self.url) {
            return self
                .serve_segmented_mp4(&client, headers, base)
                .await;
        }

        self.serve_http(headers)
            .await
    }
}

fn copy_stream_response_headers(
    output: &mut HeaderMap,
    upstream: &HeaderMap,
    overrides: &HashMap<String, String>,
) {
    for (name, value) in upstream {
        if matches!(
            name.as_str(),
            "content-length"
                | "content-type"
                | "accept-ranges"
                | "content-range"
                | "last-modified"
                | "retry-after"
                | "cache-control"
                | "x-obnoxioustv-error"
        ) {
            output.insert(name, value.clone());
        }
    }
    if !output.contains_key(http::header::CONTENT_TYPE) {
        output.insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/octet-stream"),
        );
    }
    for (name, value) in overrides {
        if let (Ok(name), Ok(value)) = (
            http::header::HeaderName::try_from(name.as_str()),
            http::HeaderValue::from_str(value),
        ) {
            output.insert(name, value);
        }
    }
}

#[cfg(test)]
mod gateway_backoff_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn shared_budget_refusal_does_not_hit_gateway_for_next_source() {
        let requests = Arc::new(AtomicUsize::new(0));
        let counter = requests.clone();
        let app = axum::Router::new().fallback(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            async {
                Response::builder()
                    .status(503)
                    .header("retry-after", "60")
                    .header("x-obnoxioustv-error", "provider_budget_exhausted")
                    .header("content-type", "application/json")
                    .body(Body::from(r#"{"code":"provider_budget_exhausted"}"#))
                    .unwrap()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap();
        let address = listener
            .local_addr()
            .unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .unwrap()
        });
        for path in ["first", "second"] {
            let source = HttpSource {
                url: format!("http://{address}/{path}"),
                request_headers: Default::default(),
                response_headers: Default::default(),
            };
            let response = source
                .serve_http(&HeaderMap::new())
                .await
                .unwrap();
            assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            assert!(
                response
                    .headers()
                    .contains_key("retry-after")
            );
        }
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        server.abort();
        GATEWAY_BUDGET_BACKOFF
            .lock()
            .unwrap()
            .remove(&format!("http://{address}"));
    }

    #[tokio::test]
    async fn retry_after_is_forwarded_without_retrying_or_blocking_other_titles() {
        let requests = Arc::new(AtomicUsize::new(0));
        let counter = requests.clone();
        let app = axum::Router::new().fallback(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            async {
                Response::builder()
                    .status(503)
                    .header("retry-after", "30")
                    .body(Body::from("title unavailable"))
                    .unwrap()
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap();
        let address = listener
            .local_addr()
            .unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .unwrap()
        });
        for path in ["first", "second"] {
            let source = HttpSource {
                url: format!("http://{address}/{path}"),
                request_headers: Default::default(),
                response_headers: Default::default(),
            };
            let response = source
                .serve_http(&HeaderMap::new())
                .await
                .unwrap();
            assert_eq!(response.headers()["retry-after"], "30");
            assert!(gateway_budget_backoff(&source.url).is_none());
        }
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        server.abort();
    }

    #[test]
    fn expired_backoff_does_not_block_playback() {
        let origin = "https://expired-budget.example";
        GATEWAY_BUDGET_BACKOFF
            .lock()
            .unwrap()
            .insert(origin.into(), Instant::now() - Duration::from_secs(1));
        assert!(gateway_budget_backoff(&format!("{origin}/video")).is_none());
    }
}

#[async_trait]
impl StreamSource for LocalSource {
    async fn serve(&self, _state: &AppState, headers: &HeaderMap) -> Result<Response> {
        let file = tokio::fs::File::open(&self.path)
            .await
            .context_not_found("file not found")?;
        let metadata = file
            .metadata()
            .await
            .context_bad_request("failed to read file metadata")?;
        let file_size = metadata.len();
        let content_type = mime_from_path(&self.path);

        let range_header = headers
            .get(http::header::RANGE)
            .and_then(|v| {
                v.to_str()
                    .ok()
            });

        match resolve_range(range_header, file_size) {
            RangeRequest::Unsatisfiable => Ok(range_not_satisfiable(file_size)),
            RangeRequest::Partial(start, end) => {
                let length = end - start + 1;

                let mut file = file;
                file.seek(std::io::SeekFrom::Start(start))
                    .await
                    .context_bad_request("seek failed")?;

                let body = Body::from_stream(ReaderStream::new(file.take(length)));

                Ok(Response::builder()
                    .status(http::StatusCode::PARTIAL_CONTENT)
                    .header(http::header::CONTENT_TYPE, content_type)
                    .header(http::header::CONTENT_LENGTH, length)
                    .header(http::header::ACCEPT_RANGES, "bytes")
                    .header(
                        http::header::CONTENT_RANGE,
                        format!("bytes {}-{}/{}", start, end, file_size),
                    )
                    .body(body)
                    .unwrap())
            }
            RangeRequest::Full => {
                let body = Body::from_stream(ReaderStream::new(file));

                Ok(Response::builder()
                    .status(http::StatusCode::OK)
                    .header(http::header::CONTENT_TYPE, content_type)
                    .header(http::header::CONTENT_LENGTH, file_size)
                    .header(http::header::ACCEPT_RANGES, "bytes")
                    .body(body)
                    .unwrap())
            }
        }
    }
}

#[async_trait]
impl StreamSource for TorrentSource {
    async fn serve(&self, state: &AppState, headers: &HeaderMap) -> Result<Response> {
        let resolved = state
            .ctx
            .torrent
            .resolve_url(&self.to_magnet())
            .await
            .context_bad_request("failed to resolve torrent")?;

        let response = HttpSource {
            url: resolved,
            request_headers: Default::default(),
            response_headers: Default::default(),
        }
        .serve(state, headers)
        .await
    }
}

pub fn parse_range(range: &str, file_size: u64) -> anyhow::Result<(u64, u64)> {
    if file_size == 0 {
        anyhow::bail!("cannot range an empty resource");
    }
    let bytes = range
        .strip_prefix("bytes=")
        .ok_or_else(|| anyhow::anyhow!("expected bytes= prefix"))?;
    if bytes.contains(',') {
        anyhow::bail!("multiple byte ranges are not supported");
    }
    let (start_str, end_str) = bytes
        .split_once('-')
        .ok_or_else(|| anyhow::anyhow!("malformed range"))?;

    if start_str.is_empty() {
        let suffix: u64 = end_str.parse()?;
        if suffix == 0 {
            anyhow::bail!("suffix length must be greater than zero");
        }
        return Ok((file_size.saturating_sub(suffix), file_size - 1));
    }

    let start: u64 = start_str.parse()?;
    if start >= file_size {
        anyhow::bail!("range starts beyond the resource");
    }
    let end: u64 = if end_str.is_empty() {
        file_size - 1
    } else {
        end_str
            .parse::<u64>()?
            .min(file_size - 1)
    };
    if end < start {
        anyhow::bail!("range end precedes its start");
    }

pub fn range_not_satisfiable(total: u64) -> Response {
    Response::builder()
        .status(http::StatusCode::RANGE_NOT_SATISFIABLE)
        .header(http::header::ACCEPT_RANGES, "bytes")
        .header(http::header::CONTENT_RANGE, format!("bytes */{total}"))
        .header(http::header::CONTENT_LENGTH, 0)
        .body(Body::empty())
        .unwrap()
}

pub fn mime_from_path(path: &std::path::Path) -> &'static str {
    // Lowercased: real libraries contain `Too Long.MP3`, and a case-sensitive
    // match served those as `application/octet-stream`, which strict music
    // clients refuse to play.
    let extension = path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase);
    match extension.as_deref() {
        Some("mp4") | Some("m4v") => "video/mp4",
        Some("mkv") => "video/x-matroska",
        Some("avi") => "video/x-msvideo",
        Some("mov") => "video/quicktime",
        Some("webm") => "video/webm",
        Some("ts") => "video/mp2t",
        Some("mp3") => "audio/mpeg",
        Some("flac") => "audio/flac",
        Some("aac") => "audio/aac",
        Some("ogg") => "audio/ogg",
        Some("opus") => "audio/opus",
        Some("m4a") | Some("m4b") => "audio/mp4",
        Some("wav") => "audio/wav",
        Some("wma") => "audio/x-ms-wma",
        Some("wv") => "audio/x-wavpack",
        Some("aiff") | Some("aif") => "audio/aiff",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn legacy_signed_locator_is_expired_without_persisted_valid_until() {
        let info = super::StreamInfo {
            descriptor: super::StreamDescriptor::http(
                "https://example.org/audio?expire=1600000000",
            ),
            ..Default::default()
        };
        assert!(
            info.valid_until
                .is_none()
        );
        assert!(!info.is_valid_for(std::time::Duration::from_secs(60)));
    }

    #[test]
    fn persistence_infers_expiry_before_serialization() {
        let source: crate::db::Media = super::StreamInfo {
            descriptor: super::StreamDescriptor::http(
                "https://example.org/audio?expire=1900000000",
            ),
            ..Default::default()
        }
        .into();
        assert_eq!(
            source
                .stream_info
                .unwrap()
                .valid_until
                .unwrap()
                .timestamp(),
            1900000000
        );
    }

    #[test]
    fn an_uppercase_extension_still_gets_its_real_mime_type() {
        use super::mime_from_path;
        use std::path::Path;

        // A real library file: `Daft Punk - … - Too Long.MP3`. The
        // case-sensitive match served it as application/octet-stream, which a
        // strict music client refuses.
        assert_eq!(mime_from_path(Path::new("/m/Too Long.MP3")), "audio/mpeg");
        assert_eq!(mime_from_path(Path::new("/m/a.FLAC")), "audio/flac");
        assert_eq!(mime_from_path(Path::new("/m/a.mp3")), "audio/mpeg");
        assert_eq!(
            mime_from_path(Path::new("/m/none")),
            "application/octet-stream"
        );
    }
    use super::{
        HttpSource, StreamInfo, numbered_segment_url, parse_range, segmented_ranges,
        tidal_segment_zero_url,
    };
    use axum::{
        Router,
        body::Body,
        extract::Path,
        http::{HeaderMap, Method, StatusCode, header},
        response::Response,
        routing::any,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[test]
    fn recognizes_only_tidal_segment_zero_urls() {
        assert!(
            tidal_segment_zero_url(
                "https://listen.audio.tidal.com/path/0.mp4?token=secret"
            )
            .is_some()
        );
        assert!(
            tidal_segment_zero_url("https://audio.tidal.com/path/0.mp4?token=secret")
                .is_some()
        );
        assert!(tidal_segment_zero_url("https://example.com/path/0.mp4").is_none());
        assert!(
            tidal_segment_zero_url("https://listen.audio.tidal.com/path/10.mp4")
                .is_none()
        );
    }

    #[test]
    fn numbered_segment_preserves_signed_query() {
        let base = tidal_segment_zero_url(
            "https://listen.audio.tidal.com/path/0.mp4?token=a%2Bb&expires=123",
        )
        .unwrap();
        let segment = numbered_segment_url(&base, 42);
        assert_eq!(segment.path(), "/path/42.mp4");
        assert_eq!(segment.query(), base.query());
    }

    #[test]
    fn infers_absolute_signed_url_expiry() {
        let expires = chrono::Utc::now().timestamp() + 300;
        let mut info = StreamInfo {
            descriptor: super::StreamDescriptor::http(format!(
                "https://example.invalid/video?Expires={expires}"
            )),
            ..Default::default()
        };
        info.infer_valid_until();
        assert!(info.is_valid_for(std::time::Duration::from_secs(120)));
        assert!(!info.is_valid_for(std::time::Duration::from_secs(600)));
    }

    #[test]
    fn infers_qobuz_etsp_signed_url_expiry() {
        let expires = chrono::Utc::now().timestamp() + 300;
        let mut info = StreamInfo {
            descriptor: super::StreamDescriptor::http(format!(
                "https://streaming-qobuz-std.akamaized.net/file?ETSP={expires}"
            )),
            ..Default::default()
        };
        info.infer_valid_until();
        assert!(info.is_valid_for(std::time::Duration::from_secs(120)));
        assert!(!info.is_valid_for(std::time::Duration::from_secs(600)));
    }

    #[test]
    fn http_descriptor_without_known_expiry_is_not_reusable() {
        let info = StreamInfo {
            descriptor: super::StreamDescriptor::http(
                "https://example.invalid/video?token=opaque",
            ),
            ..Default::default()
        };
        assert!(!info.is_valid_for(std::time::Duration::from_secs(1)));
    }

    #[test]
    fn splits_virtual_ranges_exactly_across_segments() {
        let lengths = [3, 5, 2];
        assert_eq!(segmented_ranges(&lengths, 0, 1), vec![(0, 0, 1)]);
        assert_eq!(segmented_ranges(&lengths, 2, 5), vec![(0, 2, 2), (1, 0, 2)]);
        assert_eq!(segmented_ranges(&lengths, 8, 9), vec![(2, 0, 1)]);
    }

    #[test]
    fn parses_open_ended_and_suffix_ranges() {
        assert_eq!(parse_range("bytes=2-5", 10).unwrap(), (2, 5));
        assert_eq!(parse_range("bytes=7-", 10).unwrap(), (7, 9));
        assert_eq!(parse_range("bytes=-3", 10).unwrap(), (7, 9));
        assert_eq!(parse_range("bytes=-30", 10).unwrap(), (0, 9));
    }

    #[test]
    fn rejects_unsatisfiable_or_ambiguous_ranges() {
        assert!(parse_range("bytes=10-", 10).is_err());
        assert!(parse_range("bytes=7-6", 10).is_err());
        assert!(parse_range("bytes=-0", 10).is_err());
        assert!(parse_range("bytes=0-1,4-5", 10).is_err());
        assert!(parse_range("bytes=0-", 0).is_err());
    }

    async fn mock_segment(method: Method, Path(name): Path<String>) -> Response {
        let index = name
            .strip_suffix(".mp4")
            .and_then(|value| {
                value
                    .parse::<usize>()
                    .ok()
            });
        let bytes: &'static [u8] = match index {
            Some(0) => b"abc",
            Some(1) => b"DEFGH",
            Some(2) => b"ij",
            _ => {
                return Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(Body::empty())
                    .unwrap();
            }
        };
        let body = if method == Method::HEAD {
            Body::empty()
        } else {
            // Deliberately ignore Range. The virtual stream must still trim
            // each full segment to the exact requested byte interval.
            Body::from(bytes)
        };
        Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_LENGTH, bytes.len())
            .body(body)
            .unwrap()
    }

    #[tokio::test]
    async fn serves_exact_virtual_bytes_when_upstream_ignores_range() {
        let app = Router::new().route("/{segment}", any(mock_segment));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap();
        let address = listener
            .local_addr()
            .unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .unwrap()
        });

        let base =
            url::Url::parse(&format!("http://{address}/0.mp4?signature=kept")).unwrap();
        let source = super::HttpSource {
            url: base.to_string(),
            request_headers: Default::default(),
            response_headers: Default::default(),
        };
        let mut headers = HeaderMap::new();
        headers.insert(
            header::RANGE,
            "bytes=2-5"
                .parse()
                .unwrap(),
        );
        let response = source
            .serve_segmented_mp4(&reqwest::Client::new(), &headers, base)
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.headers()[header::CONTENT_LENGTH], "4");
        assert_eq!(response.headers()[header::CONTENT_RANGE], "bytes 2-5/10");
        let body = axum::body::to_bytes(response.into_body(), 16)
            .await
            .unwrap();
        assert_eq!(&body[..], b"cDEF");

        server.abort();
    }

    use super::STREAM_PROXY_CLIENT;

    #[test]
    fn stream_proxy_client_builds_without_panic() {
        let _ = &*STREAM_PROXY_CLIENT;
    }

    #[tokio::test]
    async fn stream_proxy_client_forwards_range_and_returns_206() {
        let server = httpmock::MockServer::start();

        server.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path("/file.mkv")
                .header("Range", "bytes=0-1023");
            then.status(206)
                .header("Content-Range", "bytes 0-1023/1048576")
                .header("Accept-Ranges", "bytes")
                .body(b"payload".to_vec());
        });

        let resp = STREAM_PROXY_CLIENT
            .clone()
            .get(format!("{}/file.mkv", server.base_url()))
            .header("Range", "bytes=0-1023")
            .send()
            .await
            .expect("request should succeed");

        assert_eq!(
            resp.status()
                .as_u16(),
            206
        );
        assert_eq!(
            resp.headers()
                .get("content-range")
                .unwrap(),
            "bytes 0-1023/1048576"
        );
        resp.text()
            .await
            .expect("body should drain");
    }

    #[tokio::test]
    async fn retries_response_heads_larger_than_hyper_default() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap();
        let address = listener
            .local_addr()
            .unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener
                    .accept()
                    .await
                    .unwrap();
                let mut request = [0_u8; 2048];
                let read = socket
                    .read(&mut request)
                    .await
                    .unwrap();
                let request = String::from_utf8_lossy(&request[..read]);
                assert!(
                    request.contains("Range: bytes=0-1")
                        || request.contains("range: bytes=0-1")
                );

                let mut response = String::from(
                    "HTTP/1.1 206 Partial Content\r\nContent-Length: 2\r\nContent-Range: bytes 0-1/2\r\nAccept-Ranges: bytes\r\n",
                );
                for index in 0..128 {
                    response.push_str(&format!("X-Upstream-{index}: value\r\n"));
                }
                response.push_str("Connection: close\r\n\r\nok");
                socket
                    .write_all(response.as_bytes())
                    .await
                    .unwrap();
            }
        });

        let source = HttpSource {
            url: format!("http://{address}/audio.flac"),
            request_headers: Default::default(),
            response_headers: Default::default(),
        };
        let mut headers = HeaderMap::new();
        headers.insert(
            header::RANGE,
            "bytes=0-1"
                .parse()
                .unwrap(),
        );
        let response = source
            .serve_http(&headers)
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.headers()[header::CONTENT_RANGE], "bytes 0-1/2");
        let body = axum::body::to_bytes(response.into_body(), 2)
            .await
            .unwrap();
        assert_eq!(&body[..], b"ok");
        server
            .await
            .unwrap();
    }
}
