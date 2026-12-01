use crate::{
    ClientError, Endpoint, RestClient,
    remux::{
        MediaChapterInfo, MediaSegmentType, MediaSegments, MediaSourceInfo,
        MediaStream, MediaStreamType, Segment, VideoRange, VideoRangeType,
    },
};
use http::{HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_with::skip_serializing_none;
use tracing::{debug, warn};

#[skip_serializing_none]
#[derive(Debug, Clone, Serialize)]
pub struct ExternalIds {
    pub imdb_id: Option<String>,
    pub tmdb_id: Option<i64>,
    pub tvdb_id: Option<i64>,
    pub kitsu_id: Option<i64>,
}

#[skip_serializing_none]
#[derive(Debug, Clone, Serialize)]
pub struct NzbSubmission {
    pub indexer: String,
    pub indexer_guid: String,
    pub title: Option<String>,
}

#[skip_serializing_none]
#[derive(Debug, Clone, Serialize)]
pub struct MediaInfoPayload {
    pub client_id: Option<String>,
    pub kind: String,
    pub filename: String,
    pub torrent_info_hash: Option<String>,
    pub torrent_file_idx: Option<i32>,
    pub nzb: Option<NzbSubmission>,
    pub container: String,
    pub size: i64,
    pub duration: f64,
    pub bitrate: Option<i64>,
    pub season: Option<i32>,
    pub episode: Option<i32>,
    pub external_ids: Option<ExternalIds>,
    pub tracks: Vec<TrackPayload>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum TrackPayload {
    Video(VideoTrackPayload),
    Audio(AudioTrackPayload),
    Subtitle(SubtitleTrackPayload),
}

#[skip_serializing_none]
#[derive(Debug, Clone, Serialize)]
pub struct VideoTrackPayload {
    pub idx: i32,
    pub codec: String,
    pub width: i32,
    pub height: i32,
    pub fps: Option<f64>,
    pub avg_fps: Option<f64>,
    pub bit_rate: Option<i64>,
    pub bit_depth: Option<i32>,
    pub pixel_format: Option<String>,
    pub profile: Option<String>,
    pub codec_tag: Option<String>,
    pub comment: Option<String>,
    pub title: Option<String>,
    pub language: Option<String>,
    pub color_primaries: Option<String>,
    pub color_range: Option<String>,
    pub color_space: Option<String>,
    pub color_transfer: Option<String>,
    pub aspect_ratio: Option<String>,
    pub rotation: Option<i32>,
    pub is_default: Option<bool>,
    pub is_forced: Option<bool>,
    pub is_external: Option<bool>,
    pub is_hearing_impaired: Option<bool>,
    pub is_interlaced: Option<bool>,
    pub is_anamorphic: Option<bool>,
    pub hdr10_plus_present: Option<bool>,
    pub dv_profile: Option<i32>,
    pub dv_level: Option<i32>,
    pub dv_version_major: Option<i32>,
    pub dv_version_minor: Option<i32>,
    pub dv_bl_signal_compat_id: Option<i32>,
    pub dv_rpu_present: Option<bool>,
    pub dv_bl_present: Option<bool>,
    pub dv_el_present: Option<bool>,
    pub level: Option<i32>,
    pub ref_frames: Option<i32>,
}

#[skip_serializing_none]
#[derive(Debug, Clone, Serialize)]
pub struct AudioTrackPayload {
    pub idx: i32,
    pub codec: String,
    pub channels: i32,
    pub sample_rate: i32,
    pub bit_rate: Option<i64>,
    pub bit_depth: Option<i32>,
    pub channel_layout: Option<String>,
    pub profile: Option<String>,
    pub codec_tag: Option<String>,
    pub comment: Option<String>,
    pub title: Option<String>,
    pub language: Option<String>,
    pub is_default: Option<bool>,
    pub is_forced: Option<bool>,
    pub is_external: Option<bool>,
    pub is_hearing_impaired: Option<bool>,
}

#[skip_serializing_none]
#[derive(Debug, Clone, Serialize)]
pub struct SubtitleTrackPayload {
    pub idx: i32,
    pub codec: Option<String>,
    pub title: Option<String>,
    pub language: Option<String>,
    pub comment: Option<String>,
    pub is_default: Option<bool>,
    pub is_forced: Option<bool>,
    pub is_external: Option<bool>,
    pub is_hearing_impaired: Option<bool>,
}

impl MediaInfoPayload {
    pub async fn submit(self, base_url: String, token: Option<String>) {
        let url = format!("{}/api/mediainfo", base_url.trim_end_matches('/'));
        let body = match serde_json::to_string(&self) {
            Ok(b) => b,
            Err(e) => {
                warn!(error = %e, "remuxdb: failed to serialize payload");
                return;
            }
        };
        debug!(url, "remuxdb: sending");
        let mut req = reqwest::Client::new()
            .post(&url)
            .header("Content-Type", "application/json")
            .body(body);
        if let Some(t) = token {
            req = req.header("Authorization", format!("Bearer {t}"));
        }
        match req
            .send()
            .await
        {
            Ok(resp)
                if resp
                    .status()
                    .is_success() =>
            {
                debug!(url, "remuxdb: mediainfo submitted ok");
            }
            Ok(resp) => {
                let status = resp.status();
                let body = resp
                    .text()
                    .await
                    .unwrap_or_default();
                warn!(url, %status, body, "remuxdb mediainfo submission failed");
            }
            Err(e) => {
                warn!(url, error = %e, "remuxdb mediainfo submission error");
            }
        }
    }
}

/// Flat track returned by `GET /api/media/info`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrackDetail {
    pub kind: String,
    pub idx: i32,
    #[serde(default)]
    pub is_default: bool,
    #[serde(default)]
    pub is_forced: bool,
    #[serde(default)]
    pub is_hearing_impaired: bool,
    #[serde(default)]
    pub is_external: bool,
    #[serde(default)]
    pub is_anamorphic: bool,
    #[serde(default)]
    pub hdr10_plus_present: bool,
    pub codec: Option<String>,
    pub language: Option<String>,
    pub title: Option<String>,
    pub bit_rate: Option<i64>,
    pub bit_depth: Option<i32>,
    pub pixel_format: Option<String>,
    pub profile: Option<String>,
    pub level: Option<i32>,
    pub ref_frames: Option<i32>,
    // video
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub fps: Option<f64>,
    pub aspect_ratio: Option<String>,
    pub rotation: Option<i32>,
    pub color_primaries: Option<String>,
    pub color_range: Option<String>,
    pub color_space: Option<String>,
    pub color_transfer: Option<String>,
    pub dv_profile: Option<i32>,
    // audio
    pub channels: Option<i32>,
    pub sample_rate: Option<i32>,
    pub channel_layout: Option<String>,
}

/// A source (torrent or NZB) within a MediaInfo group.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeSource {
    pub kind: String,
    pub filename: Option<String>,
    pub indexer: Option<String>,
    pub indexer_guid: Option<String>,
    pub torrent_info_hash: Option<String>,
    pub torrent_file_idx: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChapterDetail {
    pub id: Option<i32>,
    pub title: Option<String>,
    pub start_time: Option<f64>,
    pub end_time: Option<f64>,
}

/// One probe result returned by `GET /api/media/{external_id}/versions`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaInfo {
    pub content_hash: Option<String>,
    pub container: Option<String>,
    pub duration: Option<f64>,
    pub size: Option<i64>,
    pub bitrate: Option<i64>,
    #[serde(default)]
    pub virtual_chapters: bool,
    #[serde(default)]
    pub chapters: Vec<ChapterDetail>,
    #[serde(default)]
    pub sources: Vec<ProbeSource>,
    #[serde(default)]
    pub tracks: Vec<TrackDetail>,
}

/// Popularity or trending scores returned by `GET /api/media/{imdb_id}`.
/// Values are already normalized to RemuxDB's 0–100 scale.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MetricPeriods {
    #[serde(rename = "alltime")]
    pub all_time: Option<f64>,
    pub daily: Option<f64>,
    pub weekly: Option<f64>,
    pub monthly: Option<f64>,
    pub yearly: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RatingSource {
    pub source: String,
    pub value: f64,
    pub votes: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaRatings {
    pub score: Option<f64>,
    pub score_average: Option<f64>,
    #[serde(default)]
    pub sources: Vec<RatingSource>,
    pub updated_at: Option<String>,
}

/// Metadata and metrics returned by `GET /api/media/{imdb_id}`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MediaMetrics {
    pub popularity: MetricPeriods,
    pub trending: MetricPeriods,
    pub ratings: Option<MediaRatings>,
}

#[derive(Clone)]
struct MediaMetricsEndpoint {
    imdb_id: String,
    client_id: String,
}

impl Endpoint for MediaMetricsEndpoint {
    type Output = MediaMetrics;

    fn path(&self) -> String {
        format!("/api/media/{}", self.imdb_id)
    }

    fn headers(&self) -> HeaderMap {
        let mut map = HeaderMap::new();
        if let Ok(value) = HeaderValue::from_str(&self.client_id) {
            map.insert("x-client-id", value);
        }
        map
    }
}

/// Result of one metrics lookup, keeping "RemuxDB has nothing for this title"
/// apart from "RemuxDB could not answer right now" so callers can retry the latter.
#[derive(Debug, Clone)]
pub enum MetricsLookup {
    Found(MediaMetrics),
    /// The title is unknown to RemuxDB (404), or RemuxDB does not understand
    /// its id (400). Retrying will not help, and the answer is about this
    /// title alone, so it is safe to remember.
    NotFound,
    /// The request failed for a reason that says nothing about the title:
    /// 401/403/422, an unparseable response or an invalid base url. A
    /// systemic problem such as a Cloudflare 403 lands here for every title,
    /// so callers must not remember it as "RemuxDB has nothing". Retrying
    /// will not help either.
    Rejected,
    /// Rate limited, 5xx (including Cloudflare's 52x) or a transport error,
    /// still failing after the client's own short retries.
    Unavailable,
}

/// Whether `error` is the kind of failure that may clear up if we wait.
fn is_transient(error: &ClientError) -> bool {
    match error {
        ClientError::Http { status, .. } => *status == 429 || *status >= 500,
        ClientError::RateLimited { .. } | ClientError::Transport(_) => true,
        _ => false,
    }
}

fn classify_metrics(result: Result<MediaMetrics, ClientError>) -> MetricsLookup {
    match result {
        Ok(metrics) => MetricsLookup::Found(metrics),
        Err(ClientError::Http { status: 404, .. }) => MetricsLookup::NotFound,
        Err(error) if is_transient(&error) => {
            debug!(%error, "remuxdb: metrics temporarily unavailable");
            MetricsLookup::Unavailable
        }
        // 400 means RemuxDB does not understand the id; same as the probe
        // path, where it is deliberately treated like a 404.
        Err(error @ ClientError::Http { status: 400, .. }) => {
            debug!(%error, "remuxdb: metrics request rejected");
            MetricsLookup::NotFound
        }
        Err(error) => {
            warn!(%error, "remuxdb: metrics fetch failed");
            MetricsLookup::Rejected
        }
    }
}

/// Fetch RemuxDB's canonical popularity, trending, and rating data for an IMDb title.
/// Unlike [`fetch_media_metrics`] this reports whether a miss is worth retrying.
pub async fn lookup_media_metrics(
    base_url: &str,
    client_id: &str,
    imdb_id: &str,
) -> MetricsLookup {
    let client = match RestClient::new(base_url.trim_end_matches('/')) {
        Ok(client) => client
            .with_retry(crate::ExponentialBackoff::builder().build_with_max_retries(3)),
        Err(error) => {
            warn!(%error, "remuxdb: invalid base url");
            return MetricsLookup::Rejected;
        }
    };
    classify_metrics(
        client
            .execute(MediaMetricsEndpoint {
                imdb_id: imdb_id.to_string(),
                client_id: client_id.to_string(),
            })
            .await,
    )
}

/// Fetch RemuxDB's canonical popularity, trending, and rating data for an IMDb title.
/// Returns `None` for a missing title or an unavailable service.
pub async fn fetch_media_metrics(
    base_url: &str,
    client_id: &str,
    imdb_id: &str,
) -> Option<MediaMetrics> {
    match lookup_media_metrics(base_url, client_id, imdb_id).await {
        MetricsLookup::Found(metrics) => Some(metrics),
        MetricsLookup::NotFound => None,
        MetricsLookup::Rejected | MetricsLookup::Unavailable => {
            warn!(%imdb_id, "remuxdb: metrics fetch failed");
            None
        }
    }
}

#[derive(Clone)]
struct MediaInfoEndpoint {
    external_id: String,
    season: Option<i32>,
    episode: Option<i32>,
    token: Option<String>,
    client_id: Option<String>,
}

impl Endpoint for MediaInfoEndpoint {
    type Output = Vec<MediaInfo>;

    fn path(&self) -> String {
        // The server reads season/episode from the id itself (`tt0903747:1:1`);
        // a bare id is a series-level lookup.
        match (self.season, self.episode) {
            (Some(s), Some(e)) => {
                format!("/api/media/{}:{s}:{e}/versions", self.external_id)
            }
            _ => format!("/api/media/{}/versions", self.external_id),
        }
    }

    fn headers(&self) -> HeaderMap {
        let mut map = HeaderMap::new();
        if let Some(t) = &self.token {
            if let Ok(v) = HeaderValue::from_str(&format!("Bearer {t}")) {
                map.insert(http::header::AUTHORIZATION, v);
            }
        }
        if let Some(id) = &self.client_id {
            if let Ok(v) = HeaderValue::from_str(id) {
                map.insert("x-client-id", v);
            }
        }
        map
    }
}

/// Fetch probe versions for a media title from RemuxDB.
/// `external_id` is the item's imdb id (e.g. `tt0113277`) or, absent that, a
/// `tmdb:{id}`-prefixed id — imdb takes priority when both are known, per
/// `db::ExternalIds::stremio_lookup_id`, which callers should use to build it.
/// For an episode pass the *series* id plus `season` and `episode`.
/// Returns `None` on 404 or any error (failures are logged at debug level).
pub async fn fetch_probe(
    base_url: &str,
    token: Option<&str>,
    client_id: Option<&str>,
    external_id: &str,
    season: Option<i32>,
    episode: Option<i32>,
) -> Option<Vec<MediaInfo>> {
    let client = match RestClient::new(base_url.trim_end_matches('/')) {
        Ok(c) => c,
        Err(e) => {
            warn!(error = %e, "remuxdb: invalid base url");
            return None;
        }
    };
    let ep = MediaInfoEndpoint {
        external_id: external_id.to_string(),
        season,
        episode,
        token: token.map(|s| s.to_string()),
        client_id: client_id.map(|s| s.to_string()),
    };
    match client
        .execute(ep)
        .await
    {
        Ok(versions) => {
            debug!(count = versions.len(), "remuxdb: probe versions fetched");
            Some(versions)
        }
        // 400 means RemuxDB does not understand the id (it rejects some
        // `tmdb:` ids as "invalid media_id format"); nothing to retry or warn about.
        Err(ClientError::Http {
            status: 400 | 404, ..
        }) => None,
        Err(e) => {
            warn!(error = %e, "remuxdb: probe fetch failed");
            None
        }
    }
}

impl TryFrom<&MediaStream> for TrackPayload {
    type Error = ();

    fn try_from(ms: &MediaStream) -> Result<Self, ()> {
        match ms.type_ {
            MediaStreamType::Video => Ok(TrackPayload::Video(VideoTrackPayload {
                idx: ms.index as i32,
                codec: ms
                    .codec
                    .clone()
                    .unwrap_or_default(),
                width: ms
                    .width
                    .unwrap_or(0) as i32,
                height: ms
                    .height
                    .unwrap_or(0) as i32,
                fps: ms
                    .real_frame_rate
                    .map(|f| f as f64),
                avg_fps: ms
                    .average_frame_rate
                    .map(|f| f as f64),
                bit_rate: ms.bit_rate,
                bit_depth: ms
                    .bit_depth
                    .map(|d| d as i32),
                pixel_format: ms
                    .pixel_format
                    .clone(),
                profile: ms
                    .profile
                    .clone(),
                codec_tag: ms
                    .codec_tag
                    .clone(),
                comment: ms
                    .comment
                    .clone(),
                title: ms
                    .title
                    .clone(),
                language: ms
                    .language
                    .clone(),
                color_primaries: ms
                    .color_primaries
                    .clone(),
                color_range: ms
                    .color_range
                    .clone(),
                color_space: ms
                    .color_space
                    .clone(),
                color_transfer: ms
                    .color_transfer
                    .clone(),
                aspect_ratio: ms
                    .aspect_ratio
                    .clone(),
                rotation: ms
                    .rotation
                    .map(|r| r as i32),
                is_default: Some(ms.is_default),
                is_forced: Some(ms.is_forced),
                is_external: Some(ms.is_external),
                is_hearing_impaired: Some(ms.is_hearing_impaired),
                is_interlaced: Some(ms.is_interlaced),
                is_anamorphic: ms.is_anamorphic,
                hdr10_plus_present: Some(matches!(
                    ms.video_range_type,
                    Some(
                        VideoRangeType::Hdr10Plus
                            | VideoRangeType::DoviWithHdr10Plus
                            | VideoRangeType::DoviWithElHdr10Plus
                    )
                )),
                dv_profile: ms
                    .dv_profile
                    .map(|v| v as i32),
                dv_level: ms
                    .dv_level
                    .map(|v| v as i32),
                dv_version_major: ms
                    .dv_version_major
                    .map(|v| v as i32),
                dv_version_minor: ms
                    .dv_version_minor
                    .map(|v| v as i32),
                dv_bl_signal_compat_id: ms
                    .dv_bl_signal_compatibility_id
                    .map(|v| v as i32),
                dv_rpu_present: ms
                    .rpu_present_flag
                    .map(|v| v != 0),
                dv_bl_present: ms
                    .bl_present_flag
                    .map(|v| v != 0),
                dv_el_present: ms
                    .el_present_flag
                    .map(|v| v != 0),
                level: ms
                    .level
                    .map(|v| v as i32),
                ref_frames: ms
                    .ref_frames
                    .map(|v| v as i32),
            })),
            MediaStreamType::Audio => Ok(TrackPayload::Audio(AudioTrackPayload {
                idx: ms.index as i32,
                codec: ms
                    .codec
                    .clone()
                    .unwrap_or_default(),
                channels: ms
                    .channels
                    .unwrap_or(0) as i32,
                sample_rate: ms
                    .sample_rate
                    .unwrap_or(0) as i32,
                bit_rate: ms.bit_rate,
                bit_depth: ms
                    .bit_depth
                    .map(|d| d as i32),
                channel_layout: ms
                    .channel_layout
                    .clone(),
                profile: ms
                    .profile
                    .clone(),
                codec_tag: ms
                    .codec_tag
                    .clone(),
                comment: ms
                    .comment
                    .clone(),
                title: ms
                    .title
                    .clone(),
                language: ms
                    .language
                    .clone(),
                is_default: Some(ms.is_default),
                is_forced: Some(ms.is_forced),
                is_external: Some(ms.is_external),
                is_hearing_impaired: Some(ms.is_hearing_impaired),
            })),
            MediaStreamType::Subtitle => {
                Ok(TrackPayload::Subtitle(SubtitleTrackPayload {
                    idx: ms.index as i32,
                    codec: ms
                        .codec
                        .clone(),
                    title: ms
                        .title
                        .clone(),
                    language: ms
                        .language
                        .clone(),
                    comment: ms
                        .comment
                        .clone(),
                    is_default: Some(ms.is_default),
                    is_forced: Some(ms.is_forced),
                    is_external: Some(ms.is_external),
                    is_hearing_impaired: Some(ms.is_hearing_impaired),
                }))
            }
            _ => Err(()),
        }
    }
}

impl From<&TrackDetail> for MediaStream {
    fn from(t: &TrackDetail) -> Self {
        let type_ = match t
            .kind
            .as_str()
        {
            "video" => MediaStreamType::Video,
            "audio" => MediaStreamType::Audio,
            "subtitle" => MediaStreamType::Subtitle,
            _ => MediaStreamType::Data,
        };
        let range_type = if let Some(dv) = t.dv_profile {
            if dv > 0 {
                VideoRangeType::Dovi
            } else {
                VideoRangeType::Sdr
            }
        } else if t.hdr10_plus_present {
            VideoRangeType::Hdr10Plus
        } else {
            match t
                .color_transfer
                .as_deref()
            {
                Some("smpte2084") => VideoRangeType::Hdr10,
                Some("arib-std-b67") => VideoRangeType::Hlg,
                _ => VideoRangeType::Sdr,
            }
        };
        let video_range = match range_type {
            VideoRangeType::Sdr | VideoRangeType::Unknown => VideoRange::Sdr,
            _ => VideoRange::Hdr,
        };
        MediaStream {
            index: t.idx as i64,
            type_,
            codec: t
                .codec
                .clone(),
            bit_rate: t.bit_rate,
            bit_depth: t
                .bit_depth
                .map(|v| v as i64),
            pixel_format: t
                .pixel_format
                .clone(),
            profile: t
                .profile
                .clone(),
            title: t
                .title
                .clone(),
            language: t
                .language
                .clone(),
            is_default: t.is_default,
            is_forced: t.is_forced || title_forced,
            is_external: t.is_external,
            is_hearing_impaired: t.is_hearing_impaired || title_hearing_impaired,
            width: t
                .width
                .map(|v| v as i64),
            height: t
                .height
                .map(|v| v as i64),
            real_frame_rate: t
                .fps
                .map(|v| v as f32),
            color_primaries: t
                .color_primaries
                .clone(),
            color_range: t
                .color_range
                .clone(),
            color_space: t
                .color_space
                .clone(),
            color_transfer: t
                .color_transfer
                .clone(),
            aspect_ratio: t
                .aspect_ratio
                .clone(),
            rotation: t
                .rotation
                .map(|v| v as i64),
            dv_profile: t
                .dv_profile
                .filter(|&profile| profile > 0)
                .map(|v| v as i64),
            hdr10_plus_present_flag: Some(t.hdr10_plus_present),
            is_anamorphic: Some(t.is_anamorphic),
            level: t
                .level
                .map(|v| v as f64),
            ref_frames: t
                .ref_frames
                .map(|v| v as i64),
            channels: t
                .channels
                .map(|v| v as i64),
            sample_rate: t
                .sample_rate
                .map(|v| v as i64),
            channel_layout: t
                .channel_layout
                .clone(),
            ..Default::default()
        };
        if stream.type_ == MediaStreamType::Video {
            // RemuxDB keeps the Dolby Vision profile but not which base layer
            // it carries, which the colour transfer tells.
            stream.dv_bl_signal_compatibility_id = stream
                .dv_profile
                .map(|profile| {
                    match (
                        profile,
                        stream
                            .color_transfer
                            .as_deref(),
                    ) {
                        (7, _) => 6,
                        (5, _) => 0,
                        (_, Some("smpte2084")) => 1,
                        (_, Some("arib-std-b67")) => 4,
                        (8, _) => 2,
                        _ => 0,
                    }
                });
            let (range, range_type) = stream.video_color_range();
            stream.video_range = Some(range);
            stream.video_range_type = Some(range_type);
        }
        stream
    }
}

fn seconds_to_ticks(seconds: f64) -> Option<i64> {
    (seconds.is_finite() && seconds >= 0.0)
        .then(|| (seconds * 10_000_000.0).round() as i64)
}

fn chapter_segment_type(title: &str) -> Option<MediaSegmentType> {
    let normalized = title.to_ascii_lowercase();
    if normalized.contains("intro") {
        Some(MediaSegmentType::Intro)
    } else if normalized.contains("recap") {
        Some(MediaSegmentType::Recap)
    } else if normalized.contains("credits") || normalized.contains("outro") {
        Some(MediaSegmentType::Outro)
    } else if normalized.contains("preview") {
        Some(MediaSegmentType::Preview)
    } else if normalized.contains("commercial")
        || normalized.contains(" ad ")
        || normalized == "ad"
    {
        Some(MediaSegmentType::Commercial)
    } else {
        None
    }
}

fn chapter_info(version: &MediaInfo) -> Vec<MediaChapterInfo> {
    version
        .chapters
        .iter()
        .filter_map(|chapter| {
            let start_position_ticks = seconds_to_ticks(chapter.start_time?)?;
            let end_position_ticks = chapter
                .end_time
                .and_then(seconds_to_ticks)
                .filter(|end| *end > start_position_ticks);
            Some(MediaChapterInfo {
                id: chapter.id,
                title: chapter
                    .title
                    .clone(),
                start_position_ticks,
                end_position_ticks,
            })
        })
        .collect()
}

fn chapter_segments(chapters: &[MediaChapterInfo]) -> MediaSegments {
    let mut segments = MediaSegments::default();
    for chapter in chapters {
        let Some(kind) = chapter
            .title
            .as_deref()
            .and_then(chapter_segment_type)
        else {
            continue;
        };
        let Some(end_ticks) = chapter.end_position_ticks else {
            continue;
        };
        let segment = Segment {
            start_ticks: chapter.start_position_ticks,
            end_ticks,
        };
        match kind {
            MediaSegmentType::Intro
                if segments
                    .intro
                    .is_none() =>
            {
                segments.intro = Some(segment)
            }
            MediaSegmentType::Outro
                if segments
                    .outro
                    .is_none() =>
            {
                segments.outro = Some(segment)
            }
            MediaSegmentType::Recap
                if segments
                    .recap
                    .is_none() =>
            {
                segments.recap = Some(segment)
            }
            MediaSegmentType::Preview
                if segments
                    .preview
                    .is_none() =>
            {
                segments.preview = Some(segment)
            }
            MediaSegmentType::Commercial
                if segments
                    .commercial
                    .is_none() =>
            {
                segments.commercial = Some(segment)
            }
            _ => {}
        }
    }
    segments
}

impl From<&MediaInfo> for MediaSourceInfo {
    fn from(version: &MediaInfo) -> Self {
        let chapters = chapter_info(version);
        let segments = (!version.virtual_chapters)
            .then(|| chapter_segments(&chapters))
            .filter(|segments| !segments.is_empty());
        MediaSourceInfo {
            container: version
                .container
                .as_deref()
                .map(remux_utils::normalize_container),
            size: version.size,
            run_time_ticks: version
                .duration
                .map(|d| (d * 10_000_000.0).round() as i64),
            bitrate: version.bitrate,
            media_streams: version
                .tracks
                .iter()
                .map(MediaStream::from)
                .collect(),
            chapters,
            virtual_chapters: version.virtual_chapters,
            chapters_inherited: false,
            chapter_source_content_hash: version
                .content_hash
                .clone(),
            content_hash: version
                .content_hash
                .clone(),
            segments,
            ..Default::default()
        }
    }
}
