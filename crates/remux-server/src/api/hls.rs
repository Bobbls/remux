use std::sync::{Arc, atomic::Ordering};

use axum::{
    body::Body,
    extract::{Path, State},
    response::IntoResponse,
};
use axum_anyhow::ApiResult as Result;
use axum_extra::extract::Query;
use http::{Response, StatusCode};
use remux_macros::get;
use tokio_util::io::ReaderStream;
use tracing::{debug, error, info, trace, warn};
use uuid::Uuid;

use remux_sdks::remux::{AudioCodec, HardwareAccelerationType};

use crate::{
    AppState, IntoApiError, OptionExt, api, common,
    common::{TickUnit, ToRunTimeTicks},
    db,
    db::auth,
    playback::session::{
        HlsSegmentFile, HlsSegmentFormat, TranscodeSession, TranscodeState,
    },
    playback_session::{FfmpegTrack, ServedPlayback, TRANSCODE_CREATE_LOCKS},
};

enum HlsSessionResult {
    Transcode(Arc<tokio::sync::RwLock<TranscodeSession>>, String),
    /// The request needs processing the server or user policy disallows.
    Forbidden(&'static str),
}

const PLAYBACK_START_TICKS_DATA_ID: &str = "com.remux.playback-start-ticks";
const PREWARM_LEASE_SECS: u64 = 90;

async fn wait_for_transcode_path(
    session: &Arc<tokio::sync::RwLock<TranscodeSession>>,
    path: &std::path::Path,
    timeout: std::time::Duration,
) -> bool {
    let output_tx = session
        .read()
        .await
        .output_tx
        .clone();
    let mut output_rx = output_tx.subscribe();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if path.exists() {
            return true;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero()
            || tokio::time::timeout(remaining, output_rx.changed())
                .await
                .is_err()
        {
            return path.exists();
        }
    }
}

async fn wait_for_variant_playlist(
    session: &Arc<tokio::sync::RwLock<TranscodeSession>>,
    path: &std::path::Path,
    timeout: std::time::Duration,
) -> String {
    let (output_tx, state_tx) = {
        let session = session
            .read()
            .await;
        (
            session
                .output_tx
                .clone(),
            session
                .state_tx
                .clone(),
        )
    };
    wait_for_variant_playlist_signals(
        output_tx.subscribe(),
        state_tx.subscribe(),
        path,
        timeout,
    )
    .await
}

async fn wait_for_variant_playlist_signals(
    mut output_rx: tokio::sync::watch::Receiver<u64>,
    mut state_rx: tokio::sync::watch::Receiver<TranscodeState>,
    path: &std::path::Path,
    timeout: std::time::Duration,
) -> String {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Ok(text) = tokio::fs::read_to_string(path).await {
            if text.contains("#EXT-X-TARGETDURATION") {
                return text;
            }
        }

        // FFmpeg publishes terminal state independently of output-directory
        // notifications. Once it has failed (or completed without ever
        // opening a playlist), waiting for another file event can only burn
        // the entire startup deadline and delay source fallback.
        if matches!(
            *state_rx.borrow(),
            TranscodeState::Complete | TranscodeState::Error(_)
        ) {
            return String::new();
        }

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return String::new();
        }
        tokio::select! {
            changed = output_rx.changed() => {
                if changed.is_err() {
                    return String::new();
                }
            }
            changed = state_rx.changed() => {
                if changed.is_err() {
                    return String::new();
                }
            }
            () = tokio::time::sleep(remaining) => return String::new(),
        }
    }
}

fn add_playback_start_acknowledgement(
    playlist: String,
    start_time_ticks: Option<i64>,
) -> String {
    let Some(ticks) = start_time_ticks.filter(|ticks| *ticks > 0) else {
        return playlist;
    };
    let acknowledgement = format!(
        "#EXT-X-SESSION-DATA:DATA-ID=\"{}\",VALUE=\"{}\"\n",
        PLAYBACK_START_TICKS_DATA_ID, ticks,
    );
    playlist.replacen("#EXTM3U\n", &format!("#EXTM3U\n{acknowledgement}"), 1)
}

fn add_playback_generation_to_master(
    playlist: String,
    start_time_ticks: Option<i64>,
) -> String {
    let Some(ticks) = start_time_ticks.filter(|ticks| *ticks > 0) else {
        return playlist;
    };
    playlist
        .lines()
        .map(|line| {
            if line.starts_with('#') || !line.contains(".m3u8") {
                return line.to_string();
            }
            let separator = if line.contains('?') { '&' } else { '?' };
            format!("{line}{separator}StartTimeTicks={ticks}")
        })
        .collect::<Vec<_>>()
        .join("\n")
        + "\n"
}

/// A session may be claimed — left running rather than restarted — only when
/// the request matches the transcode it is already running. The seek must
/// match to the exact tick: truncating to whole seconds could bind the
/// acknowledgement to ticks ffmpeg never used. An explicitly different audio
/// stream index must also never claim: the running ffmpeg has the previous
/// track mapped, while the client believes its own selection is playing
/// (a prewarm started with the server's default index and claimed by a player
/// with a preference index played the default track behind an English UI).
/// None means "no opinion" and never blocks a claim. This must hold for every
/// repeated master request, prewarm or not: playlist retries during the
/// readiness window re-send the same parameters and have to be idempotent,
/// while a different value is a genuine change and forces a restart.
fn can_claim_hls_session(
    session_requested_ticks: i64,
    session_audio_index: Option<i32>,
    request_ticks: Option<i64>,
    request_audio_index: Option<i32>,
) -> bool {
    let ticks_match = session_requested_ticks
        == request_ticks
            .unwrap_or(0)
            .max(0);
    let audio_matches = match (session_audio_index, request_audio_index) {
        (Some(running), Some(requested)) => running == requested,
        _ => true,
    };
    ticks_match && audio_matches
}

/// Ticks to acknowledge as the playback start: the measured keyframe-aligned
/// start once known, otherwise the exact ticks ffmpeg was started with.
fn acknowledged_start_ticks(
    requested_start_ticks: i64,
    actual_start_ticks: Option<i64>,
) -> Option<i64> {
    actual_start_ticks.or((requested_start_ticks > 0).then_some(requested_start_ticks))
}

fn ffprobe_bin() -> String {
    std::env::var("FFPROBE_PATH").unwrap_or_else(|_| "ffprobe".into())
}

/// MPEG-TS timestamps wrap modulo 2^33 ticks of a 90 kHz clock. A copy+seek
/// session's pre-target keyframe packets carry negative PTS (we pass
/// `-avoid_negative_ts disabled`), which mpegts stores wrapped near the top of
/// the range, so ffprobe reports them as a huge positive time.
const MPEGTS_WRAP_SECS: f64 = 8_589_934_592.0 / 90_000.0; // 2^33 / 90000

/// Convert the first video packet's pts_time of a copy+seek session's first
/// segment into a signed offset from the requested start. The input seek may
/// land on a keyframe on either side of the request (container- and
/// demuxer-dependent), so the offset is genuinely signed: a live Matroska
/// session measured its first video packet at +1.483s. Magnitudes beyond two
/// minutes are demuxer noise and clamp to zero (actual == requested).
fn pts_offset_secs(pts_time: f64) -> f64 {
    let unwrapped = if pts_time > MPEGTS_WRAP_SECS / 2.0 {
        pts_time - MPEGTS_WRAP_SECS
    } else {
        pts_time
    };
    if unwrapped.abs() > 120.0 {
        0.0
    } else {
        unwrapped
    }
}

/// Lowest-index segment file currently on disk — the first file ffmpeg
/// produced for this generation (segment-driven restarts bump -start_number,
/// so it is not necessarily segment_00000).
fn first_segment_path(
    dir: &std::path::Path,
    use_fmp4: bool,
) -> Option<std::path::PathBuf> {
    let ext = if use_fmp4 { "m4s" } else { "ts" };
    let mut best: Option<(u32, std::path::PathBuf)> = None;
    for entry in std::fs::read_dir(dir)
        .ok()?
        .flatten()
    {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let Some(idx) = name
            .strip_prefix("segment_")
            .and_then(|n| n.strip_suffix(&format!(".{ext}")))
            .and_then(|n| {
                n.parse::<u32>()
                    .ok()
            })
        else {
            continue;
        };
        if best
            .as_ref()
            .map_or(true, |(best_idx, _)| idx < *best_idx)
        {
            best = Some((idx, entry.path()));
        }
    }
    best.map(|(_, path)| path)
}

/// Parse ffprobe's csv packet output for the first pts_time per track type.
/// The `csv=p=0` writer terminates rows with a comma (`video,1.483000,`),
/// which a bare f64 parse rejects.
fn parse_ffprobe_first_track_pts(stdout: &str) -> Option<f64> {
    let mut first_audio: Option<f64> = None;
    let mut first_video: Option<f64> = None;
    for line in stdout.lines() {
        let mut parts = line.split(',');
        let kind = parts
            .next()
            .unwrap_or("")
            .trim();
        let pts = parts
            .next()
            .map(|raw| {
                raw.trim()
                    .parse::<f64>()
                    .ok()
            })
            .flatten();
        let Some(pts) = pts else { continue };
        match kind {
            "audio" if first_audio.is_none() => first_audio = Some(pts),
            "video" if first_video.is_none() => first_video = Some(pts),
            _ => {}
        }
        if first_audio.is_some() && first_video.is_some() {
            break;
        }
    }
    first_audio
        .into_iter()
        .chain(first_video)
        .reduce(f64::min)
}

/// Read the earliest audio or video packet pts_time from a segment file.
/// hls.js anchors its timeline at the first timestamp present, so the
/// acknowledged playback start must be the minimum of the two tracks: the
/// video keyframe can land on either side of the request, and a
/// cluster-skipped audio track can start seconds later than the video.
async fn probe_first_track_pts_secs(path: &std::path::Path) -> Option<f64> {
    let output = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        tokio::process::Command::new(ffprobe_bin())
            .args([
                "-v",
                "error",
                "-show_entries",
                "packet=stream_type,pts_time",
                "-read_intervals",
                "%+1",
                "-of",
                "csv=p=0",
            ])
            .arg(path)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output
        .status
        .success()
    {
        return None;
    }
    parse_ffprobe_first_track_pts(&String::from_utf8_lossy(&output.stdout))
}

/// Shared session setup: look up or create the transcode session for an HLS
/// request. Returns the session handle and the resolved play_session_id.
/// Whether a request for `requested_start_secs` on a running transcode is a
/// seek. A live stream has nothing to seek to, and a player refreshing its
/// playlist repeats the URL it started with: neither is one.
fn is_seek(requested_start_secs: u32, is_live: bool, running_start_secs: u32) -> bool {
    !is_live && requested_start_secs != running_start_secs
}

/// A picked version held as the item id plays its owner with that version as
/// the source, same as PlaybackInfo and the static stream.
async fn version_as_source(
    state: &AppState,
    auth: &auth::AuthSession,
    id: Uuid,
    q: &mut api::HlsVideoQuery,
) -> Uuid {
    let (id, media_source_id) = crate::services::StreamService::version_target(
        &state.ctx,
        Some(UserId(
            auth.user
                .id,
        )),
        id,
        q.media_source_id,
    )
    .await;
    q.media_source_id = media_source_id;
    id
}

async fn create_hls_session(
    state: &AppState,
    auth: &auth::AuthSession,
    id: Uuid,
    q: &mut api::HlsVideoQuery,
) -> Result<HlsSessionResult> {
    let play_session_id = q
        .play_session_id
        .clone()
        .unwrap_or_else(|| {
            common::get_uuid()
                .as_simple()
                .to_string()
        });
    // Serialize the whole stop/lookup/create/attach sequence per
    // play_session_id, from before the first await: the lookup-or-create path
    // awaits DB queries and filesystem ops, so two requests racing for the
    // same session would otherwise each spawn their own ffmpeg process, and
    // a stop arriving meanwhile would miss the transcode being created.
    let _create_guard = TRANSCODE_CREATE_LOCKS
        .lock(play_session_id.clone())
        .await;
    let id = version_as_source(state, auth, id, q).await;

    // Playback owns the upstream source. Cancel speculative subtitle cache
    // warming before any lookup or FFmpeg startup so it cannot consume the
    // provider's connection/rate-limit budget ahead of first frame.
    crate::api::subtitles::cancel_subtitle_pre_extraction(id);

    debug!("Using play session ID: {}", play_session_id);

    let encoding_opts_hls = crate::db::Settings::get_encoding_config(
        &state
            .ctx
            .db,
    )
    .await
    .unwrap_or_default();
    let permissions =
        PlaybackPermissions::for_user(&encoding_opts_hls, Some(&auth.user));
    let video_codec_raw = q
        .video_codec
        .as_deref()
        .unwrap_or("copy");
    let video_codec = if video_codec_raw == "none" {
        "none".to_string()
    } else if video_codec_raw == "copy" || !video_transcode_enabled_hls {
        "copy".to_string()
    } else {
        "h264".to_string()
    };
    let audio_codec = q
        .audio_codec
        .clone()
        .unwrap_or_else(|| "aac".to_string());
    let segment_length = q
        .segment_length
        .unwrap_or(6) as u32;

    // Look up existing session or create a new one.
    // When the client seeks it sends the same PlaySessionId but with a new
    // StartTimeTicks.  In that case we must stop the old transcode job and
    // restart from the requested position — otherwise the player waits for
    // segments that the old job will never produce at the new offset.
    //
    // Serialize the whole stop/lookup/create/attach sequence per
    // play_session_id: the lookup-or-create path below awaits DB queries and
    // filesystem ops with no lock held, so two requests racing for the same
    // session would otherwise both see no existing transcode and each spawn
    // their own ffmpeg process, with the loser's session silently overwritten
    // (and its ffmpeg process orphaned) by attach_transcode.
    let _create_guard = TRANSCODE_CREATE_LOCKS
        .lock(play_session_id.clone())
        .await;
    let requested_media_source_id = q
        .media_source_id
        .unwrap_or(id);
    if let Some(existing) = state
        .ctx
        .sessions
        .get_transcode(&play_session_id)
    {
        let current_media_source_id = existing
            .read()
            .await
            .media_source_id;
        if current_media_source_id != requested_media_source_id {
            info!(
                play_session_id = %play_session_id,
                current_media_source_id = %current_media_source_id,
                requested_media_source_id = %requested_media_source_id,
                "media source changed - stopping old transcode session"
            );
            state
                .ctx
                .sessions
                .stop_transcode(&play_session_id)
                .await;
        }
    }
    let is_seeking = q
        .start_time_ticks
        .is_some_and(|t| t > 0);
    if is_seeking {
        if let Some(existing) = state
            .ctx
            .sessions
            .get_transcode(&play_session_id)
        {
            // A repeated master request carrying the same StartTimeTicks and
            // audio track is a playlist retry, not a seek: claiming must be
            // idempotent, or every retry during the readiness window kills
            // and restarts the transcode and the first segment never
            // materialises. A different tick value is a genuine seek, and a
            // different explicit audio index is a genuine track change —
            // both stop the session and restart from the request. Truncated
            // seconds could acknowledge ticks ffmpeg never used (baked-in
            // subtitle desync).
            let can_claim = {
                let current = existing
                    .read()
                    .await;
                can_claim_hls_session(
                    current.requested_start_ticks,
                    current.audio_stream_index,
                    q.start_time_ticks,
                    q.audio_stream_index
                        .filter(|&v| v >= 0),
                )
            };
            if !can_claim {
                debug!(
                    play_session_id = %play_session_id,
                    start_time_ticks = ?q.start_time_ticks,
                    "seek detected — stopping old transcode session and restarting"
                );
                state
                    .ctx
                    .sessions
                    .stop_transcode(&play_session_id)
                    .await;
            }
        }
    }
    let session = if let Some(existing) = state
        .ctx
        .sessions
        .get_transcode(&play_session_id)
    {
        existing
            .read()
            .await
            .prewarm
            .store(
                q.prewarm
                    .unwrap_or(false),
                Ordering::Relaxed,
            );
        existing
    } else {
        // Fetch media info to get the stream URL
        let media_source_id = requested_media_source_id;
        let media = db::Media::get_by_id(
            &state
                .ctx
                .db,
            &media_source_id,
        )
        .await?
        .context_not_found("media not found")?;

        let mut resolved_media = media.clone();
        if resolved_media.kind == db::MediaKind::StreamGroup {
            let gid = resolved_media.id;
            let scope = state
                .ctx
                .addons
                .stream_scope(
                    &state
                        .ctx
                        .db,
                    Some(
                        auth.user
                            .id,
                    ),
                )
                .await;
            let candidates = db::StreamGroup::streams_for(
                &state
                    .ctx
                    .db,
                &gid,
                &id,
                Some(scope),
            )
            .await?;
            resolved_media = candidates
                .into_iter()
                .next()
                .context_not_found("no streams available for this group")?;
        }
        // Refuse to stream a title the user's policy hides.
        if resolved_media
            .is_hidden_by_policy(
                &state
                    .ctx
                    .db,
                &auth.user,
            )
            .await?
        {
            return Err(anyhow::anyhow!("not found").context_not_found("not found"));
        }
        resolved_media.stream_scope = Some(
            state
                .ctx
                .addons
                .stream_scope(
                    &state
                        .ctx
                        .db,
                    Some(
                        auth.user
                            .id,
                    ),
                )
                .await,
        );
        if matches!(
            resolved_media.kind,
            db::MediaKind::Movie | db::MediaKind::Episode
        ) {
            let mut sources = resolved_media
                .streams(
                    &state
                        .ctx
                        .db,
                )
                .await?;
            // Sort probed-first so the same pre-probed source that PlaybackInfo
            // selected is the one ffmpeg actually opens. Without this, when
            // media_source_id is the item_id (auto-play), the HLS session
            // falls through to .next() and picks the first DB-ordered source —
            // which may be unprobed and dead, despite a working probed source
            // being available further down the list.
            sources.sort_by_key(|s| {
                if s.probe_data
                    .as_ref()
                    .is_some_and(|p| {
                        p.video_stream()
                            .is_some()
                            || p.audio_stream()
                                .is_some()
                    })
                {
                    0u8
                } else {
                    1u8
                }
            });
            resolved_media = if let Some(wanted) = q.media_source_id {
                sources
                    .iter()
                    .find(|s| s.id == wanted)
                    .cloned()
            } else {
                None
            }
            .or_else(|| {
                sources
                    .into_iter()
                    .next()
            })
            .context_not_found("no playable source found")?;
        } else if resolved_media.kind == db::MediaKind::Track || video_codec == "none" {
            resolved_media = crate::services::StreamService::lookup(
                &state.ctx,
                id,
                q.media_source_id,
                Some(
                    &auth
                        .device
                        .id,
                ),
                Some(
                    auth.user
                        .id,
                ),
            )
            .await
            .map_err(super::playback::stream_lookup_error)?;
        }

        if let Some(crate::stream::StreamInfo {
            descriptor: crate::stream::StreamDescriptor::Torrent { info_hash, .. },
            ..
        }) = resolved_media
            .stream_info
            .as_ref()
        {
            if let Some(torrent) = state
                .ctx
                .torrent
                .read()
                .await
                .clone()
            {
                state
                    .ctx
                    .sessions
                    .retain_torrent(&play_session_id, &torrent, info_hash)
                    .await;
            }
        }

        let input_url = resolved_media
            .stream_info
            .as_ref()
            .map(|si| {
                si.descriptor
                    .server_input(
                        resolved_media.id,
                        state
                            .ctx
                            .config
                            .port,
                    )
            })
            .context_not_found("media source has no URL")?;

        // Kill any earlier startup transcode this device left running for the
        // same channel before we spawn a new ffmpeg. IPTV proxies allow one
        // reader per channel; a stale ffmpeg holding that connection would 503
        // this one and neither could produce segments (the per-PlaySessionId
        // create-lock doesn't cover a client that rotates PlaySessionIds).
        state
            .ctx
            .sessions
            .reap_competing_startups(
                &auth
                    .device
                    .id,
                &input_url,
                &play_session_id,
            )
            .await;

        let output_dir =
            std::path::PathBuf::from("transcode_sessions").join(&play_session_id);
        // Keep the API stable (no RunId in URLs) by reusing one on-disk path per
        // PlaySessionId and clearing stale segments when a transcode restarts.
        let _ = tokio::fs::remove_dir_all(&output_dir).await;
        // Use the URL-path item (`id`) to determine liveness so that a specific
        // stream source (MediaSourceId = stream child, kind = Stream) doesn't
        // incorrectly produce is_live = false for live-TV sessions.
        let parent_is_tv_channel = if id != media_source_id {
            let db = &state
                .ctx
                .db;
            match db::Media::get_by_id(db, &id).await {
                Ok(opt) => opt.map_or(false, |m| m.is_live()),
                Err(e) => {
                    warn!(err = %e, item_id = %id, "failed to look up parent media for is_live; treating as not-live");
                    false
                }
            }
        } else {
            false
        };
        let is_live = resolved_media.is_live() || parent_is_tv_channel;
        let source_audio = resolved_media
            .probe_data
            .as_ref()
            .and_then(|p| {
                selected_audio_stream(
                    p,
                    q.audio_stream_index
                        .map(i64::from),
                )
            });
        let source_audio_codec = source_audio.and_then(|s| {
            s.codec
                .clone()
        });
        let source_video_stream = resolved_media
            .probe_data
            .as_ref()
            .and_then(|p| p.video_stream());
        let source_video_codec = source_video_stream
            .as_ref()
            .and_then(|s| {
                s.codec
                    .clone()
            });
        // The HLS request carries no device profile, but the one the client
        // reported at PlaybackInfo time is stored on its device.
        let client_profile = auth
            .device
            .parsed_device_profile();
        let hevc_in_ts = client_profile
            .as_ref()
            .is_some_and(client_wants_hevc_in_ts);
        let segment_container = SegmentContainer::for_codecs(
            video_codec.is_copy(),
            source_video_codec.as_deref(),
            hevc_in_ts,
        );
        let hls_profile = client_profile
            .as_ref()
            .and_then(|p| hls_transcoding_profile(p, segment_container));
        // Channels the client takes for audio re-encoded to `codec`. Live
        // channels always go out as stereo (see the LATM note below).
        let requested_cap = [q.transcoding_max_audio_channels, q.max_audio_channels]
            .into_iter()
            .flatten()
            .filter(|&c| c > 0)
            .min();
        let channel_cap = |codec: &str| {
            if is_live {
                return None;
            }
            let profile_cap = client_profile
                .as_ref()
                .and_then(|p| hls_client_max_channels(p, hls_profile, codec));
            min_cap(profile_cap, requested_cap)
        };
        // Re-encoded audio keeps the source layout up to the client's cap, so
        // only a source within that cap can be passed through unchanged.
        let audio_passthrough = audio_is_passthrough(
            &audio_codec_raw,
            source_audio_codec.as_deref(),
            source_audio.and_then(|s| s.channels),
            source_audio.and_then(|s| s.bit_rate),
            Some(hls_channel_cap(channel_cap(&audio_codec_raw))),
            q.audio_bit_rate
                .map(i64::from),
        );
        if permissions
            .resolve_codecs(
                video_codec_raw,
                &audio_codec_raw,
                audio_passthrough,
                burn_subtitle,
            )
            .direct_play_only
        {
            return Ok(HlsSessionResult::Forbidden(
                "HLS playback requires remuxing",
            ));
        }
        // --- Why we force audio transcoding for live channels ---
        //
        // IPTV/broadcast streams frequently carry AAC encoded in LATM format
        // (Low-overhead MPEG-4 Audio Transport Multiplex). ffprobe identifies
        // LATM streams as codec "aac" but reports sample_rate=0 because the
        // sample rate is stored implicitly inside the AudioSpecificConfig
        // bitstream rather than in an ADTS header. When ffmpeg copies these
        // bits into an HLS/TS segment without re-encoding, the resulting
        // segment still contains LATM-framed audio.
        //
        // Native clients (Swiftfin, Streamyfin, VLC) decode via OS-level
        // hardware decoders that handle LATM transparently. Safari running
        // hls.js goes through the browser's Media Source Extensions (MSE)
        // API, which only accepts standard ADTS-framed AAC. Feeding it LATM
        // produces a silent or immediately-failed decode — the segment HTTP
        // response is 200 and the bytes arrive, but the player can't present
        // any video.
        //
        // The Jellyfin Web device profile declares MaxAudioChannels=6 and
        // lists "aac" as a supported codec without any channel-count or
        // sample-rate codec-profile conditions, so our PlaybackInfo decision
        // layer has no basis on which to reject copy — it looks like a
        // perfectly legal copy of a supported codec. Jellyfin server has a
        // SampleRate<=0 guard in CanStreamCopyAudio, but that guard is gated
        // on the client explicitly requesting an AudioSampleRate, which
        // Jellyfin Web does not do; so Jellyfin server has the same gap.
        //
        // Workaround: always re-encode audio to standard ADTS AAC stereo for
        // live channels, regardless of what the client negotiated. The
        // existing audio_channels logic (None for copy, Some(2) for transcode)
        // then kicks in automatically and produces the correct stereo downmix.
        let audio_codec = resolve_live_audio_codec(is_live, &audio_codec);

        // Live streams have no fixed duration — skip all runtime lookups.
        let (runtime_ticks, runtime_is_probed) = if is_live {
            (0, false)
        } else {
            // A successful probe describes the selected file and is authoritative.
            // Stored runtime is item metadata and may describe another cut.
            let stored_ticks = resolved_media
                .runtime
                .or(media.runtime)
                .filter(|&r| r > 0)
                .and_then(|r| r.to_ticks(TickUnit::Seconds));
            let probe_ticks = resolved_media
                .probe_data
                .as_ref()
                .and_then(|p| p.run_time_ticks)
                .filter(|&t| t > 0);
            let rt = probe_ticks.or(stored_ticks);
            let runtime_ticks = match rt {
                Some(t) if t > 0 => t,
                _ => db::Media::get_by_id(
                    &state
                        .ctx
                        .db,
                    &id,
                )
                .await
                .ok()
                .flatten()
                .and_then(|m| m.runtime)
                .filter(|&r| r > 0)
                .and_then(|r| r.to_ticks(TickUnit::Seconds))
                .unwrap_or(0),
            };
            (runtime_ticks, probe_ticks.is_some())
        };
        debug!(runtime_ticks, is_live, segment_length, "transcode session");
        let source_video_profile = source_video_stream
            .as_ref()
            .and_then(|s| {
                s.profile
                    .clone()
            });
        let source_video_level = source_video_stream
            .as_ref()
            .and_then(|s| s.level);
        let source_video_range_type = source_video_stream
            .as_ref()
            .and_then(|s| s.video_range_type);
        let source_video_width = source_video_stream
            .as_ref()
            .and_then(|s| s.width);
        let source_video_height = source_video_stream
            .as_ref()
            .and_then(|s| s.height);
        let source_frame_rate = source_video_stream
            .as_ref()
            .and_then(|s| s.real_frame_rate);
        debug!(
            ?source_video_codec,
            ?source_video_profile,
            ?source_video_level,
            ?source_video_range_type,
            source_video_width,
            source_video_height,
            source_frame_rate,
            "source video codec for HLS session"
        );
        let session_video_bitrate = if video_codec.is_copy() {
            None
        } else {
            Some(crate::playback::engine::effective_video_bitrate(
                resolved_media
                    .probe_data
                    .as_ref()
                    .and_then(|p| p.video_bitrate()),
                q.video_bit_rate
                    .map(i64::from),
                q.max_streaming_bitrate,
            ))
        };
        let session_hw_accel = if video_codec.is_copy() {
            None
        } else {
            match encoding_opts_hls
                .hardware_acceleration_type
                .unwrap_or_default()
            {
                HardwareAccelerationType::None => None,
                hw => Some(hw.to_string()),
            }
        };
        let session = TranscodeSession::new(
            play_session_id.clone(),
            auth.user
                .id,
            id,
            media_source_id,
            input_url.clone(),
            output_dir,
            video_codec.clone(),
            audio_codec.clone(),
            q.audio_stream_index
                .map(|v| v as i32)
                .filter(|&v| v >= 0),
            q.subtitle_stream_index
                .map(|v| v as i32),
            burn_subtitle,
            segment_length,
            // Parse reasons from query param (set by playbackinfo on the transcoding URL)
            q.transcode_reasons
                .as_deref()
                .map(api::TranscodeReasons::from_query_value)
                .unwrap_or_default(),
            runtime_ticks,
            runtime_is_probed,
            q.prewarm
                .unwrap_or(false),
            is_live,
            source_video_codec,
            source_audio_codec,
            q.video_codec_tag
                .clone(),
            source_video_profile,
            source_video_level,
            source_video_range_type,
            source_video_width,
            source_video_height,
            source_frame_rate,
            session_video_bitrate,
            session_hw_accel,
        );

        session
            .write()
            .await
            .audio_sample_rate = q.audio_sample_rate;

        // Record the exact seek this ffmpeg process will perform before the
        // session becomes visible to other requests — the prewarm claim check
        // and the start acknowledgement read this value.
        session
            .write()
            .await
            .requested_start_ticks = q
            .start_time_ticks
            .unwrap_or(0)
            .max(0);

        state
            .ctx
            .sessions
            .attach_transcode(
                &play_session_id,
                &auth
                    .device
                    .id,
                session.clone(),
            )
            .await
        {
            return Err(anyhow::anyhow!("shutting down")
                .context_internal("server is shutting down"));
        }

        // Start transcoding in background
        let _session_clone = session.clone();
        let encoding_opts = encoding_opts_hls.clone();
        let params = crate::playback::engine::TranscodeParams {
            audio_sample_rate: q.audio_sample_rate,
            input_url,
            input_is_hls: resolved_media.probes_as_hls(),
            output_dir: session
                .read()
                .await
                .output_dir
                .clone(),
            video_codec: video_codec.clone(),
            audio_codec: audio_codec.clone(),
            segment_length,
            start_time_ticks: q.start_time_ticks,
            hls_start_number: 0,
            first_segment_length_secs: state
                .ctx
                .config
                .hls_first_segment_secs,
            max_width: q
                .max_width
                .map(|v| v as u32),
            max_height: q
                .max_height
                .map(|v| v as u32),
            video_bitrate: session_video_bitrate,
            audio_bitrate: q
                .audio_bit_rate
                .map(|v| v as u32),
            // Force stereo downmix when transcoding audio — multi-channel AAC
            // (e.g. 6.1 from DTS-HD) causes MEDIA_ERR_SRC_NOT_SUPPORTED on most
            // browsers and iOS Safari.
            audio_channels: if audio_codec == "copy" {
                None
            } else {
                Some(
                    q.max_audio_channels
                        .unwrap_or(2)
                        .clamp(1, 2),
                )
            },
            audio_stream_index: q
                .audio_stream_index
                .map(|v| v as i32)
                .filter(|&v| v >= 0),
            subtitle_stream_index: q
                .subtitle_stream_index
                .map(|v| v as i32),
            burn_subtitle,
            subtitle_width: None,
            subtitle_height: None,
            encoding_preset: encoding_opts.encoding_preset,
            source_video_codec: session
                .read()
                .await
                .source_video_codec
                .clone(),
            source_audio_codec: session
                .read()
                .await
                .source_audio_codec
                .clone(),
            trusted_probe_data: resolved_media
                .probe_data
                .as_ref()
                .is_some_and(|p| {
                    p.video_stream()
                        .is_some()
                        || p.audio_stream()
                            .is_some()
                }),
            source_frame_rate,
            hardware_acceleration_type: encoding_opts
                .hardware_acceleration_type
                .unwrap_or_default(),
            vaapi_device: encoding_opts
                .vaapi_device
                .unwrap_or_else(|| "/dev/dri/renderD128".to_string()),
            vaapi_driver: encoding_opts
                .vaapi_driver
                .unwrap_or_default(),
            source_video_range_type,
            enable_tonemapping: encoding_opts
                .enable_tonemapping
                .unwrap_or(false),
            enable_vpp_tonemapping: encoding_opts
                .enable_vpp_tonemapping
                .unwrap_or(false),
            tonemapping_algorithm: encoding_opts
                .tonemapping_algorithm
                .unwrap_or_else(|| "hable".to_string()),
            tonemapping_desat: encoding_opts
                .tonemapping_desat
                .unwrap_or(0.0),
            tonemapping_peak: encoding_opts
                .tonemapping_peak
                .unwrap_or(0.0),
            allow_hevc_encoding: encoding_opts
                .allow_hevc_encoding
                .unwrap_or(false),
            allow_av1_encoding: encoding_opts
                .allow_av1_encoding
                .unwrap_or(false),
            h264_crf: encoding_opts
                .h264_crf
                .unwrap_or(23),
            is_live,
            normalize_audio_loudness: encoding_opts
                .normalize_audio_loudness
                .unwrap_or(false),
        };

        // Spawn the transcode task with proper error handling
        let media_title_for_log = resolved_media
            .title
            .clone();
        let transcode_reasons_for_log = q
            .transcode_reasons
            .clone();
        let log_user = auth
            .user
            .username
            .clone();
        let log_client = auth
            .device
            .app_name
            .clone();
        let play_session_id_for_log = play_session_id.clone();
        let session_clone = session.clone();
        tokio::spawn(async move {
            let play_session_id = play_session_id_for_log;
            let start_secs = params
                .start_time_ticks
                .unwrap_or(0)
                / 10_000_000;
            let resolution = match (params.max_width, params.max_height) {
                (Some(w), Some(h)) => format!("{}x{}", w, h),
                (Some(w), None) => format!("{}w", w),
                (None, Some(h)) => format!("{}h", h),
                _ => "native".to_string(),
            };
            info!(
                play_session_id = %play_session_id,
                title = %media_title_for_log,
                user = %log_user,
                client = %log_client,
                video_codec = %params.video_codec,
                audio_codec = %params.audio_codec,
                resolution,
                video_bitrate = ?params.video_bitrate,
                hw_accel = ?params.hardware_acceleration_type,
                transcode_reasons = ?transcode_reasons_for_log,
                start_secs,
                "▶ Playback started (transcode)"
            );
            if let Err(e) =
                crate::playback::engine::start_transcode(session_clone, params).await
            {
                error!("Transcode failed: {:#}", e);
            }
        });

        session
    };

    let served = {
        let session = session
            .read()
            .await;
        ServedPlayback::Ffmpeg {
            video: FfmpegTrack::new(
                &session.video_codec,
                session
                    .source_video_codec
                    .as_deref(),
            ),
            audio: FfmpegTrack::new(
                &session.audio_codec,
                session
                    .source_audio_codec
                    .as_deref(),
            ),
        }
    };
    state
        .ctx
        .sessions
        .record_server_play_method(&play_session_id, served);

    Ok(HlsSessionResult::Transcode(session, play_session_id))
}

fn audio_hls_query(mut q: api::HlsVideoQuery) -> api::HlsVideoQuery {
    q.video_codec = Some("none".into());
    q.audio_codec = Some("aac".into());
    q.audio_sample_rate = Some(
        [8000, 11025, 12000, 16000, 22050, 24000, 32000, 44100, 48000]
            .into_iter()
            .filter(|rate| {
                *rate
                    <= q.audio_sample_rate
                        .unwrap_or(44100)
            })
            .last()
            .unwrap_or(8000),
    );
    q.segment_length = Some(
        q.segment_length
            .unwrap_or(6)
            .clamp(1, 10),
    );
    q
}

#[get("/audio/{id}/master.m3u8")]
pub async fn master_hls_audio(
    State(state): State<AppState>,
    auth: auth::AuthSession,
    Path(id): Path<Uuid>,
    Query(q): Query<api::HlsVideoQuery>,
) -> Result<impl IntoResponse> {
    master_hls_video(State(state), auth, Path(id), Query(audio_hls_query(q))).await
}

#[get("/audio/{id}/main.m3u8", "/audio/{id}/main/stream.m3u8")]
pub async fn variant_hls_audio(
    State(state): State<AppState>,
    auth: auth::AuthSession,
    Path(id): Path<Uuid>,
    Query(q): Query<api::HlsVideoQuery>,
) -> Result<impl IntoResponse> {
    let mut q = audio_hls_query(q);
    let (_, session_id) = create_hls_session(&state, &auth, id, &q).await?;
    if q.play_session_id
        .is_none()
    {
        // Playlist reloads must address the same transcode. Otherwise a client
        // entering through main.m3u8 starts a new EVENT playlist on every poll.
        let token = urlencoding::encode(
            auth.device
                .access_token
                .expose(),
        );
        let location = format!(
            "/audio/{id}/main.m3u8?PlaySessionId={session_id}&api_key={token}&StartTimeTicks={}",
            q.start_time_ticks
                .unwrap_or(0)
        );
        return Ok(axum::response::Redirect::temporary(&location).into_response());
    }
    q.play_session_id = Some(session_id);
    Ok(variant_hls_video_inner(state, q)
        .await?
        .into_response())
}

#[get("/videos/{id}/master.m3u8")]
pub async fn master_hls_video(
    State(state): State<AppState>,
    auth: auth::AuthSession,
    Path(id): Path<Uuid>,
    Query(mut q): Query<api::HlsVideoQuery>,
) -> Result<impl IntoResponse> {
    debug!("master_hls_video: item_id={}, q={:?}", id, q);
    let (session, _) = create_hls_session(&state, &auth, id, &q).await?;

    // The master is served immediately: holding it until ffmpeg produced a
    // measurable first segment made every start and recovery wait on the
    // slowest part of the pipeline. The measured actual start reaches clients
    // asynchronously through the hls-playback-start endpoint (and through
    // this acknowledgement on later master loads).
    // Acknowledge the session's stored start, not this request's ticks: for a
    // claimed prewarm these are the exact ticks ffmpeg was started with, and
    // once measured they are the keyframe-aligned actual start.
    let acknowledged_ticks = {
        let s = session
            .read()
            .await;
        acknowledged_start_ticks(s.requested_start_ticks, s.actual_start_ticks)
    };

    let session_read = session
        .read()
        .await;
    let mut master_playlist = add_playback_start_acknowledgement(
        add_playback_generation_to_master(
            crate::playback::engine::generate_master_playlist(&session_read),
            q.start_time_ticks,
        ),
        acknowledged_ticks,
    );
    if session_read.video_codec == "none" {
        let token = urlencoding::encode(
            auth.device
                .access_token
                .expose(),
        );
        master_playlist = master_playlist
            .lines()
            .map(|line| {
                if !line.starts_with('#') && line.contains("main.m3u8?") {
                    format!("{line}&api_key={token}")
                } else {
                    line.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
    }
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "application/vnd.apple.mpegurl")
        .header("Cache-Control", "no-cache, no-store")
        .header(
            "X-Remux-Playback-Start-Ticks",
            acknowledged_ticks
                .unwrap_or(0)
                .to_string(),
        )
        .header(
            "X-Remux-Prewarm-Lease-Seconds",
            if q.prewarm
                .unwrap_or(false)
            {
                PREWARM_LEASE_SECS.to_string()
            } else {
                "0".to_string()
            },
        )
        .body(Body::from(master_playlist))
        .unwrap())
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct HlsPlaybackStartQuery {
    #[serde(alias = "playSessionId")]
    pub play_session_id: Option<String>,
}

/// Playback-start acknowledgement for a running HLS session. The master
/// playlist is served without waiting for ffmpeg output, so clients poll this
/// after the manifest loads: for copy+seek sessions it measures the
/// keyframe-aligned actual start from the first produced segment once one
/// exists and reports it; everything else echoes the requested ticks. A null
/// `actualStartTicks` means "not measured yet", never an error.
#[get("/videos/{id}/hls-playback-start")]
pub async fn hls_playback_start(
    State(state): State<AppState>,
    _session: auth::AuthSession,
    Path(_id): Path<Uuid>,
    Query(q): Query<HlsPlaybackStartQuery>,
) -> Result<impl IntoResponse> {
    let Some(play_session_id) = q
        .play_session_id
        .filter(|id| !id.is_empty())
    else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let Some(session) = state
        .ctx
        .sessions
        .get_transcode(&play_session_id)
    else {
        return Ok(StatusCode::NOT_FOUND.into_response());
    };
    let measurement = {
        let s = session
            .read()
            .await;
        if s.requested_start_ticks > 0
            && s.video_codec == "copy"
            && !s.is_live
            && s.actual_start_ticks
                .is_none()
        {
            Some((
                s.requested_start_ticks,
                s.output_dir
                    .clone(),
                s.use_fmp4(),
            ))
        } else {
            None
        }
    };
    if let Some((requested_ticks, dir, use_fmp4)) = measurement {
        // Cheap spot measurement only: the master is no longer gated on this,
        // so a session with no segment yet answers null rather than waiting.
        if let Some(path) = first_segment_path(&dir, use_fmp4) {
            for attempt in 0..3 {
                if let Some(pts_time) = probe_first_track_pts_secs(&path).await {
                    let ticks = requested_ticks
                        + (pts_offset_secs(pts_time) * 10_000_000.0).round() as i64;
                    session
                        .write()
                        .await
                        .actual_start_ticks = Some(ticks);
                    info!(
                        play_session_id = %play_session_id,
                        actual_start_ticks = ticks,
                        "measured keyframe-aligned stream start"
                    );
                    break;
                }
                if attempt < 2 {
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                }
            }
        }
    }
    let (requested_start_ticks, actual_start_ticks) = {
        let s = session
            .read()
            .await;
        (s.requested_start_ticks, s.actual_start_ticks)
    };
    Ok(axum::Json(serde_json::json!({
        "remux": {
            "requestedStartTicks": requested_start_ticks,
            "actualStartTicks": actual_start_ticks,
        }
    }))
    .into_response())
}

/// Safari/iOS live TV endpoint: creates the transcode session and returns the
/// variant playlist directly so the player gets segment URLs without a
/// master→variant redirect.
#[get("/videos/{id}/live.m3u8")]
pub async fn live_hls_video(
    State(state): State<AppState>,
    auth: auth::AuthSession,
    Path(id): Path<Uuid>,
    Query(mut q): Query<api::HlsVideoQuery>,
) -> Result<impl IntoResponse> {
    debug!("live_hls_video: item_id={}, q={:?}", id, q);
    let play_session_id = match create_hls_session(&state, &auth, id, &mut q).await? {
        HlsSessionResult::Transcode(_, play_session_id) => play_session_id,
        HlsSessionResult::Forbidden(detail) => {
            return Err(anyhow::anyhow!("Forbidden").context_forbidden(detail));
        }
    };
    q.play_session_id = Some(play_session_id);
    variant_hls_video_inner(state, q).await
}

/// Variant HLS playlist - alternate URL used by some clients.
#[get("/videos/{id}/main.m3u8")]
pub async fn variant_hls_video_alt(
    State(state): State<AppState>,
    Path(_id): Path<Uuid>,
    Query(q): Query<api::HlsVideoQuery>,
) -> Result<impl IntoResponse> {
    variant_hls_video_inner(state, q).await
}

/// Serves the variant (child) HLS playlist generated by the transcoding engine.
#[get("/videos/{id}/main/stream.m3u8")]
pub async fn variant_hls_video(
    State(state): State<AppState>,
    Path(_id): Path<Uuid>,
    Query(q): Query<api::HlsVideoQuery>,
) -> Result<impl IntoResponse> {
    variant_hls_video_inner(state, q).await
}

/// Returns the audio codec to use for HLS transcoding.
///
/// Live IPTV sources often carry LATM-encoded AAC (see the large comment block
/// inside `create_hls_session`). When the client has negotiated `copy` for a
/// live channel we override it to `aac` so ffmpeg re-encodes to standard ADTS
/// stereo, which MSE-based players (Safari + hls.js) can actually decode.
fn resolve_live_audio_codec(is_live: bool, requested: &str) -> String {
    if is_live && requested == "copy" {
        "aac".to_string()
    } else {
        requested.clone()
    }
}

/// Whether the client takes HEVC in MPEG-TS HLS segments: it lists `hevc` in a
/// TS HLS video profile and in no fMP4 one. jellyfin-web declares that for
/// webOS and Tizen unless the user ticks "Prefer fMP4-HLS" (their native
/// players stall on fMP4 HEVC). Every other client, and one with no stored
/// profile, keeps fMP4, which iOS and the HLS spec require for HEVC.
fn client_wants_hevc_in_ts(profile: &remux_sdks::remux::DeviceProfile) -> bool {
    use remux_sdks::remux::{DlnaProfileType, TranscodingProtocol, VideoContainer};
    let lists_hevc = |is_container: fn(&VideoContainer) -> bool| {
        profile
            .transcoding_profiles
            .iter()
            .filter(|p| {
                matches!(p.type_, Some(DlnaProfileType::Video))
                    && matches!(p.protocol, Some(TranscodingProtocol::Hls))
                    && p.container
                        .as_ref()
                        .is_some_and(is_container)
            })
            .any(|p| {
                p.video_codec
                    .as_deref()
                    .unwrap_or_default()
                    .iter()
                    .any(|c| c.is_hevc())
            })
    };
    lists_hevc(|c| matches!(c, VideoContainer::Ts))
        && !lists_hevc(|c| matches!(c, VideoContainer::Mp4 | VideoContainer::M4v))
}

/// The transcoding profile the client declared for HLS in the segment
/// container the session produces (`ts` or `mp4`), falling back to any HLS
/// profile. A non-HLS profile (e.g. progressive mkv) says nothing about what
/// the segments may carry, so none is used then.
fn hls_transcoding_profile(
    profile: &remux_sdks::remux::DeviceProfile,
    segment_container: SegmentContainer,
) -> Option<&remux_sdks::remux::TranscodingProfile> {
    use remux_sdks::remux::VideoContainer;
    let hls = || {
        profile
            .transcoding_profiles
            .iter()
            .filter(|p| {
                matches!(p.type_, Some(remux_sdks::remux::DlnaProfileType::Video))
                    && matches!(
                        p.protocol,
                        Some(remux_sdks::remux::TranscodingProtocol::Hls)
                    )
            })
    };
    hls()
        .find(|p| match (&p.container, segment_container) {
            (Some(VideoContainer::Ts), SegmentContainer::Ts) => true,
            (
                Some(VideoContainer::Mp4 | VideoContainer::M4v),
                SegmentContainer::Fmp4,
            ) => true,
            _ => false,
        })
        .or_else(|| hls().next())
}

/// Whether the client's transcoding profile lists the source audio codec, so it
/// can be copied into the segments. No list (or an empty one) means the client
/// declared no restriction, and a source without a codec is left alone. A codec
/// that cannot be recognised is not accepted when the client listed codecs.
fn client_accepts_audio(
    source_audio_codec: Option<&str>,
    client_audio_codecs: Option<&[AudioCodec]>,
) -> bool {
    let (Some(codec), Some(accepted)) = (
        source_audio_codec,
        client_audio_codecs.filter(|list| !list.is_empty()),
    ) else {
        return true;
    };
    // Against an explicit allowlist a codec we cannot name is not known to be
    // playable, so it is re-encoded rather than copied.
    codec
        .parse::<AudioCodec>()
        .is_ok_and(|codec| accepted.contains(&codec))
}

/// The `AudioChannels` limit a codec profile puts on `audio_codec`, if any.
fn hls_codec_channel_limit(
    profile: &remux_sdks::remux::DeviceProfile,
    audio_codec: &str,
) -> Option<i64> {
    use remux_sdks::remux::{
        CodecProfileType, ProfileConditionProperty, ProfileConditionType,
    };
    profile
        .codec_profiles
        .iter()
        .filter(|cp| {
            matches!(
                cp.type_,
                Some(CodecProfileType::VideoAudio | CodecProfileType::Audio)
            ) && cp
                .codec
                .as_ref()
                .is_none_or(|codecs| {
                    codecs.is_empty()
                        || codecs
                            .iter()
                            .any(|c| c.eq_ignore_ascii_case(audio_codec))
                })
        })
        .flat_map(|cp| {
            cp.conditions
                .iter()
        })
        .filter(|c| {
            matches!(c.property, Some(ProfileConditionProperty::AudioChannels))
                && matches!(
                    c.condition,
                    Some(
                        ProfileConditionType::LessThanEqual
                            | ProfileConditionType::Equals
                    )
                )
        })
        .filter_map(|c| {
            c.value
                .as_deref()
                .and_then(|v| {
                    v.trim()
                        .parse::<i64>()
                        .ok()
                })
        })
        .filter(|&v| v > 0)
        .min()
}

/// The most channels the client takes for audio the server re-encodes to
/// `audio_codec`: the transcoding profile's `MaxAudioChannels`, narrowed by any
/// `AudioChannels` limit in a codec profile that applies to that output codec.
/// `None` when the client declared no cap.
fn hls_client_max_channels(
    profile: &remux_sdks::remux::DeviceProfile,
    transcoding: Option<&remux_sdks::remux::TranscodingProfile>,
    audio_codec: &str,
) -> Option<i64> {
    let declared = transcoding.and_then(|p| p.max_audio_channels)?;
    Some(
        hls_codec_channel_limit(profile, audio_codec)
            .map_or(declared, |l| l.min(declared)),
    )
}

/// The lower of two optional caps; either alone when only one is declared.
fn min_cap(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The channel count re-encoded audio is capped at: the client's declared cap,
/// never more than 6 (multichannel AAC beyond 5.1, e.g. 6.1 from DTS-HD, fails
/// in browsers), and stereo when the client declared none.
fn hls_channel_cap(client_max_channels: Option<i64>) -> i64 {
    client_max_channels
        .filter(|&c| c > 0)
        .map_or(2, |c| c.min(6))
}

/// Channel count for audio the server re-encodes (`None` when it is copied).
/// Keeps the source layout up to the cap and never upmixes. When the source
/// layout is unknown it is stereo, or the cap if that is lower.
fn hls_audio_channels(
    audio_codec: &CodecTarget,
    source_channels: Option<i64>,
    client_max_channels: Option<i64>,
) -> Option<u32> {
    if audio_codec.is_copy() {
        return None;
    }
    let cap = hls_channel_cap(client_max_channels);
    let channels = source_channels
        .filter(|&c| c > 0)
        .map_or(2, |c| c.min(cap))
        .min(cap);
    Some(channels as u32)
}

/// Stops the session's transcode when `requested` names a different audio track
/// than the one it maps. Returns whether it was stopped.
async fn restart_on_audio_switch(
    sessions: &crate::playback_session::PlaybackSessionManager,
    play_session_id: &str,
    requested: Option<i32>,
) -> bool {
    let Some(existing) = sessions.get_transcode(play_session_id) else {
        return false;
    };
    let (session_audio, mapped_audio) = {
        let session = existing
            .read()
            .await;
        (session.audio_stream_index, session.source_audio_index)
    };
    if !audio_track_changed(session_audio, mapped_audio, requested) {
        return false;
    }
    debug!(
        play_session_id = %play_session_id,
        ?session_audio,
        ?requested,
        "audio track changed — stopping old transcode session and restarting"
    );
    sessions
        .stop_transcode(play_session_id)
        .await;
    true
}

/// Stops the session's transcode when the burned-in subtitle differs from the
/// one it was started with. Returns whether it was stopped.
async fn restart_on_subtitle_change(
    sessions: &crate::playback_session::PlaybackSessionManager,
    play_session_id: &str,
    burn_subtitle: bool,
    requested: Option<i32>,
) -> bool {
    let Some(existing) = sessions.get_transcode(play_session_id) else {
        return false;
    };
    let (session_burn, session_index) = {
        let session = existing
            .read()
            .await;
        (session.burn_subtitle, session.subtitle_stream_index)
    };
    if !burned_subtitle_changed(session_burn, session_index, burn_subtitle, requested) {
        return false;
    }
    debug!(
        play_session_id = %play_session_id,
        ?session_index,
        ?requested,
        "burned-in subtitle changed — stopping old transcode session and restarting"
    );
    sessions
        .stop_transcode(play_session_id)
        .await;
    true
}

/// What a transcode burns in: the track when subtitles are burned, otherwise
/// nothing, whatever index the client happens to name.
fn burned_subtitle_changed(
    session_burn: bool,
    session_index: Option<i32>,
    requested_burn: bool,
    requested_index: Option<i32>,
) -> bool {
    let burned = |burn: bool, index: Option<i32>| burn.then_some(index);
    burned(session_burn, session_index) != burned(requested_burn, requested_index)
}

/// A request for an existing play session names a different audio track than
/// the one the session was started with (the client switched tracks).
/// A session started without a named track maps the source's default one, so
/// naming that track later is not a switch.
fn audio_track_changed(
    session_index: Option<i32>,
    mapped_index: Option<i32>,
    requested: Option<i32>,
) -> bool {
    requested.is_some_and(|r| r >= 0) && session_index.or(mapped_index) != requested
}

fn should_serve_ffmpeg_variant_playlist(
    is_live: bool,
    _use_fmp4: bool,
    _start_time_secs: u32,
) -> bool {
    is_live
}

async fn variant_hls_video_inner(
    state: AppState,
    q: api::HlsVideoQuery,
) -> Result<impl IntoResponse> {
    let play_session_id = q
        .play_session_id
        .context_not_found("PlaySessionId is required")?;

    let Some(session) = state
        .ctx
        .sessions
        .get_transcode(&play_session_id)
    else {
        return Ok(hls_state_response(StatusCode::GONE, "session-gone", None));
    };

    // Keep the session alive.
    state
        .ctx
        .sessions
        .ping(&play_session_id);

    let session_read = session
        .read()
        .await;
    let is_live = session_read.is_live;
    let playlist_path = session_read.variant_playlist_path();
    let session_created_at = session_read.created_at;
    let psid = session_read
        .id
        .clone();

    // FFmpeg is authoritative for every HLS segment boundary. Source keyframes
    // routinely make real segment durations differ from the requested target,
    // so a synthetic playlist can reference segments FFmpeg will never create.
    {
        drop(session_read);
        // For live streams, serve FFmpeg's EVENT playlist directly.
        // For fMP4 VOD, also use ffmpeg's playlist because fMP4 segments snap to
        // keyframe boundaries so actual durations differ from our target.
        // For resumed TS-HLS sessions, ffmpeg's playlist carries the fresh
        // local-zero timeline expected by clients that acknowledged
        // StartTimeTicks. Segment-driven recovery can still preserve a
        // requested local MEDIA-SEQUENCE.
        // Poll until ffmpeg has opened the playlist and written its header.
        let playlist_wait_started_at = std::time::Instant::now();
        let content = wait_for_variant_playlist(
            &session,
            &playlist_path,
            std::time::Duration::from_secs(15),
        )
        .await;

        // FFmpeg has not opened a playlist within the bounded wait.
        // A 200 with an empty body is a terminal parser failure for Media3 and
        // other strict HLS clients; a 503 lets the client's playlist loader
        // back off and retry until the transcode writes its header.
        if content.is_empty() {
            let session_state = session
                .read()
                .await
                .state
                .clone();
            warn!(
                play_session_id = %play_session_id,
                session_age_ms = session_created_at.elapsed().as_millis(),
                playlist_wait_ms = playlist_wait_started_at.elapsed().as_millis(),
                playlist_path = %playlist_path.display(),
                ?session_state,
                "HLS child playlist not ready before startup deadline"
            );
            return Ok(match session_state {
                TranscodeState::Error(_) => {
                    hls_state_response(StatusCode::GONE, "transcode-error", None)
                }
                TranscodeState::Complete => {
                    hls_state_response(StatusCode::GONE, "transcode-ended", None)
                }
                TranscodeState::Starting | TranscodeState::Running => {
                    hls_state_response(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "playlist-not-ready",
                        Some("1"),
                    )
                }
            });
        }

        info!(
            play_session_id = %play_session_id,
            session_age_ms = session_created_at.elapsed().as_millis(),
            playlist_wait_ms = playlist_wait_started_at.elapsed().as_millis(),
            playlist_bytes = content.len(),
            has_first_segment = content.contains("#EXTINF:"),
            "HLS child playlist ready"
        );

        // For non-live VOD sessions: once ffmpeg finishes it appends
        // #EXT-X-ENDLIST and the playlist type stays as EVENT. Upgrade
        // EVENT→VOD so hls.js treats the stream as a completed VOD rather than
        // a live feed; leave live streams untouched.
        let is_complete = !is_live && content.contains("#EXT-X-ENDLIST");

        // Include the acknowledged source offset in every media URL. A managed
        // seek can intentionally reuse its PlaySessionId, but the bytes behind
        // segment_00000 are then a different generation. Segment responses are
        // cacheable for completed playback, so reusing the old URL would let
        // hls.js or the browser replay the previous generation after a seek.
        let generation_suffix = q
            .start_time_ticks
            .filter(|ticks| *ticks > 0)
            .map(|ticks| format!("&StartTimeTicks={ticks}"))
            .unwrap_or_default();

        // Inject ?PlaySessionId=... into segment/map lines so hls_segment_inner can find the session.
        let content = content
            .lines()
            .map(|line| {
                if !line.starts_with('#')
                    && (line.ends_with(".ts") || line.ends_with(".m4s"))
                {
                    format!("{}?PlaySessionId={}{}", line, psid, generation_suffix)
                } else if line.starts_with("#EXT-X-MAP:")
                    && line.contains("\"init.mp4\"")
                {
                    // Inject PlaySessionId into the fMP4 init segment URI.
                    // e.g. #EXT-X-MAP:URI="init.mp4" → #EXT-X-MAP:URI="init.mp4?PlaySessionId=…"
                    line.replace(
                        "\"init.mp4\"",
                        &format!(
                            "\"init.mp4?PlaySessionId={}{}\"",
                            psid, generation_suffix
                        ),
                    )
                } else if is_complete && line == "#EXT-X-PLAYLIST-TYPE:EVENT" {
                    "#EXT-X-PLAYLIST-TYPE:VOD".to_string()
                } else {
                    line.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";

        return Ok(Response::builder()
            .status(StatusCode::OK)
            .header("Content-Type", "application/vnd.apple.mpegurl")
            .header("Cache-Control", "no-cache, no-store")
            .body(Body::from(content))
            .unwrap());
    }
}

#[cfg(test)]
mod local_tests {
    use http::StatusCode;

    use super::{
        add_playback_generation_to_master, add_playback_start_acknowledgement,
        hls_state_response, wait_for_variant_playlist_signals,
    };
    use crate::playback::session::TranscodeState;

    #[test]
    fn master_playlist_acknowledges_applied_start_ticks() {
        let playlist = add_playback_start_acknowledgement(
            "#EXTM3U\n#EXT-X-VERSION:3\n".to_string(),
            Some(1_543_905_219),
        );
        assert!(playlist.contains(
            "#EXT-X-SESSION-DATA:DATA-ID=\"com.remux.playback-start-ticks\",VALUE=\"1543905219\""
        ));
    }

    #[test]
    fn master_playlist_omits_zero_start_acknowledgement() {
        let playlist = "#EXTM3U\n#EXT-X-VERSION:3\n".to_string();
        assert_eq!(
            add_playback_start_acknowledgement(playlist.clone(), Some(0)),
            playlist
        );
    }

    #[test]
    fn master_playlist_versions_child_uri_for_offset_generation() {
        let playlist = add_playback_generation_to_master(
            "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nmain.m3u8?PlaySessionId=session\n"
                .to_string(),
            Some(3_200_000_000),
        );
        assert!(
            playlist
                .contains("main.m3u8?PlaySessionId=session&StartTimeTicks=3200000000")
        );
    }

    #[test]
    fn master_playlist_keeps_initial_child_uri_stable() {
        let playlist =
            "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nmain.m3u8?PlaySessionId=session\n"
                .to_string();
        assert_eq!(
            add_playback_generation_to_master(playlist.clone(), None),
            playlist
        );
    }

    #[test]
    fn live_channel_forces_aac_over_copy() {
        assert_eq!(super::resolve_live_audio_codec(true, "copy"), "aac");
        assert_eq!(super::resolve_live_audio_codec(false, "copy"), "copy");
        assert_eq!(super::resolve_live_audio_codec(true, "aac"), "aac");
        assert_eq!(super::resolve_live_audio_codec(true, "ac3"), "ac3");
    }

    #[test]
    fn hls_state_response_exposes_retry_and_terminal_semantics() {
        let retry = hls_state_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "segment-not-ready",
            Some("1"),
        );
        assert_eq!(retry.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(retry.headers()["Retry-After"], "1");
        assert_eq!(retry.headers()["X-Remux-Hls-State"], "segment-not-ready");

        let gone = hls_state_response(StatusCode::GONE, "session-gone", None);
        assert_eq!(gone.status(), StatusCode::GONE);
        assert_eq!(gone.headers()["X-Remux-Hls-State"], "session-gone");
        assert!(
            !gone
                .headers()
                .contains_key("Retry-After")
        );

        let failed = hls_state_response(StatusCode::GONE, "transcode-error", None);
        assert_eq!(failed.status(), StatusCode::GONE);
        assert_eq!(failed.headers()["X-Remux-Hls-State"], "transcode-error");
    }

    #[tokio::test]
    async fn variant_playlist_wait_stops_when_transcode_fails() {
        let (_output_tx, output_rx) = tokio::sync::watch::channel(0_u64);
        let (state_tx, state_rx) =
            tokio::sync::watch::channel(TranscodeState::Starting);
        let missing = std::env::temp_dir().join(format!(
            "remux-missing-playlist-{}.m3u8",
            uuid::Uuid::new_v4()
        ));
        let started = std::time::Instant::now();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            let _ = state_tx
                .send(TranscodeState::Error("upstream returned 429".to_string()));
        });

        let playlist = wait_for_variant_playlist_signals(
            output_rx,
            state_rx,
            &missing,
            std::time::Duration::from_secs(5),
        )
        .await;

        assert!(playlist.is_empty());
        assert!(
            started.elapsed() < std::time::Duration::from_millis(500),
            "terminal state should bypass the startup deadline"
        );
    }

    #[test]
    fn session_claim_requires_exact_tick_match() {
        // Exact match: claim allowed, prewarm or not — playlist retries are
        // idempotent and must never restart the transcode.
        assert!(super::can_claim_hls_session(
            1_000_000_000,
            Some(2),
            Some(1_000_000_000),
            Some(2)
        ));
        // A sub-second difference must NOT claim — ffmpeg was started with
        // different ticks than the acknowledgement would report; this is a
        // genuine seek and restarts the session.
        assert!(!super::can_claim_hls_session(
            1_000_000_000,
            Some(2),
            Some(1_000_000_001),
            Some(2)
        ));
        assert!(!super::can_claim_hls_session(
            1_000_400_000,
            None,
            Some(1_000_900_000),
            None
        ));
        // No seek in the request: claim only matches a from-start session.
        assert!(super::can_claim_hls_session(0, None, None, None));
        assert!(!super::can_claim_hls_session(
            1_000_000_000,
            None,
            None,
            None
        ));
        // A different explicit audio index is a genuine track change, never a
        // claim: the running ffmpeg keeps the old track mapped otherwise.
        assert!(!super::can_claim_hls_session(
            1_000_000_000,
            Some(1),
            Some(1_000_000_000),
            Some(2)
        ));
        assert!(super::can_claim_hls_session(
            1_000_000_000,
            Some(2),
            Some(1_000_000_000),
            Some(2)
        ));
        // No opinion on either side never blocks a claim.
        assert!(super::can_claim_hls_session(
            1_000_000_000,
            None,
            Some(1_000_000_000),
            Some(2)
        ));
        assert!(super::can_claim_hls_session(
            1_000_000_000,
            Some(1),
            Some(1_000_000_000),
            None
        ));
    }

    #[test]
    fn acknowledged_start_prefers_measured_actual() {
        // From-start session: nothing to acknowledge.
        assert_eq!(super::acknowledged_start_ticks(0, None), None);
        // Unmeasured seek: fall back to the exact requested ticks.
        assert_eq!(
            super::acknowledged_start_ticks(1_000_000_000, None),
            Some(1_000_000_000)
        );
        // Measured keyframe-aligned start wins over the requested ticks.
        assert_eq!(
            super::acknowledged_start_ticks(1_000_000_000, Some(985_000_000)),
            Some(985_000_000)
        );
    }

    #[test]
    fn pts_offset_unwraps_negative_mpegts_timestamps() {
        // Plain negative PTS (keyframe before the request): used as-is.
        assert_eq!(super::pts_offset_secs(-1.5), -1.5);
        // A keyframe exactly at the requested time measures zero.
        assert_eq!(super::pts_offset_secs(0.0), 0.0);
        // Positive PTS (keyframe after the request, seen on live Matroska):
        // signed and used as-is.
        assert_eq!(super::pts_offset_secs(1.483), 1.483);
        assert_eq!(super::pts_offset_secs(0.04), 0.04);
        // TS-wrapped negative PTS: -1.5s stored modulo 2^33/90000.
        let wrapped = super::MPEGTS_WRAP_SECS - 1.5;
        let offset = super::pts_offset_secs(wrapped);
        assert!((offset - -1.5).abs() < 1e-6, "offset: {offset}");
        // Implausible magnitudes are demuxer noise and clamp to zero.
        assert_eq!(super::pts_offset_secs(121.0), 0.0);
        assert_eq!(super::pts_offset_secs(-121.0), 0.0);
    }

    #[test]
    fn ffprobe_first_track_pts_takes_earliest_of_audio_and_video() {
        assert_eq!(
            super::parse_ffprobe_first_track_pts("video,1.483000,\naudio,3.540667,\n"),
            Some(1.483)
        );
        assert_eq!(
            super::parse_ffprobe_first_track_pts("audio,0.000000,\nvideo,1.483000,\n"),
            Some(0.0)
        );
        assert_eq!(
            super::parse_ffprobe_first_track_pts("video,95443.7,\n"),
            Some(95443.7)
        );
        assert_eq!(super::parse_ffprobe_first_track_pts(""), None);
        assert_eq!(super::parse_ffprobe_first_track_pts("N/A\n"), None);
    }

    #[test]
    fn first_segment_picks_lowest_index_of_expected_format() {
        let dir = std::env::temp_dir()
            .join(format!("remux-hls-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        for name in ["segment_00007.ts", "segment_00003.ts", "segment_00012.m4s"] {
            std::fs::write(dir.join(name), b"x").unwrap();
        }
        // TS session: lowest .ts wins; .m4s is a foreign format and ignored.
        let found = super::first_segment_path(&dir, false).unwrap();
        assert!(found.ends_with("segment_00003.ts"));
        // fMP4 session sees only the .m4s file.
        let found = super::first_segment_path(&dir, true).unwrap();
        assert!(found.ends_with("segment_00012.m4s"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}

/// Serves individual HLS segment files.
/// The full filename is retained so fMP4 remains fMP4 during disk recovery.
#[get("/videos/{id}/main/{segment_file}", "/audio/{id}/main/{segment_file}")]
pub async fn hls_segment(
    State(state): State<AppState>,
    Path((_id, segment_file)): Path<(Uuid, String)>,
    Query(q): Query<api::HlsVideoQuery>,
    headers: axum::http::HeaderMap,
) -> Result<impl IntoResponse> {
    hls_segment_inner(state, segment_file, q).await
}

/// Segment route at the same level as main.m3u8 — browsers resolve bare
/// segment filenames relative to the variant playlist URL.
#[get("/videos/{id}/{segment_file}", "/audio/{id}/{segment_file}")]
pub async fn hls_segment_flat(
    State(state): State<AppState>,
    Path((_id, segment_file)): Path<(Uuid, String)>,
    Query(q): Query<api::HlsVideoQuery>,
    headers: axum::http::HeaderMap,
) -> Result<impl IntoResponse> {
    hls_segment_inner(state, segment_file, q).await
}

/// Jellyfin-compatible HLS segment route: /Videos/{id}/hls1/{playlistId}/{segmentFile}
#[get(
    "/videos/{id}/hls1/{playlist_id}/{segment_file}",
    "/audio/{id}/hls1/{playlist_id}/{segment_file}"
)]
pub async fn hls1_segment(
    State(state): State<AppState>,
    Path((_id, _playlist_id, segment_file)): Path<(Uuid, String, String)>,
    Query(q): Query<api::HlsVideoQuery>,
    headers: axum::http::HeaderMap,
) -> Result<impl IntoResponse> {
    hls_segment_inner(state, segment_file, q).await
}

fn hls_state_response(
    status: StatusCode,
    state: &'static str,
    retry_after: Option<&'static str>,
) -> Response<Body> {
    let mut response = Response::builder()
        .status(status)
        .header("Cache-Control", "no-store")
        .header("X-Remux-Hls-State", state);
    if let Some(retry_after) = retry_after {
        response = response.header("Retry-After", retry_after);
    }
    response
        .body(Body::empty())
        .unwrap()
}

/// Find the highest segment index currently on disk in `dir`.
async fn get_current_transcoding_index(dir: &std::path::Path) -> Option<u32> {
    let mut entries = tokio::fs::read_dir(dir)
        .await
        .ok()?;
    let mut max_idx: Option<u32> = None;
    while let Ok(Some(entry)) = entries
        .next_entry()
        .await
    {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        // Accept both MPEG-TS (.ts) and fMP4 (.m4s) segment files.
        if let Some(idx_str) = name
            .strip_suffix(".ts")
            .or_else(|| name.strip_suffix(".m4s"))
            .and_then(|s| {
                s.rsplit('_')
                    .next()
            })
        {
            if let Ok(idx) = idx_str.parse::<u32>() {
                max_idx = Some(max_idx.map_or(idx, |m: u32| m.max(idx)));
            }
        }
    }
    max_idx
}

async fn hls_segment_inner(
    state: AppState,
    segment_file: String,
    q: api::HlsVideoQuery,
    if_none_match: Option<String>,
) -> Result<impl IntoResponse> {
    let play_session_id = path_session_id
        .or_else(|| {
            q.play_session_id
                .clone()
        })
        .context_not_found("PlaySessionId is required")?;
    trace!(
        segment_file = %segment_file,
        play_session_id = %play_session_id,
        runtime_ticks = ?q.runtime_ticks,
        "HLS segment request"
    );

    let session = state
        .ctx
        .sessions
        .get_transcode(&play_session_id);

    if segment_file == "init.mp4" {
        let init_path = match &session {
            Some(s) => s
                .read()
                .await
                .init_segment_path(),
            None => state
                .ctx
                .sessions
                .hls_file_path(&play_session_id, "init.mp4"),
        };
        // Wait briefly for ffmpeg to write the init segment.
        if let Some(active) = session.as_ref() {
            wait_for_transcode_path(
                active,
                &init_path,
                std::time::Duration::from_secs(10),
            )
            .await;
        }
        if !init_path.exists() {
            return Ok(match &session {
                Some(session)
                    if matches!(
                        session
                            .read()
                            .await
                            .state,
                        TranscodeState::Complete | TranscodeState::Error(_)
                    ) =>
                {
                    hls_state_response(StatusCode::GONE, "transcode-ended", None)
                }
                Some(_) => hls_state_response(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "init-segment-not-ready",
                    Some("1"),
                ),
                None => hls_state_response(StatusCode::GONE, "session-gone", None),
            });
        }
        state
            .ctx
            .sessions
            .ping(&play_session_id);
        let file = tokio::fs::File::open(&init_path).await?;
        let stream = ReaderStream::new(file);
        return Ok(Response::builder()
            .status(StatusCode::OK)
            .header("Content-Type", "video/mp4")
            .header("Cache-Control", "public, max-age=86400")
            .body(Body::from_stream(stream))
            .unwrap());
    }

    let Some(segment) = HlsSegmentFile::parse(&segment_file) else {
        return Ok(hls_state_response(
            StatusCode::NOT_FOUND,
            "unknown-segment",
            None,
        ));
    };

    // Derive the segment path — either from the live session or from the base
    // dir directly (handles server restart where session is gone but files remain).
    let segment_path = match &session {
        Some(s) => {
            let s = s
                .read()
                .await;
            let expected_format = if s.use_fmp4() {
                HlsSegmentFormat::FragmentedMp4
            } else {
                HlsSegmentFormat::MpegTs
            };
            if segment.format() != expected_format {
                return Ok(hls_state_response(
                    StatusCode::NOT_FOUND,
                    "segment-format-mismatch",
                    None,
                ));
            }
            segment.path_in(&s.output_dir)
        }
        None => state
            .ctx
            .sessions
            .hls_file_path(&play_session_id, segment.filename()),
    };

    let requested_idx = segment.index();

    if let Some(ref session) = session {
        // Update playback position for the buffer monitor.
        use std::sync::atomic::Ordering;
        let s = session
            .read()
            .await;
        let prev = s
            .last_segment_index
            .load(Ordering::Relaxed);
        if requested_idx > prev {
            s.last_segment_index
                .store(requested_idx, Ordering::Relaxed);
        }
    }

    // If the segment doesn't exist and we have a live session, check whether
    // FFmpeg needs to be restarted at a different position (like Jellyfin does).
    if !segment_path.exists() {
        if let Some(session) = &session {
            let s = session
                .read()
                .await;
            let output_dir = s
                .output_dir
                .clone();
            let segment_length = s.segment_length;
            let current_idx = get_current_transcoding_index(&output_dir).await;
            let segment_gap_threshold = 24 / segment_length;

            // A live segment older than the newest has left the sliding
            // window: restarting ffmpeg cannot bring it back (a live source
            // has no past) and would wipe what is still kept.
            if s.is_live && current_idx.is_some_and(|cur| requested_idx < cur) {
                drop(s);
                return Err(anyhow::anyhow!("segment expired")
                    .context_not_found("segment is no longer available"));
            }

            let needs_restart = match current_idx {
                None => {
                    // No segments on disk yet. If FFmpeg is still running
                    // (Starting/Running), just fall through to the wait loop —
                    // killing it here causes an infinite restart cycle.
                    matches!(
                        s.state,
                        TranscodeState::Error(_) | TranscodeState::Complete
                    )
                }
                Some(cur) if !s.is_live && requested_idx < cur => true, // seeking backward
                Some(cur)
                    if !s.is_live
                        && requested_idx.saturating_sub(cur)
                            > segment_gap_threshold =>
                {
                    true
                } // too far ahead
                _ => false, // within range — just wait for FFmpeg
            };

            if needs_restart {
                // Guard against concurrent restart: only proceed if FFmpeg
                // is actually running (kill_tx is Some). If another request
                // already killed it and started a new one, just wait.
                let has_running_ffmpeg = s
                    .kill_tx
                    .is_some();
                if !has_running_ffmpeg {
                    drop(s);
                    // Another request already restarted — fall through to wait loop.
                } else {
                    debug!(
                        requested_idx,
                        ?current_idx,
                        segment_gap_threshold,
                        "Segment-driven transcode restart"
                    );

                    // Gather params we need before dropping the read lock.
                    let input_url = s
                        .input_url
                        .clone();
                    let input_is_hls = s.input_is_hls;
                    let video_codec = s
                        .video_codec
                        .clone();
                    let audio_codec = s
                        .audio_codec
                        .clone();
                    let audio_stream_index = s.audio_stream_index;
                    let audio_channels = s.audio_channels;
                    let subtitle_stream_index = s.subtitle_stream_index;
                    let burn_subtitle = s.burn_subtitle;
                    let session_start_secs = s.start_time_secs;
                    drop(s);

                    // Kill running FFmpeg and clean up stale segments (params
                    // like bitrate/codec may change, so old segments are invalid).
                    {
                        let (kill_tx, wait_done) = {
                            let mut s = session
                                .write()
                                .await;
                            (
                                s.kill_tx
                                    .take(),
                                s.wait_done
                                    .clone(),
                            )
                        };
                        if let Some(kill_tx) = kill_tx {
                            let notification = wait_done.notified();
                            let _ = kill_tx.send(());
                            notification.await;
                        }
                    }
                    let _ = tokio::fs::remove_dir_all(&output_dir).await;
                    let _ = tokio::fs::create_dir_all(&output_dir).await;

                    // Calculate the seek position from the runtimeTicks query param
                    // (cumulative ticks to start of this segment) provided by our
                    // server-generated VOD playlist. Fall back to segment_index * segment_length.
                    let start_time_ticks = q
                        .runtime_ticks
                        .unwrap_or_else(|| {
                            (session_start_secs as i64
                                + requested_idx as i64 * segment_length as i64)
                                .to_ticks(TickUnit::Seconds)
                                .unwrap_or(0)
                        });

                    let encoding_opts = crate::db::Settings::get_encoding_config(
                        &state
                            .ctx
                            .db,
                    )
                    .await
                    .unwrap_or_default();
                    let params = crate::playback::engine::TranscodeParams {
                        audio_sample_rate: session
                            .read()
                            .await
                            .audio_sample_rate,
                        input_url,
                        input_is_hls,
                        output_dir: output_dir.clone(),
                        video_codec,
                        audio_codec,
                        segment_length,
                        start_time_ticks: Some(start_time_ticks),
                        hls_start_number: requested_idx,
                        first_segment_length_secs: state
                            .ctx
                            .config
                            .hls_first_segment_secs,
                        max_width: q
                            .max_width
                            .map(|v| v as u32),
                        max_height: q
                            .max_height
                            .map(|v| v as u32),
                        video_bitrate,
                        audio_bitrate: q
                            .audio_bit_rate
                            .map(|v| v as u32),
                        audio_channels,
                        audio_stream_index,
                        subtitle_stream_index,
                        burn_subtitle,
                        subtitle_width: None,
                        subtitle_height: None,
                        encoding_preset: encoding_opts.encoding_preset,
                        source_video_codec: session
                            .read()
                            .await
                            .source_video_codec
                            .clone(),
                        source_audio_codec: session
                            .read()
                            .await
                            .source_audio_codec
                            .clone(),
                        trusted_probe_data: true,
                        source_frame_rate: session
                            .read()
                            .await
                            .source_frame_rate,
                        hardware_acceleration_type: encoding_opts
                            .hardware_acceleration_type
                            .unwrap_or_default(),
                        vaapi_device: encoding_opts
                            .vaapi_device
                            .unwrap_or_else(|| "/dev/dri/renderD128".to_string()),
                        vaapi_driver: encoding_opts
                            .vaapi_driver
                            .unwrap_or_default(),
                        source_video_range_type: session
                            .read()
                            .await
                            .source_video_range_type,
                        enable_tonemapping: encoding_opts
                            .enable_tonemapping
                            .unwrap_or(false),
                        enable_vpp_tonemapping: encoding_opts
                            .enable_vpp_tonemapping
                            .unwrap_or(false),
                        tonemapping_algorithm: encoding_opts
                            .tonemapping_algorithm
                            .unwrap_or_else(|| "hable".to_string()),
                        tonemapping_desat: encoding_opts
                            .tonemapping_desat
                            .unwrap_or(0.0),
                        tonemapping_peak: encoding_opts
                            .tonemapping_peak
                            .unwrap_or(0.0),
                        allow_hevc_encoding: encoding_opts
                            .allow_hevc_encoding
                            .unwrap_or(false),
                        allow_av1_encoding: encoding_opts
                            .allow_av1_encoding
                            .unwrap_or(false),
                        h264_crf: encoding_opts
                            .h264_crf
                            .unwrap_or(23),
                        is_live: false,
                        normalize_audio_loudness: encoding_opts
                            .normalize_audio_loudness
                            .unwrap_or(false),
                    };

                    // Reinitialise the session's state for the new transcode run.
                    {
                        let mut s = session
                            .write()
                            .await;
                        s.state = TranscodeState::Starting;
                        let _ = s
                            .state_tx
                            .send(TranscodeState::Starting);
                        s.start_time_secs = (start_time_ticks / 10_000_000) as u32;
                        s.requested_start_ticks = start_time_ticks;
                        // The new generation performs a fresh input seek; any
                        // previously measured keyframe-aligned start is stale.
                        s.actual_start_ticks = None;
                        s.playback_offset_secs
                            .store(0, std::sync::atomic::Ordering::Relaxed);
                    }

                    let session_clone = session.clone();
                    tokio::spawn(async move {
                        if let Err(e) = crate::playback::engine::start_transcode(
                            session_clone,
                            params,
                        )
                        .await
                        {
                            error!("Transcode restart failed: {:#}", e);
                        }
                    });
                } // else: has_running_ffmpeg
            } // needs_restart
        }
    }

    // Stay below the client's fragment timeout. If the transcode is alive but
    // late, return a retryable 503 instead of a terminal-looking 404.
    // If there's no live session (e.g. after server restart), only serve from disk.
    if let Some(active) = session.as_ref() {
        wait_for_transcode_path(
            active,
            &segment_path,
            std::time::Duration::from_secs(12),
        )
        .await;
    }

    if !segment_path.exists() {
        if session.is_none() {
            return Ok(hls_state_response(StatusCode::GONE, "session-gone", None));
        }
        if let Some(session) = &session {
            if matches!(
                session
                    .read()
                    .await
                    .state,
                TranscodeState::Complete | TranscodeState::Error(_)
            ) {
                return Ok(hls_state_response(
                    StatusCode::GONE,
                    "transcode-ended",
                    None,
                ));
            }
        }
        return Ok(hls_state_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "segment-not-ready",
            Some("1"),
        ));
    }

    // Keep the session alive — the segment request counts as activity.
    state
        .ctx
        .sessions
        .ping(&play_session_id);

    let file = tokio::fs::File::open(&segment_path).await?;
    let length = file
        .metadata()
        .await?
        .len();
    let stream = ReaderStream::new(file);
    let body = Body::from_stream(stream);

    // Completed fragments have a known length. Preserve this byte contract
    // for clients and body-delivery telemetry.
    // fMP4 segments (.m4s) use video/mp4; MPEG-TS segments use video/mp2t.
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(http::header::CONTENT_LENGTH, length)
        .header(
            "Content-Type",
            segment
                .format()
                .content_type(),
        )
        .header("Cache-Control", "public, max-age=86400")
        .body(body)
        .unwrap())
}

#[cfg(test)]
mod tests {
    #[test]
    fn ts_incompatible_audio_copy_resolves_to_aac() {
        for codec in ["truehd", "flac", "pcm_s16le"] {
            assert_eq!(
                super::resolve_hls_audio_codec(
                    false,
                    None,
                    Some(codec),
                    Ts,
                    &"copy".into(),
                    None,
                    false
                ),
                CodecTarget::from("aac")
            );
        }
    }

    #[test]
    fn fmp4_segments_copy_flac_but_not_truehd_or_pcm() {
        assert_eq!(
            super::resolve_hls_audio_codec(
                false,
                None,
                Some("flac"),
                Fmp4,
                &"copy".into(),
                None,
                false
            ),
            CodecTarget::from("copy")
        );
        for codec in ["truehd", "pcm_s16le"] {
            assert_eq!(
                super::resolve_hls_audio_codec(
                    false,
                    None,
                    Some(codec),
                    Fmp4,
                    &"copy".into(),
                    None,
                    false
                ),
                CodecTarget::from("aac")
            );
        }
    }

    #[test]
    fn live_channel_forces_aac_over_copy() {
        assert_eq!(super::resolve_live_audio_codec(true, "copy"), "aac");
        assert_eq!(super::resolve_live_audio_codec(false, "copy"), "copy");
        assert_eq!(super::resolve_live_audio_codec(true, "aac"), "aac");
        assert_eq!(super::resolve_live_audio_codec(true, "ac3"), "ac3");
    }

    #[test]
    fn resumed_ts_hls_uses_ffmpeg_variant_playlist() {
        assert!(!super::should_serve_ffmpeg_variant_playlist(
            false, false, 0
        ));
        assert!(!super::should_serve_ffmpeg_variant_playlist(
            false, false, 1
        ));
        // fMP4 now also uses synthetic VOD playlist — full seek bar from the start.
        assert!(!super::should_serve_ffmpeg_variant_playlist(false, true, 0));
        assert!(super::should_serve_ffmpeg_variant_playlist(true, false, 0));
    }

    /// After a probe fallback the client may still name the stream whose
    /// probe failed. The HLS session must follow PlaybackInfo's selection
    /// like the static stream endpoint does, or it runs on a stream with no
    /// probe data and advertises the wrong codec (avc1 + TS for HEVC).
    #[tokio::test]
    async fn hls_session_follows_playback_info_selection() {
        use http::header::HeaderValue;

        use crate::integration_test::{
            auth_header_with_token, authenticated_server, seed_probe_fallback,
        };

        let (server, guard, token) = authenticated_server().await;
        let ctx = &guard.0;
        let fixture = seed_probe_fallback(ctx, &token, "hls-selection", "hevc").await;
        let (owner, rejected) = (&fixture.owner, &fixture.rejected);

        let response = server
            .get(&format!(
                "/videos/{}/master.m3u8?MediaSourceId={}&PlaySessionId=hls-selection",
                owner.id, rejected.id
            ))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth_header_with_token(&token)).unwrap(),
            )
            .await;
        response.assert_status_ok();
        let playlist = response.text();
        assert!(playlist.contains("hvc1."), "{playlist}");
        assert!(!playlist.contains("avc1"), "{playlist}");

        let session = ctx
            .sessions
            .get_transcode("hls-selection")
            .expect("HLS session");
        let session = session
            .read()
            .await;
        assert_eq!(
            session.input_url,
            fixture
                .fallback_path
                .to_string_lossy()
        );
        assert_eq!(
            session
                .source_video_codec
                .as_deref(),
            Some("hevc")
        );
        drop(session);
        ctx.sessions
            .stop_transcode("hls-selection")
            .await;
    }

    /// An episode whose metadata runtime ran past its file listed segments
    /// ffmpeg never wrote, and playback stalled short of the end. A probe far
    /// off the runtime (RemuxDB's record of another file) must not cut it short.
    #[tokio::test]
    async fn the_playlist_covers_exactly_the_probed_file() {
        use http::header::HeaderValue;

        use crate::integration_test::{
            auth_header_with_token, authenticated_server, insert_test_source,
        };

        let (server, guard, token) = authenticated_server().await;
        let ctx = &guard.0;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();
        // The test source probes at 10 s.
        for (psid, runtime, expected_secs) in
            [("longer", 12, 10), ("another-file", 40, 40)]
        {
            let mut source = insert_test_source(ctx).await;
            source.runtime = Some(runtime);
            source
                .save(&ctx.db)
                .await
                .unwrap();
            server
                .get(&format!(
                    "/videos/{}/master.m3u8?PlaySessionId={}",
                    source.id, psid
                ))
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .await
                .assert_status_ok();
            let session = ctx
                .sessions
                .get_transcode(psid)
                .expect("HLS session");
            assert_eq!(
                session
                    .read()
                    .await
                    .runtime_ticks,
                expected_secs * 10_000_000,
                "{psid}"
            );
        }
        ctx.sessions
            .stop_all()
            .await;
    }

    use remux_sdks::remux::AudioCodec;

    #[test]
    fn copied_audio_the_client_does_not_list_is_reencoded() {
        let accepted = [AudioCodec::Aac, AudioCodec::Mp3, AudioCodec::Ac3];
        // DTS is not in the client's HLS profile: re-encode it.
        assert_eq!(
            super::resolve_hls_audio_codec(
                false,
                None,
                Some("dts"),
                Ts,
                &"copy".into(),
                Some(&accepted),
                false
            ),
            CodecTarget::from("aac")
        );
        // AC3 is listed: still copied.
        assert_eq!(
            super::resolve_hls_audio_codec(
                false,
                None,
                Some("ac3"),
                Ts,
                &"copy".into(),
                Some(&accepted),
                false
            ),
            CodecTarget::from("copy")
        );
        // No declared restriction (no profile, or an empty list), or no known
        // source codec: unchanged.
        for accepted in [None, Some(&[][..])] {
            assert_eq!(
                super::resolve_hls_audio_codec(
                    false,
                    None,
                    Some("dts"),
                    Ts,
                    &"copy".into(),
                    accepted,
                    false
                ),
                CodecTarget::from("copy")
            );
        }
        assert_eq!(
            super::resolve_hls_audio_codec(
                false,
                None,
                None,
                Ts,
                &"copy".into(),
                Some(&accepted),
                false
            ),
            CodecTarget::from("copy")
        );
        // A codec the client doesn't list is re-encoded, even an unusual one.
        assert_eq!(
            super::resolve_hls_audio_codec(
                false,
                None,
                Some("wmapro"),
                Ts,
                &"copy".into(),
                Some(&accepted),
                false
            ),
            CodecTarget::from("aac")
        );
        // An explicit transcode request is never turned back into a copy.
        assert_eq!(
            super::resolve_hls_audio_codec(
                false,
                None,
                Some("dts"),
                Ts,
                &"aac".into(),
                Some(&accepted),
                false
            ),
            CodecTarget::from("aac")
        );
    }

    #[test]
    fn webos_style_profiles_get_hevc_in_ts_and_fmp4_profiles_do_not() {
        let profile =
            |containers: &[(&str, &str)]| -> remux_sdks::remux::DeviceProfile {
                serde_json::from_value(serde_json::json!({
                "TranscodingProfiles": containers.iter().map(|(c, v)| serde_json::json!({
                    "Type": "Video", "Protocol": "hls", "Container": c, "VideoCodec": v,
                })).collect::<Vec<_>>()
            }))
            .unwrap()
            };
        // webOS/Tizen default: TS lists hevc, no fMP4 profile.
        assert!(super::client_wants_hevc_in_ts(&profile(&[(
            "ts",
            "h264,hevc"
        )])));
        // The user ticked "Prefer fMP4-HLS": both are declared.
        assert!(!super::client_wants_hevc_in_ts(&profile(&[
            ("mp4", "av1,hevc,h264"),
            ("ts", "h264,hevc"),
        ])));
        // Safari/Chrome: fMP4 with hevc, TS without it.
        assert!(!super::client_wants_hevc_in_ts(&profile(&[
            ("mp4", "av1,hevc,h264"),
            ("ts", "h264"),
        ])));
        // TS without hevc, or no HLS profile at all, keeps the fMP4 default.
        assert!(!super::client_wants_hevc_in_ts(&profile(&[("ts", "h264")])));
        assert!(!super::client_wants_hevc_in_ts(&Default::default()));
    }

    #[test]
    fn a_non_hls_profile_does_not_move_hevc_to_ts() {
        let profile: remux_sdks::remux::DeviceProfile =
            serde_json::from_value(serde_json::json!({
                "TranscodingProfiles": [{
                    "Type": "Video", "Protocol": "http", "Container": "ts",
                    "VideoCodec": "hevc",
                }]
            }))
            .unwrap();
        assert!(!super::client_wants_hevc_in_ts(&profile));
    }

    #[test]
    fn hls_profile_prefers_the_hls_transcoding_profile() {
        use remux_sdks::remux::{
            DeviceProfile, DlnaProfileType, TranscodingProfile, TranscodingProtocol,
        };
        let profile = |protocol, codecs: Vec<AudioCodec>| TranscodingProfile {
            type_: Some(DlnaProfileType::Video),
            protocol: Some(protocol),
            audio_codec: Some(codecs),
            ..Default::default()
        };
        let device = DeviceProfile {
            transcoding_profiles: vec![
                profile(TranscodingProtocol::Http, vec![AudioCodec::Dts]),
                profile(TranscodingProtocol::Hls, vec![AudioCodec::Aac]),
            ],
            ..Default::default()
        };
        assert_eq!(
            super::hls_transcoding_profile(&device, super::SegmentContainer::Ts)
                .and_then(|p| p
                    .audio_codec
                    .clone()),
            Some(vec![AudioCodec::Aac])
        );
    }

    #[test]
    fn transcoding_profile_reads_the_string_channel_cap() {
        let profile: remux_sdks::remux::DeviceProfile =
            serde_json::from_value(serde_json::json!({
                "TranscodingProfiles": [{
                    "Type": "Video",
                    "Protocol": "hls",
                    "Container": "ts",
                    "AudioCodec": "aac,ac3",
                    "MaxAudioChannels": "6"
                }]
            }))
            .unwrap();
        let hls = super::hls_transcoding_profile(&profile, super::SegmentContainer::Ts)
            .unwrap();
        assert_eq!(hls.max_audio_channels, Some(6));
        assert_eq!(
            hls.audio_codec,
            Some(vec![AudioCodec::Aac, AudioCodec::Ac3])
        );
    }

    fn profile_with_codec_limit() -> remux_sdks::remux::DeviceProfile {
        serde_json::from_value(serde_json::json!({
            "TranscodingProfiles": [
                {"Type": "Video", "Protocol": "hls", "Container": "mp4",
                 "AudioCodec": "aac", "MaxAudioChannels": "6"},
                {"Type": "Video", "Protocol": "hls", "Container": "ts",
                 "AudioCodec": "aac,mp3", "MaxAudioChannels": "6"}
            ],
            "CodecProfiles": [{
                "Type": "VideoAudio",
                "Codec": "aac",
                "Conditions": [{
                    "Condition": "LessThanEqual",
                    "Property": "AudioChannels",
                    "Value": "2",
                    "IsRequired": false
                }]
            }]
        }))
        .unwrap()
    }

    #[test]
    fn hls_profile_matches_the_segment_container() {
        let profile = profile_with_codec_limit();
        let ts = super::hls_transcoding_profile(&profile, super::SegmentContainer::Ts)
            .unwrap();
        assert_eq!(ts.audio_codec, Some(vec![AudioCodec::Aac, AudioCodec::Mp3]));
        let mp4 =
            super::hls_transcoding_profile(&profile, super::SegmentContainer::Fmp4)
                .unwrap();
        assert_eq!(mp4.audio_codec, Some(vec![AudioCodec::Aac]));
    }

    #[test]
    fn output_codec_channel_limits_narrow_the_profile_cap() {
        let profile = profile_with_codec_limit();
        let tp = super::hls_transcoding_profile(&profile, super::SegmentContainer::Ts);
        assert_eq!(super::hls_client_max_channels(&profile, tp, "aac"), Some(2));
        // The limit is for AAC only.
        assert_eq!(super::hls_client_max_channels(&profile, tp, "ac3"), Some(6));
        let none = super::hls_client_max_channels(&profile, None, "aac");
        assert_eq!(none, None);
    }

    #[test]
    fn an_unrecognised_source_codec_is_not_copied_to_a_client_with_an_allowlist() {
        let accepted = [AudioCodec::Aac];
        assert!(!super::client_accepts_audio(
            Some("mystery"),
            Some(&accepted)
        ));
        assert!(super::client_accepts_audio(Some("mystery"), None));
        assert!(super::client_accepts_audio(None, Some(&accepted)));
    }

    fn transcode_for_test(
        dir: &std::path::Path,
        audio_index: Option<i32>,
    ) -> std::sync::Arc<tokio::sync::RwLock<crate::playback::session::TranscodeSession>>
    {
        crate::playback::session::TranscodeSession::new(
            "ps".into(),
            uuid::Uuid::nil(),
            uuid::Uuid::nil(),
            uuid::Uuid::nil(),
            "http://example.invalid/video".into(),
            dir.to_path_buf(),
            "copy".into(),
            "aac".into(),
            audio_index,
            None,
            false,
            6,
            Default::default(),
            0,
            false,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        )
    }

    #[tokio::test]
    async fn concurrent_audio_switches_restart_the_session_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = std::env::temp_dir()
            .join(format!("remux-hls-switch-{}", std::process::id()));
        let sessions = std::sync::Arc::new(
            crate::playback_session::PlaybackSessionManager::new(&dir),
        );
        let locks = std::sync::Arc::new(crate::keyed_lock::KeyedLock::<String>::new());
        sessions
            .attach_transcode(
                "ps",
                "device",
                transcode_for_test(&dir.join("old"), Some(1)),
            )
            .await;
        let created = std::sync::Arc::new(AtomicUsize::new(0));

        // Every request takes the create lock, restarts on a switch and builds
        // a session only when none is left, as `create_hls_session` does.
        let request = |new_dir: std::path::PathBuf| {
            let (sessions, locks, created) =
                (sessions.clone(), locks.clone(), created.clone());
            tokio::spawn(async move {
                let _guard = locks
                    .lock("ps".to_string())
                    .await;
                super::restart_on_audio_switch(&sessions, "ps", Some(2)).await;
                if sessions
                    .get_transcode("ps")
                    .is_none()
                {
                    created.fetch_add(1, Ordering::SeqCst);
                    tokio::task::yield_now().await;
                    sessions
                        .attach_transcode(
                            "ps",
                            "device",
                            transcode_for_test(&new_dir, Some(2)),
                        )
                        .await;
                }
            })
        };
        let all = (0..8).map(|i| request(dir.join(format!("new{i}"))));
        for task in all.collect::<Vec<_>>() {
            task.await
                .unwrap();
        }

        assert_eq!(created.load(Ordering::SeqCst), 1);
        let current = sessions
            .get_transcode("ps")
            .unwrap();
        assert_eq!(
            current
                .read()
                .await
                .audio_stream_index,
            Some(2)
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn requested_and_profile_caps_combine_to_the_lower() {
        assert_eq!(super::min_cap(Some(6), Some(2)), Some(2));
        assert_eq!(super::min_cap(None, Some(2)), Some(2));
        assert_eq!(super::min_cap(Some(6), None), Some(6));
        assert_eq!(super::min_cap(None, None), None);
    }

    #[test]
    fn a_client_without_an_hls_profile_declares_no_audio_allowlist() {
        let profile: remux_sdks::remux::DeviceProfile =
            serde_json::from_value(serde_json::json!({
                "TranscodingProfiles": [{
                    "Type": "Video",
                    "Protocol": "http",
                    "Container": "mkv",
                    "AudioCodec": "dts,aac"
                }]
            }))
            .unwrap();
        assert!(
            super::hls_transcoding_profile(&profile, super::SegmentContainer::Ts)
                .is_none()
        );
    }

    #[test]
    fn copy_is_refused_when_the_source_exceeds_a_codec_channel_limit() {
        let profile = profile_with_codec_limit();
        assert_eq!(super::hls_codec_channel_limit(&profile, "aac"), Some(2));
        assert_eq!(super::hls_codec_channel_limit(&profile, "ac3"), None);
        // A 5.1 AAC source can't be copied for a client limited to stereo AAC.
        assert_eq!(
            super::resolve_hls_audio_codec(
                false,
                None,
                Some("aac"),
                Ts,
                &"copy".into(),
                None,
                true
            ),
            CodecTarget::from("aac")
        );
    }

    #[test]
    fn a_cap_of_six_lets_5_1_pass_through_but_nothing_larger() {
        use crate::playback::decision::audio_is_passthrough;
        let cap = super::hls_channel_cap(Some(6));
        assert!(audio_is_passthrough(
            "aac",
            Some("aac"),
            Some(6),
            None,
            Some(cap),
            None
        ));
        assert!(!audio_is_passthrough(
            "aac",
            Some("aac"),
            Some(8),
            None,
            Some(cap),
            None
        ));
        // No declared cap is stereo, as before.
        let stereo = super::hls_channel_cap(None);
        assert!(!audio_is_passthrough(
            "aac",
            Some("aac"),
            Some(6),
            None,
            Some(stereo),
            None
        ));
    }

    #[tokio::test]
    async fn unchanged_segments_answer_a_matching_etag_with_304() {
        let path = std::env::temp_dir()
            .join(format!("remux-hls-etag-{}.m4s", std::process::id()));
        std::fs::write(&path, b"segment").unwrap();
        let first = super::serve_file_with_length(&path, "video/mp4", None)
            .await
            .unwrap();
        assert_eq!(first.status(), axum::http::StatusCode::OK);
        assert_eq!(first.headers()["Cache-Control"], "no-cache");
        let etag = first.headers()["ETag"]
            .to_str()
            .unwrap()
            .to_owned();
        let again = super::serve_file_with_length(&path, "video/mp4", Some(&etag))
            .await
            .unwrap();
        assert_eq!(again.status(), axum::http::StatusCode::NOT_MODIFIED);
        // A rewritten file (restarted transcode) no longer matches.
        std::fs::write(&path, b"a different segment").unwrap();
        let rewritten = super::serve_file_with_length(&path, "video/mp4", Some(&etag))
            .await
            .unwrap();
        assert_eq!(rewritten.status(), axum::http::StatusCode::OK);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn etag_matching_handles_lists_weak_tags_and_wildcards() {
        assert!(super::etag_matches(Some("\"a\", \"b\""), "\"b\""));
        assert!(super::etag_matches(Some("W/\"a\""), "\"a\""));
        assert!(super::etag_matches(Some("*"), "\"a\""));
        assert!(!super::etag_matches(Some("\"a\""), "\"b\""));
        assert!(!super::etag_matches(None, "\"a\""));
    }

    #[test]
    fn transcoded_audio_keeps_the_source_layout_up_to_the_client_cap() {
        // Copy has no channel count.
        assert_eq!(
            super::hls_audio_channels(&"copy".into(), Some(6), Some(6)),
            None
        );
        // No declared cap or unknown source: stereo, as before.
        assert_eq!(
            super::hls_audio_channels(&"aac".into(), Some(6), None),
            Some(2)
        );
        assert_eq!(
            super::hls_audio_channels(&"aac".into(), None, Some(6)),
            Some(2)
        );
        // An unknown source layout still respects a mono-only client.
        assert_eq!(
            super::hls_audio_channels(&"aac".into(), None, Some(1)),
            Some(1)
        );
        // 5.1 DTS for a client that takes 6 channels stays 5.1.
        assert_eq!(
            super::hls_audio_channels(&"aac".into(), Some(6), Some(6)),
            Some(6)
        );
        // Never upmixes, never exceeds the cap or 6.
        assert_eq!(
            super::hls_audio_channels(&"aac".into(), Some(2), Some(6)),
            Some(2)
        );
        assert_eq!(
            super::hls_audio_channels(&"aac".into(), Some(8), Some(6)),
            Some(6)
        );
        assert_eq!(
            super::hls_audio_channels(&"aac".into(), Some(8), Some(8)),
            Some(6)
        );
        assert_eq!(
            super::hls_audio_channels(&"aac".into(), Some(6), Some(2)),
            Some(2)
        );
    }

    #[test]
    fn switching_audio_track_is_detected_only_for_a_named_different_track() {
        assert!(super::audio_track_changed(Some(1), None, Some(3)));
        assert!(super::audio_track_changed(None, None, Some(3)));
        assert!(!super::audio_track_changed(Some(3), None, Some(3)));
        // The request doesn't name a track (or uses the -1 "unset" sentinel).
        assert!(!super::audio_track_changed(Some(1), None, None));
        // Naming the default track of a session that started without one is
        // not a switch; naming another still is.
        assert!(!super::audio_track_changed(None, Some(1), Some(1)));
        assert!(super::audio_track_changed(None, Some(1), Some(2)));
        assert!(!super::audio_track_changed(Some(1), None, Some(-1)));
    }
}

#[cfg(test)]
mod music_integration_tests {
    use crate::{
        Config, db,
        stream::{StreamDescriptor, StreamInfo},
    };
    use uuid::Uuid;

    /// Exercises real registered routes, SQLite, authorization, byte ranges,
    /// ffmpeg HLS output, every segment, and complete audio decoding.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ten_track_jellyfin_audio_queue_direct_ranges_and_hls() {
        let dir = tempfile::tempdir().unwrap();
        let config = Config {
            data_dir: dir
                .path()
                .to_owned(),
            database_url: Some(format!(
                "sqlite://{}?mode=rwc",
                dir.path()
                    .join("isolated.sqlite")
                    .display()
            )),
            disable_dht: true,
            telemetry_enabled: true,
            telemetry_sample_rate: 0.0,
            telemetry_slow_request_ms: u64::MAX,
            torrent_http_port: Some(0),
            torrent_peer_port: Some(0),
            torrent_data_dir: None,
            log_dir: None,
            ..Default::default()
        }
        .resolve();
        let setup = db::connect(
            config
                .database_url
                .as_deref()
                .unwrap(),
            10000,
            1,
        )
        .await
        .unwrap();
        db::migrate(&setup)
            .await
            .unwrap();
        sqlx::query("DELETE FROM task_triggers")
            .execute(&setup)
            .await
            .unwrap();
        setup
            .close()
            .await;
        let (app, ctx) = crate::init_app_with_ctx(config)
            .await
            .unwrap();
        let actual: String = sqlx::query_scalar(
            "SELECT file FROM pragma_database_list WHERE name = 'main'",
        )
        .fetch_one(&ctx.db)
        .await
        .unwrap();
        assert_eq!(
            std::path::Path::new(&actual),
            dir.path()
                .join("isolated.sqlite")
        );
        let mut user = db::User {
            id: Uuid::new_v4(),
            username: "music-test".into(),
            is_admin: true,
            ..Default::default()
        };
        user.save(&ctx.db)
            .await
            .unwrap();
        let token = Uuid::new_v4().to_string();
        db::auth::Device {
            id: "music-test".into(),
            user_id: user.id,
            access_token: token
                .clone()
                .into(),
            name: "test".into(),
            app_name: "Finamp".into(),
            ..Default::default()
        }
        .save(&ctx.db)
        .await
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap();
        let base = format!(
            "http://{}",
            listener
                .local_addr()
                .unwrap()
        );
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .await
                .unwrap();
        });
        let client = reqwest::Client::new();
        for index in 0..10 {
            let extension = ["wav", "flac", "mp3"][index % 3];
            let path = dir
                .path()
                .join(format!("track-{index}.{extension}"));
            let generated = std::process::Command::new("ffmpeg")
                .args([
                    "-nostdin",
                    "-v",
                    "error",
                    "-f",
                    "lavfi",
                    "-i",
                    "sine=frequency=440:duration=12",
                ])
                .arg(&path)
                .status()
                .unwrap();
            assert!(generated.success());
            let (probe, _) = crate::playback::probe::probe_media(
                path.to_str()
                    .unwrap(),
            )
            .unwrap();
            let id = Uuid::new_v4();
            let item = db::Media {
                id,
                title: format!("Track {index}"),
                kind: db::MediaKind::Track,
                runtime: Some(12),
                external_ids: db::ExternalIds {
                    custom_stremio_id: Some(format!("test:music:{id}")),
                    ..Default::default()
                },
                ..Default::default()
            };
            let source = db::Media {
                id: Uuid::new_v4(),
                parent_id: Some(id),
                title: "local".into(),
                kind: db::MediaKind::Stream,
                runtime: Some(12),
                probe_data: Some(probe.clone()),
                stream_info: Some(StreamInfo {
                    descriptor: StreamDescriptor::Local(path.clone()),
                    probe_data: Some(probe),
                    access_user_id: Some(user.id),
                    ..Default::default()
                }),
                ..Default::default()
            };
            let source_id = source.id;
            db::Media::upsert(&ctx.db, &[item, source])
                .await
                .unwrap();
            if index == 0 {
                assert_eq!(
                    client
                        .get(format!("{base}/audio/{id}/stream"))
                        .send()
                        .await
                        .unwrap()
                        .status(),
                    401
                );
                assert_eq!(
                    client
                        .get(format!("{base}/stream/{source_id}"))
                        .send()
                        .await
                        .unwrap()
                        .status(),
                    401
                );
            }
            let file_url = format!("{base}/items/{id}/file?api_key={token}");
            let full = client
                .get(&file_url)
                .send()
                .await
                .unwrap();
            assert_eq!(full.status(), 200, "track {index} file");
            let full = full
                .bytes()
                .await
                .unwrap();
            assert_eq!(full.as_ref(), std::fs::read(&path).unwrap());
            for range in [
                "bytes=0-1".to_string(),
                "bytes=-64".to_string(),
                format!("bytes={}-", full.len() / 2),
            ] {
                let response = client
                    .get(&file_url)
                    .header("Range", &range)
                    .send()
                    .await
                    .unwrap();
                assert_eq!(response.status(), 206, "{range}");
                assert!(
                    response
                        .headers()
                        .contains_key("content-range")
                );
                let bytes = response
                    .bytes()
                    .await
                    .unwrap();
                let expected = if range == "bytes=0-1" {
                    &full[..2]
                } else if range == "bytes=-64" {
                    &full[full.len() - 64..]
                } else {
                    &full[full.len() / 2..]
                };
                assert_eq!(bytes.as_ref(), expected);
            }
            if index == 0 {
                let response = client.get(format!("{base}/audio/{id}/universal?api_key={token}&Container=mp3&TranscodingContainer=mp3&AudioCodec=mp3&MaxAudioChannels=1&MaxAudioSampleRate=22050"))
                    .send().await.unwrap();
                assert_eq!(response.status(), 200);
                let progressive = dir
                    .path()
                    .join("progressive.mp3");
                std::fs::write(
                    &progressive,
                    response
                        .bytes()
                        .await
                        .unwrap(),
                )
                .unwrap();
                let (probe, _) = crate::playback::probe::probe_media(
                    progressive
                        .to_str()
                        .unwrap(),
                )
                .unwrap();
                let audio = probe
                    .audio_stream()
                    .unwrap();
                assert_eq!(audio.channels, Some(1));
                assert_eq!(audio.sample_rate, Some(22050));
                assert!(
                    (probe
                        .run_time_ticks
                        .unwrap()
                        - 120_000_000)
                        .abs()
                        < 5_000_000
                );
            }
            let manifest_url = if index % 2 == 0 {
                let master = client.get(if index == 2 {
                    format!("{base}/audio/{id}/universal?api_key={token}&TranscodingProtocol=hls&TranscodingContainer=ts&AudioCodec=aac")
                } else { format!("{base}/audio/{id}/master.m3u8?api_key={token}&AudioBitRate=128000&AudioSampleRate=44100") })
                    .send().await.unwrap();
                assert_eq!(master.status(), 200);
                let master = master
                    .text()
                    .await
                    .unwrap();
                assert!(master.contains("CODECS=\"mp4a.40.2\""), "{master}");
                assert!(!master.contains("avc1"));
                format!(
                    "{base}/audio/{id}/{}",
                    master
                        .lines()
                        .find(|line| !line.starts_with('#') && !line.is_empty())
                        .unwrap()
                )
            } else {
                format!("{base}/audio/{id}/main.m3u8?api_key={token}")
            };
            let decoded = dir
                .path()
                .join(format!("decoded-{index}.wav"));
            let output = tokio::process::Command::new("ffmpeg")
                .kill_on_drop(true)
                .args(["-nostdin", "-v", "info", "-xerror", "-i"])
                .arg(&manifest_url)
                .args(["-map", "0:a:0"])
                .arg(&decoded)
                .output();
            let output =
                tokio::time::timeout(std::time::Duration::from_secs(30), output)
                    .await
                    .unwrap_or_else(|_| panic!("track {index}: HLS decoding timed out"))
                    .unwrap();
            assert!(
                output
                    .status
                    .success(),
                "track {index}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let (decoded, _) = crate::playback::probe::probe_media(
                decoded
                    .to_str()
                    .unwrap(),
            )
            .unwrap();
            assert!(
                (decoded
                    .run_time_ticks
                    .unwrap()
                    - 120_000_000)
                    .abs()
                    < 5_000_000
            );
        }
        // Healthy request details are sampled out, but rollups must still
        // count all ten complete downloads and thirty byte-range requests.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let count: i64 = sqlx::query_scalar("SELECT COALESCE(SUM(request_count), 0) FROM telemetry_hourly_rollups WHERE route_template = '/items/{id}/file' AND sample_reason = 'complete'")
                    .fetch_one(&ctx.db).await.unwrap();
                if count == 40 { break; }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        }).await.expect("all file requests must reach the unsampled rollup");
        let details: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM telemetry_request_events WHERE route_template = '/items/{id}/file'")
            .fetch_one(&ctx.db).await.unwrap();
        assert_eq!(details, 0);
        server.abort();
        ctx.shutdown()
            .await;
    }
}
