use crate::ids::UserId;
use anyhow::anyhow;
use axum::Json;

use super::subtitles::{inject_external_subtitles, scored_external_subtitles};
use axum::{
    body::Body,
    extract::{Path, State},
    response::IntoResponse,
};
use axum_extra::extract::Query;
use headers;
use http::{Response, StatusCode};
use remux_macros::{delete, get, post, query};
use remux_utils::Store;
use serde::Deserialize;
use serde_json::json;
use serde_with::{DurationSeconds, serde_as};
use std::{
    io,
    time::{Duration, Instant},
};
use tokio_util::io::ReaderStream;
use tracing::{debug, error, info, trace, warn};
use uuid::Uuid;

use crate::{
    AppState, api, common,
    common::{TickUnit, ToRunTimeTicks},
    db,
    db::auth,
};

use crate::{
    IntoApiError, OptionExt,
    device_profile::SourceRankingContext,
    errors::LogErr,
    playback::{
        decision::{
            PlaybackConfig, PlaybackPermissions, TranscodeDecision,
            apply_subtitle_delivery, audio_is_passthrough, build_transcode_decision,
            selected_audio_stream,
        },
        engine::ProgressiveFormat,
    },
    sdks,
    services::{
        MediaResolveService, NoPlayableSources, ProbeResult, StreamService,
        StreamServiceConfig,
    },
    torrent,
};
use axum_anyhow::ApiResult as Result;

/// Maps a stream-resolution failure to a status the client can act on.
///
/// An item whose providers are all empty or down is a missing resource, not a
/// server fault — stock Jellyfin answers 404 when a file is gone, and 404 is
/// what music clients render as "unavailable" instead of inventing a transcode
/// or permission error. Everything else keeps its 500.
pub(crate) fn stream_lookup_error(err: anyhow::Error) -> axum_anyhow::ApiError {
    if NoPlayableSources::is_cause_of(&err) {
        err.context_not_found("no playable source is currently available for this item")
    } else {
        err.context_internal("Something went wrong")
    }
}

#[post("/items/{id}/playbackinfo")]
pub async fn items_playbackinfo(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(id): Path<Uuid>,
    Json(payload): Json<api::PlaybackInfoQuery>,
) -> Result<impl IntoResponse> {
    items_playbackinfo_inner(state, session, id, payload).await
}

#[get("/items/{id}/playbackinfo")]
pub async fn items_playbackinfo_get(
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(id): Path<Uuid>,
    Query(q): Query<api::PlaybackInfoQuery>,
) -> Result<impl IntoResponse> {
    items_playbackinfo_inner(state, session, id, q).await
}

/// Load remembered audio/subtitle stream selections for a user+item
/// (best-effort; failure means no recall).
async fn load_saved_selections(
    db: &sqlx::SqlitePool,
    user_id: &uuid::Uuid,
    media_id: &uuid::Uuid,
) -> (
    Option<i64>,
    Option<i64>,
    remux_sdks::remux::RememberedLanguages,
) {
    let media = crate::db::Media::get_by_id(db, media_id)
        .await
        .ok()
        .flatten();
    let Some(media) = media else {
        return (None, None, Default::default());
    };
    let mut languages =
        crate::db::UserMediaState::remembered_languages(db, user_id, &media.id).await;
    match sqlx::query_as::<_, crate::db::UserMediaState>(
        "SELECT * FROM user_media_state WHERE user_id = ?1 AND media_id = ?2",
    )
    .bind(user_id)
    .bind(media.id)
    .fetch_optional(db)
    .await
    {
        Ok(Some(state)) => {
            let (audio, subtitle, source) = state.remembered_indexes();
            languages.indexes_source = source;
            (audio, subtitle, languages)
        }
        _ => (None, None, languages),
    }
}

async fn items_playbackinfo_inner(
    state: AppState,
    session: auth::AuthSession,
    id: Uuid,
    mut q: api::PlaybackInfoQuery,
) -> Result<impl IntoResponse> {
    let playback_info_started = std::time::Instant::now();
    let media_source_id = q.media_source_id;

    trace!(?id, ?q, "items_playbackinfo");

    let reported_device_profile = q
        .device_profile
        .clone();

    let settings_started = std::time::Instant::now();
    let probe_cfg = db::Settings::get_config_or_default(
        &state
            .ctx
            .db,
    )
    .await;
    let subtitle_dedup = SubtitleDedupSettings::from_config(&probe_cfg);
    let show_ungrouped = probe_cfg
        .stream_groups_show_ungrouped
        .unwrap_or(true);
    let encoding_cfg = db::Settings::get_encoding_config(
        &state
            .ctx
            .db,
    )
    .await
    .unwrap_or_default();
    let settings_ms = settings_started
        .elapsed()
        .as_secs_f64()
        * 1_000.0;

    let media_resolve_started = std::time::Instant::now();
    let media = {
        let media_request_id = media_source_id.unwrap_or(id);
        let media = MediaResolveService::resolve_item(media_request_id, &state.ctx)
            .await?
            .context_not_found("not found")?;
        if media_source_id.is_some_and(|requested_id| {
            requested_id != id
                && matches!(
                    media.kind,
                    db::MediaKind::Movie
                        | db::MediaKind::Episode
                        | db::MediaKind::Track
                )
        }) {
            debug!(
                item_id = %id,
                media_source_id = %media_request_id,
                "ignoring stale top-level media_source_id, using path item id"
            );
            MediaResolveService::resolve_item(id, &state.ctx)
                .await?
                .context_not_found("not found")?
        } else {
            media
        }
    };
    let media_resolve_ms = media_resolve_started
        .elapsed()
        .as_secs_f64()
        * 1_000.0;

    let mut service = StreamService::new(StreamServiceConfig {
        ctx: state
            .ctx
            .clone(),
        item_id: id,
        requested_id: media_source_id,
        show_ungrouped,
        stream_filter: session
            .user
            .policy
            .as_ref()
            .and_then(|p| {
                p.stream_filter
                    .clone()
            }),
        user_id: Some(
            session
                .user
                .id,
        ),
    });
    // A pinned or picked stream is a child of the channel: the channel decides.
    let is_live = media.is_live()
        || title
            .as_ref()
            .is_some_and(|item| item.is_live());

    // A live channel's source is often an addon relay URL. It may be a valid
    // HLS stream, but browsers cannot reliably open it directly: redirects,
    // CORS, and provider-specific request headers are outside their control.
    // Advertise server HLS from the outset instead of letting Jellyfin Web
    // attempt the raw source, fail visibly, then fall back to transcoding.
    if is_live {
        q.enable_direct_play = Some(false);
        q.enable_direct_stream = Some(false);
    }
    let is_track_item = media.is_track();
    let original_language = media
        .original_language
        .clone();
    let source_refresh_started = Instant::now();
    if let Err(e) = service
        .load(media)
        .await
    {
        if NoPlayableSources::is_cause_of(&e) {
            // Stock Jellyfin never 500s here: it answers 200 with whatever
            // sources it has plus an ErrorCode. Clients render that as "no
            // compatible streams", which is the truth, instead of treating the
            // whole server as broken and retrying in a tight loop.
            debug!(item_id = %id, "playbackinfo: no playable sources");
            return Ok(Json(api::PlaybackInfoResponse {
                media_sources: vec![],
                play_session_id: Some(
                    common::get_uuid()
                        .as_simple()
                        .to_string(),
                ),
                error_code: Some(api::PlaybackErrorCode::NoCompatibleStream),
            }));
        }
        return Err(e.context_internal("Something went wrong"));
    }
    let source_refresh_ms = source_refresh_started
        .elapsed()
        .as_secs_f64()
        * 1_000.0;
    // Load the top-level Movie/Episode for subtitle lookup.
    // `id` is always the movie/episode UUID; `media_source_id` may point to a
    // child Source, so we always resolve via `id` to get the IMDB fields.
    let subtitle_media = db::Media::get_by_id(
        &state
            .ctx
            .db,
        &id,
    )
    .await
    .ok()
    .flatten();

    let is_track = is_track_item
        || subtitle_media
            .as_ref()
            .map_or(false, |m| m.is_track());
    let has_lyrics = is_track;

    let max_bitrate: Option<i64> = match (
        q.max_streaming_bitrate,
        device_profile
            .as_ref()
            .and_then(|p| p.max_streaming_bitrate),
    ) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };

    let play_session_id = common::get_uuid()
        .as_simple()
        .to_string();

    let subtitle_mode = encoding_cfg
        .subtitle_mode
        .unwrap_or_default();
    let cfg = PlaybackConfig {
        encoding_cfg,
        device_profile: device_profile.clone(),
        max_bitrate,
        play_session_id: play_session_id.clone(),
        item_id: id,
        subtitle_mode,
        is_live,
    };

    let port = state
        .ctx
        .config
        .port;
    let probe_started = std::time::Instant::now();
    // Candidates can also run out here, when every one of them fails to probe.
    // Same condition, same answer — this path alone produced 2,998 spurious
    // 500s in the production logs.
    let probed = match service
        .probe_candidates()
        .await
    {
        Ok(probed) => probed,
        Err(e) if NoPlayableSources::is_cause_of(&e) => {
            debug!(item_id = %id, error = %e, "playbackinfo: no probeable sources");
            return Ok(Json(api::PlaybackInfoResponse {
                media_sources: vec![],
                play_session_id: Some(play_session_id),
                error_code: Some(api::PlaybackErrorCode::NoCompatibleStream),
            }));
        }
        Err(e) => return Err(e.context_internal("Something went wrong")),
    };
    let probe_ms = probe_started
        .elapsed()
        .as_secs_f64()
        * 1_000.0;
    let response_build_started = std::time::Instant::now();
    let specific_stream_requested = probed.specific_requested;
    let mut media_sources = Vec::with_capacity(
        probed
            .results
            .len(),
    );

    // Per-user playback preferences + remembered selections, resolved per source
    // via `MediaSourceInfo::resolve_default_streams` (see below). Ranking
    // resolves with the same inputs, so it judges each source by the tracks
    // this request will get.
    let user_cfg = session
        .user
        .configuration
        .as_ref()
        .map(|c| {
            c.0.clone()
        })
        .unwrap_or_default();
    let server_subtitle_lang = probe_cfg
        .preferred_metadata_language
        .as_deref();
    let (saved_audio, saved_subtitle, saved_languages) = load_saved_selections(
        &state
            .ctx
            .db,
        &session
            .user
            .id,
        &id,
    )
    .await;
    // The top-level item's language is only known after the subtitle fetch
    // below; the resolved media's own is the same item whenever ranking has
    // more than one candidate to order (no specific stream requested).
    let ranking_original_language =
        playback_original_language(None, selected_source_language.clone());
    let ranking_prefs = crate::services::DefaultStreamPrefs {
        user_cfg: &user_cfg,
        server_metadata_language: server_subtitle_lang,
        original_language: ranking_original_language.as_deref(),
        requested_audio: q.audio_stream_index,
        requested_subtitle: q.subtitle_stream_index,
        remembered_audio: saved_audio,
        remembered_subtitle: saved_subtitle,
        remembered_languages: &saved_languages,
    };

    let port = state
        .ctx
        .config
        .port;
    // When no explicit media_source_id was requested, `media` (just resolved
    // above) already IS the top-level item this branch would otherwise
    // re-fetch by `id` — clone it instead of a second identical DB round-trip.
    let subtitle_media_hint = media_source_id
        .is_none()
        .then(|| media.clone());
    // Addon subtitles are fetched per source inside `probe_candidates`,
    // alongside that source's probe, so only the item itself is loaded here.
    let (probed, subtitle_media) = tokio::join!(
        async {
            service
                .load(media, ranking, ranking_prefs)
                .await?;
            service
                .probe_candidates(ranking, ranking_prefs)
                .await
        },
        async {
            // `id` is the top-level Movie/Episode UUID even when the request
            // targets a child source.
            match subtitle_media_hint {
                Some(hint) => Some(hint),
                None => db::Media::get_by_id(
                    &state
                        .ctx
                        .db,
                    &id,
                )
                .await
                .ok()
                .flatten(),
            }
        }
    );
    let probed = probed?;
    // The files next to the video, numbered as a block right after each
    // source's own streams, the same way the item lists them.
    let local_subtitles = match subtitle_media.clone() {
        Some(mut item) => {
            state
                .ctx
                .addons
                .fetch_local_subtitles(
                    &mut item,
                    &state.ctx,
                    Some(
                        session
                            .user
                            .id,
                    ),
                )
                .await
        }
        None => Vec::new(),
    };
    let item_runtime_seconds = subtitle_media
        .as_ref()
        .and_then(|item| item.runtime);
    // Without a media_source_id, `subtitle_media` is `media`, whose language
    // is already in `selected_source_language`.
    let item_language = match &subtitle_media {
        Some(item) if media_source_id.is_some() => item
            .inherited_original_language(
                &state
                    .ctx
                    .db,
            )
            .await
            .log_err("failed to load inherited original language")
            .ok()
            .flatten(),
        _ => None,
    };
    let original_language =
        playback_original_language(item_language, selected_source_language);
    let is_track = is_track_item
        || subtitle_media
            .as_ref()
            .is_some_and(|item| item.is_track());
    let has_lyrics = is_track;
    let specific_stream_requested = probed.specific_requested;
    let mut media_sources = Vec::with_capacity(
        probed
            .results
            .len(),
    );
    let mut source_extras: Vec<SourceExtras> = Vec::with_capacity(
        probed
            .results
            .len(),
    );

    for ProbeResult {
        mut source,
        stream,
        effective_stream,
        allow_subtitle_extraction,
        external_subtitles,
    } in probed.results
    {
        if has_lyrics {
            api::inject_lyric_stream(&mut source);
        }

        // Drop an embedded subtitle stream that can't be delivered any way we
        // support (see `subtitle_codec_deliverable`: deliverable via Embed,
        // or via External when extraction is feasible — only ever for a local
        // source; a remote one would mean ffmpeg reading the entire remote
        // file, so we never extract those). When not
        // deliverable, an image (PGS) subtitle can still be burned in
        // (subtitle_mode == Burn) — text subtitles have no burn-in path in
        // the transcode pipeline at all, so those (and everything else in
        // Strip mode) get dropped entirely, since there's truly nothing we
        // can do with them.
        // Must run before resolve_default_streams below, so a dropped stream
        // can never end up as the resolved default (a dangling index).
        source
            .media_streams
            .retain(|s| {
                crate::device_profile::keeps_embedded_subtitle(
                    s,
                    device_profile.as_ref(),
                    allow_subtitle_extraction,
                    subtitle_mode,
                )
            });

        // Independent of subtitle_mode: an embedded subtitle that won't be
        // Embed delivery anyway (slow on-demand HTTP extraction to serve it)
        // gets dropped when a confidently-matching addon external already
        // covers it — no reason to offer the slow path when a fast one
        // exists. Must also run before resolve_default_streams below.
        // Gated on the dedup setting: with it off, the user asked to see
        // every subtitle option, embedded ones included.
        if subtitle_dedup.enabled {
            drop_unsupported_embedded_subtitles_with_external_match(
                &mut source,
                &external_subtitles,
                device_profile.as_ref(),
            );
        }

        let external_subtitles = match sidecar_start {
            Some(start) => {
                let sidecars = local_sidecars(
                    &local_subtitles,
                    effective_stream
                        .stream_info
                        .as_ref()
                        .and_then(|info| {
                            info.filename
                                .as_deref()
                        }),
                );
                push_local_sidecars(
                    &mut source,
                    start,
                    &sidecars,
                    id,
                    session
                        .device
                        .access_token
                        .expose(),
                );
                without_sidecars(&external_subtitles, &sidecars)
            }
            None => external_subtitles,
        };

        // Resolve default audio/subtitle stream indexes for this source. These are
        // per-request API values (never persisted); resolving before the transcode
        // decision and subtitle delivery means those consumers see the stream the
        // client will actually get.
        source.resolve_default_streams_remembering(
            &user_cfg,
            server_subtitle_lang,
            original_language.as_deref(),
            q.audio_stream_index,
            q.subtitle_stream_index,
            saved_audio,
            saved_subtitle,
            &saved_languages,
        );
        let effective_sub_idx = q
            .subtitle_stream_index
            .or(source.default_subtitle_stream_index);

        // check_direct_play, the bitrate cap and the subtitle-burn check (in Burn
        // mode) all in one place — the same reasons construction ranking below
        // reuses for the persisted-profile fallback case.
        let mut transcode_reasons = crate::device_profile::compute_transcode_reasons(
            &source,
            device_profile.as_ref(),
            subtitle_mode,
            q.subtitle_stream_index,
            max_bitrate,
            allow_subtitle_extraction,
        );
        // RTSP streams can only be served via ffmpeg — never direct-playable.
        if matches!(
            stream
                .stream_info
                .as_ref()
                .map(|si| &si.descriptor),
            Some(crate::stream::StreamDescriptor::Rtsp { .. })
        ) {
            transcode_reasons.insert(api::TranscodeReason::ContainerNotSupported(
                "rtsp".to_string(),
            ));
        }
        // A live HLS playlist the client can't open itself is remuxed into
        // our own HLS. Proxied as is, its relative segment URLs would resolve
        // against our stream URL.
        if cfg.is_live
            && !source.is_passthrough()
            && source
                .container
                .as_ref()
                .is_some_and(|container| container.is_hls_input())
            && effective_stream
                .stream_info
                .as_ref()
                .and_then(|si| si.client_reachable_url())
                .is_none()
        {
            transcode_reasons.insert(api::TranscodeReason::ContainerNotSupported(
                "hls".to_string(),
            ));
        }

        debug!(
            stream_id = %stream.id,
            transcode_reasons = ?transcode_reasons,
            "playback decision"
        );

        // A playlist the client plays itself has nothing to transcode from:
        // ffmpeg can't read it either.
        let decision = if source.is_passthrough() {
            transcode_reasons = Default::default();
            TranscodeDecision::DirectPlay
        } else {
            build_transcode_decision(
                &source,
                &transcode_reasons,
                effective_sub_idx,
                &q,
                &session,
                &cfg,
                allow_subtitle_extraction,
            )
        };
        match decision {
            TranscodeDecision::DirectPlay => {
                // These are server capabilities, not the mode selected for this
                // request. Keep permitted processing available so the client can
                // re-request it later (for example, for subtitle burn-in).
                source.supports_transcoding =
                    playback_permissions.processing_available();
                source.supports_direct_play = true;
                // Jellyfin's direct stream is the unchanged file through the
                // server (`Static=true`), not a remux, so no processing
                // permission applies; Jellyfin keeps it equal to direct play.
                source.supports_direct_stream = true;
                source.transcoding_url = None;
                source.transcoding_container = None;
                if source.is_passthrough() {
                    source.supports_transcoding = false;
                }
            }
            TranscodeDecision::Skip => {
                info!(
                    user = %session.user.username,
                    stream_id = %stream.id,
                    "video transcoding required but not allowed — marking source as not transcodable"
                );
                continue;
            }
            TranscodeDecision::Transcode(outcome) => outcome.apply_to(&mut source),
        }

        apply_subtitle_delivery(
            &mut source,
            id,
            &session
                .device
                .access_token
                .expose(),
            &cfg.device_profile,
            cfg.subtitle_mode,
            allow_subtitle_extraction,
        );

        source.transcoding_reasons = transcode_reasons;

        // The subtitle the client will most likely request (the selected or
        // default one, when it's an embedded text track delivered externally).
        // Only started for the selected source, after ranking.
        let subtitle_prefetch = if allow_subtitle_extraction
            && let Some(index) = effective_sub_idx
            && let Some(delivery_format) = source
                .media_streams
                .iter()
                .find(|s| {
                    s.index == index
                        && s.type_ == api::MediaStreamType::Subtitle
                        && s.delivery_method
                            == Some(api::SubtitleDeliveryMethod::External)
                })
                .and_then(|s| {
                    s.delivery_url
                        .as_deref()
                })
                .and_then(|url| {
                    url.split('?')
                        .next()
                        .and_then(|path| {
                            path.rsplit('.')
                                .next()
                        })
                })
            && let Some(probe) = effective_stream
                .probe_data
                .clone()
            && probe
                .media_streams
                .iter()
                .any(|s| {
                    s.index == index
                        && s.type_ == api::MediaStreamType::Subtitle
                        && !s.is_external
                        && s.is_text_subtitle_stream()
                })
            && let Some(input_url) = effective_stream
                .stream_info
                .as_ref()
                .map(|si| {
                    si.descriptor
                        .server_input(effective_stream.id, port)
                }) {
            Some(SubtitlePrefetch {
                input_url,
                probe,
                media_source_id: subtitle_source_id,
                stream_index: index,
                delivery_format: delivery_format.to_string(),
            })
        } else {
            None
        };

        if device_profile.is_some()
            && probe_cfg
                .show_playback_decision_in_title
                .unwrap_or(true)
        {
            let source_bitrate = source.bitrate;
            let reasons = source
                .transcoding_reasons
                .clone();
            if let Some(video) = source
                .media_streams
                .iter_mut()
                .find(|s| matches!(s.type_, api::MediaStreamType::Video))
            {
                crate::device_profile::annotate_video_display_title(
                    video,
                    source_bitrate,
                    &reasons,
                );
            }
        }

        // Recompute from codec — never trust the stored DB value (may be stale).
        for s in &mut source.media_streams {
            if matches!(s.type_, api::MediaStreamType::Subtitle) {
                s.is_text_subtitle_stream = s.is_text_subtitle_stream();
            }
        }

        media_sources.push(source);
    }

    // Inject external subtitles from AIO (cache-backed)
    if let Some(ref sub_media) = subtitle_media {
        let sub_langs = probe_cfg
            .subtitle_languages
            .clone()
            .unwrap_or_default();
        inject_external_subtitles(
            &state.ctx,
            sub_media,
            &mut media_sources,
            id,
            &session
                .device
                .access_token
                .expose(),
            subtitle_dedup,
        );
    }

    // Re-resolve defaults after external subtitles were injected so language
    // matching can also pick addon subtitles (same request context as the
    // per-source resolve inside the probe loop).
    for source in &mut media_sources {
        source.resolve_default_streams_remembering(
            &user_cfg,
            server_subtitle_lang,
            original_language.as_deref(),
            q.audio_stream_index,
            q.subtitle_stream_index,
            saved_audio,
            saved_subtitle,
            &saved_languages,
        );
    }

    // Only the source that will actually play gets a background extraction.
    let selected_idx = if specific_stream_requested {
        q.media_source_id
            .and_then(|requested| {
                media_sources
                    .iter()
                    .position(|s| s.id == requested)
            })
            .unwrap_or(0)
    } else {
        0
    };
    if let Some(source) = media_sources.get(selected_idx) {
        StreamService::save_advertised_tracks(
            &state.ctx,
            &play_session_id,
            &source.media_streams,
        );
    }
    if let Some(extras) = source_extras.get(selected_idx) {
        service.save_selected_stream(
            &play_session_id,
            &session
                .device
                .id,
            specific_stream_requested,
            extras.stream_id,
            extras.effective_stream_id,
        );
    }
    if let Some(prefetch) = source_extras
        .get_mut(selected_idx)
        .and_then(|e| {
            e.subtitle_prefetch
                .take()
        })
    {
        crate::api::subtitles::prefetch_embedded_subtitles(
            state
                .ctx
                .config
                .data_dir
                .clone(),
            prefetch.input_url,
            prefetch.probe,
            id,
            prefetch.media_source_id,
            prefetch.stream_index,
            &prefetch.delivery_format,
        );
    }

    // Cache the group-resolved stream UUID so the stream endpoint can find it
    // without re-running filter_sources (which could pick a different candidate).
    service.save_preference(
        &session
            .device
            .id,
    );

    // When no specific stream was requested (initial load, or media_source_id == item_id),
    // override source[0].Id to equal the item ID — clients expect this for auto-play.
    // Group and specific-stream requests keep their own UUIDs (specific_stream_requested = true).
    let original_first_source_id = media_sources
        .first()
        .map(|source| source.id);
    if !specific_stream_requested && !media_sources.is_empty() {
        media_sources[0].id = id;
        media_sources[0].e_tag = id;
    }

    // Live TV: apply stream flags on top of whatever the probe/transcoding decided.
    if is_live {
        for source in &mut media_sources {
            source.is_infinite_stream = true;
            source.ignore_dts = true;
            source.ignore_index = true;
            source.read_at_native_framerate = true;
            source.buffer_ms = Some(1500);
            source.run_time_ticks = None;
            // Route through our proxy so clients don't hit the raw IPTV URL directly
            // (which may redirect and confuse players that don't follow 302 on streams).
            source.is_remote = false;
            // Swiftfin skips the video-stream URL path for live items and falls back to
            // path, which is now a fake strm path. Always provide a real transcode_url
            // so Swiftfin takes that branch instead.
            if source
                .transcoding_url
                .is_none()
            {
                source.transcoding_url = Some(format!(
                    "/videos/{}/stream?Static=true&PlaySessionId={}&MediaSourceId={}&ApiKey={}",
                    id,
                    play_session_id,
                    source.id,
                    session
                        .device
                        .access_token
                        .expose(),
                ));
            }
        }
    }
    let response_build_ms = response_build_started
        .elapsed()
        .as_secs_f64()
        * 1_000.0;

    if session
        .device
        .is_4k_capable
        .is_none()
    {
        crate::services::four_k_capability::remember_sources(
            &state.ctx,
            session
                .user
                .id,
            &session
                .device
                .id,
            &play_session_id,
            &media_sources,
            original_first_source_id,
        );
    }

    let info = api::PlaybackInfoResponse {
        media_sources,
        play_session_id: Some(play_session_id),
        ..Default::default()
    };

    if state
        .ctx
        .config
        .telemetry_enabled
    {
        let db = state
            .ctx
            .db
            .clone();
        let playback_key = info
            .play_session_id
            .clone()
            .unwrap_or_default();
        let source_id = info
            .media_sources
            .first()
            .map(|source| {
                source
                    .id
                    .to_string()
            });
        let source_name = info
            .media_sources
            .first()
            .and_then(|source| {
                source
                    .name
                    .clone()
            });
        let delivery_class = info
            .media_sources
            .first()
            .map(|source| {
                if source.supports_direct_play {
                    "direct-play"
                } else if source.supports_direct_stream {
                    "direct-stream"
                } else {
                    "transcode"
                }
                .to_string()
            });
        let source_count = info
            .media_sources
            .len();
        let elapsed_ms = playback_info_started
            .elapsed()
            .as_secs_f64()
            * 1_000.0;
        info!(
            item_id = %id,
            elapsed_ms,
            settings_ms,
            media_resolve_ms,
            source_refresh_ms,
            probe_ms,
            response_build_ms,
            source_count,
            "playback info stages complete"
        );
        let user_id = session
            .user
            .id
            .to_string();
        let device_id = session
            .device
            .id
            .clone();
        let device_name = session
            .device
            .name
            .clone();
        let client_name = session
            .device
            .app_name
            .clone();
        let client_version = session
            .device
            .app_version
            .clone();
        let item_id = id.to_string();
        tokio::spawn(async move {
            let _ = sqlx::query(
                "INSERT INTO telemetry_playback_events \
                 (playback_key, event, elapsed_ms, item_id, source_id, source_name, delivery_class, user_id, device_id, device_name, client_name, client_version, details_json) \
                 VALUES (?, 'server-playback-info-ready', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(playback_key)
            .bind(elapsed_ms)
            .bind(item_id)
            .bind(source_id)
            .bind(source_name)
            .bind(delivery_class)
            .bind(user_id)
            .bind(device_id)
            .bind(device_name)
            .bind(client_name)
            .bind(client_version)
            .bind(
                serde_json::json!({
                    "scoped": media_source_id.is_some_and(|source_id| source_id != id),
                    "sourceCount": source_count,
                    "source": "server",
                    "stagesMs": {
                        "settings": settings_ms,
                        "mediaResolve": media_resolve_ms,
                        "sourceRefresh": source_refresh_ms,
                        "probe": probe_ms,
                        "responseBuild": response_build_ms
                    }
                })
                .to_string(),
            )
            .execute(&db)
            .await;
        });
    }

    trace!(?info, "items_playbackinfo_result");
    Ok(Json(info))
}

/// Starts a direct playback for the given media UUID.
///
/// # Range
///
/// The `Range` header is forwarded to the upstream server. If no `Range` is provided,
/// the full video is sent.
///
#[get("/items/{id}/file", "/items/{id}/download")]
pub async fn items_file(
    headers: headers::HeaderMap,
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(id): Path<Uuid>,
    Query(mut q): Query<api::VideoStreamQuery>,
) -> Result<impl IntoResponse> {
    q.static_ = Some(true);
    let filename = db::Media::get_by_id(
        &state
            .ctx
            .db,
        &id,
    )
    .await
    .ok()
    .flatten()
    .map(|m| {
        m.stream_info
            .and_then(|si| si.filename)
            .unwrap_or_else(|| format!("{}.mkv", m.title))
    })
    .unwrap_or_else(|| "download.mkv".to_string());
    let safe = filename
        .replace('"', "")
        .replace('\\', "");
    let mut response = videos_stream_inner(
        headers,
        state,
        Some(
            session
                .user
                .id,
        ),
        Some(
            session
                .device
                .id
                .clone(),
        ),
        id,
        q,
    )
    .await?
    .into_response();
    // Stock Jellyfin sends both forms: the ASCII `filename` for old clients and
    // the RFC 5987 `filename*` so non-ASCII titles survive.
    let encoded = urlencoding::encode(&filename);
    if let Ok(val) = http::HeaderValue::from_str(&format!(
        "attachment; filename=\"{safe}\"; filename*=UTF-8''{encoded}"
    )) {
        response
            .headers_mut()
            .insert(http::header::CONTENT_DISPOSITION, val);
    }
    Ok(response)
}

/// These routes have no session extractor — clients like Infuse hit them
/// without a `PlaySessionId`/`DeviceId`, and must still work with no token at
/// all. Resolve the caller's user and device best-effort from whatever
/// `ApiKey`/`Token` is present (never rejecting the request) so per-device
/// cache scoping (e.g. `device_selected_stream_for`) still works when a valid
/// token happens to be there. An API key resolves to the same synthetic
/// `apikey-<token>` device `AuthSession` gives it, so a session-less stream
/// request finds the selection PlaybackInfo saved under that device.
async fn best_effort_caller(
    state: &AppState,
    jfauth: &auth::JellyfinAuthHeader,
) -> (Option<Uuid>, Option<String>) {
    let db = &state
        .ctx
        .db;
    let Some(token) = jfauth
        .token
        .as_deref()
    else {
        return (None, None);
    };
    if let Ok(Some(device)) = auth::Device::get_by_access_token(db, token).await {
        return (Some(device.user_id), Some(device.id));
    }
    // Mirrors `AuthSession`'s API-key fallback: admin user, synthetic device.
    if !matches!(
        crate::db::ApiKey::get_by_token(db, token).await,
        Ok(Some(_))
    ) {
        return (None, None);
    }
    let admin_id = sqlx::query_as::<_, crate::db::User>(
        "SELECT * FROM users WHERE is_admin = 1 LIMIT 1",
    )
    .fetch_optional(db)
    .await
    .ok()
    .flatten()
    .map(|u| u.id);
    (admin_id, Some(format!("apikey-{token}")))
}

/// # Static
///
/// If the `static_` query parameter is set to `true`, the response will be a static
/// video stream. Otherwise, a progressive transcode is started.
#[get("/audio/{id}/stream")]
pub async fn audio_stream(
    headers: headers::HeaderMap,
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(id): Path<Uuid>,
    Query(q): Query<api::VideoStreamQuery>,
) -> Result<impl IntoResponse> {
    videos_stream_inner(
        headers,
        state,
        Some(
            session
                .user
                .id,
        ),
        id,
        q,
    )
    .await
}

#[get("/audio/{id}/stream.{container}")]
pub async fn audio_stream_by_container(
    headers: headers::HeaderMap,
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path((id, container)): Path<(Uuid, String)>,
    Query(mut q): Query<api::VideoStreamQuery>,
) -> Result<impl IntoResponse> {
    if q.container
        .is_none()
    {
        q.container = Some(container);
    }
    videos_stream_inner(
        headers,
        state,
        Some(
            session
                .user
                .id,
        ),
        id,
        q,
    )
    .await
}

#[get("/videos/{id}/stream")]
pub async fn videos_stream(
    headers: headers::HeaderMap,
    State(state): State<AppState>,
    jfauth: auth::JellyfinAuthHeader,
    Path(id): Path<Uuid>,
    Query(q): Query<api::VideoStreamQuery>,
) -> Result<impl IntoResponse> {
    let (user_id, device_id) = best_effort_caller(&state, &jfauth).await;
    videos_stream_inner(headers, state, user_id, device_id, id, q).await
}

#[get("/videos/{id}/stream.{container}")]
pub async fn videos_stream_by_container(
    headers: headers::HeaderMap,
    State(state): State<AppState>,
    jfauth: auth::JellyfinAuthHeader,
    Path((id, container)): Path<(Uuid, String)>,
    Query(mut q): Query<api::VideoStreamQuery>,
) -> Result<impl IntoResponse> {
    if q.container
        .is_none()
    {
        q.container = Some(container);
    }
    let (user_id, device_id) = best_effort_caller(&state, &jfauth).await;
    videos_stream_inner(headers, state, user_id, device_id, id, q).await
}

/// A Matroska source can be served unchanged when the requested output is
/// Matroska. `stream.mkv` callers commonly omit `AudioCodec`; unlike the
/// progressive endpoint's FFmpeg default, that does not itself request an
/// audio conversion.
fn can_serve_mkv_source_directly(
    container: &str,
    audio_codec: Option<&str>,
    has_audio_options: bool,
) -> bool {
    if has_audio_options {
        return false;
    }

    let audio_is_copy_or_unspecified = audio_codec
        .map(|codec| codec.eq_ignore_ascii_case("copy"))
        .unwrap_or(true);

    match container
        .to_ascii_lowercase()
        .as_str()
    {
        // `build_progressive_args` promotes copy/copy MP4 output to Matroska,
        // so this is also an unchanged source response.
        "mp4" => audio_codec
            .map(|codec| codec.eq_ignore_ascii_case("copy"))
            .unwrap_or(false),
        "mkv" | "matroska" => audio_is_copy_or_unspecified,
        _ => false,
    }
}

async fn videos_stream_inner(
    headers: headers::HeaderMap,
    state: AppState,
    user_id: Option<Uuid>,
    device_id: Option<String>,
    id: Uuid,
    q: api::VideoStreamQuery,
) -> Result<impl IntoResponse> {
    let user = if let Some(user_id) = user_id {
        db::User::get_by_id(
            &state
                .ctx
                .db,
            &user_id,
        )
        .await?
    } else {
        None
    };

    // Follow the stream PlaybackInfo selected. A client may echo the item
    // ID, group ID, or original stream ID even after probe fallback;
    // resolving that ID directly would serve a different stream than the
    // one whose media info the client was given.
    // A version held as the item id maps back to its owner first, so the saved
    // selection is looked up under the same key PlaybackInfo stored it with.
    let (id, media_source_id) = StreamService::version_target(
        &state.ctx,
        user_id.map(UserId),
        id,
        q.media_source_id,
    )
    .await;
    let selected = StreamService::selected_stream_id(
        &state.ctx,
        device_id.as_deref(),
        id,
        media_source_id,
        q.play_session_id
            .as_deref(),
    );
    let requested_id = selected.or(media_source_id);
    let media = StreamService::lookup(
        &state.ctx,
        id,
        requested_id,
        q.device_id
            .as_deref(),
        user_id,
    )
    .await
    .map_err(stream_lookup_error)?;

    // An audio source must be advertised as `audio/*`. The byte path below
    // reports whatever the underlying source declares, which for some local
    // files is `application/octet-stream` — enough for a strict music client to
    // refuse the stream.
    // Decided from the probe rather than the item kind: `lookup` returns the
    // resolved *source* row, whose kind is Stream, not Track.
    let audio_content_type = media
        .probe_data
        .as_ref()
        .filter(|probe| probe_is_audio_only(probe))
        .and_then(|probe| {
            audio_content_type_for(
                probe
                    .container
                    .as_deref(),
            )
        });

    let si = media
        .stream_info
        .context_not_found("media source has no URL")?;
    let descriptor = si.descriptor;

    // Direct play: serve bytes directly through the StreamSource trait.
    // This handles HTTP, local files, torrents, and opendal without going through
    // our own HTTP proxy — TorrentSource resolves and streams inline.
    if q.static_
        .unwrap_or(false)
        || resolved_codecs.direct_play_only
    {
        let resp = if let Some(addon_id) = descriptor.addon_id() {
            let addon = state
                .ctx
                .addons
                .get(addon_id)
                .context_not_found("addon not found")?;
            addon
                .stream
                .as_ref()
                .context_not_found("addon does not support streams")?
                .serve_stream(&descriptor, &headers)
                .await?
        } else {
            descriptor
                .clone()
                .into_source()
                .serve(&state, &headers)
                .await?
        };
        let mut resp = resp.into_response();
        if let Some(content_type) = audio_content_type {
            resp.headers_mut()
                .insert(http::header::CONTENT_TYPE, content_type);
        }
        return Ok(resp);
    }

    let url = descriptor.server_input(
        media.id,
        state
            .ctx
            .config
            .port,
    );

    // Progressive transcode/remux: only reached when Static=false.
    let wants_stream_selection = q
        .audio_stream_index
        .is_some()
        || q.subtitle_stream_index
            .is_some();
    let container = q
        .container
        .as_deref()
        .unwrap_or("mp4")
        .to_string();
    let video_codec = resolved_codecs.video;
    let audio_codec = resolved_codecs.audio;
    // Keep a copy before the video_codec is moved into params (needed for Content-Type logic)
    let is_copy_video = video_codec.is_copy();

    info!(
        "starting progressive transcode for: {:?} (container={}, vcodec={}, acodec={}, start_ticks={:?}, bitrate={:?})",
        &media.title,
        container,
        video_codec,
        audio_codec,
        q.start_time_ticks,
        q.video_bit_rate
    );

    let encoding_opts = crate::db::Settings::get_encoding_config(
        &state
            .ctx
            .db,
    )
    .await
    .unwrap_or_default();
    let source_video_stream = media
        .probe_data
        .as_ref()
        .and_then(|p| p.video_stream());
    let source_video_codec = source_video_stream
        .as_ref()
        .and_then(|s| {
            s.codec
                .clone()
        });
    let source_video_range_type = source_video_stream
        .as_ref()
        .and_then(|s| s.video_range_type);
    let source_audio_codec = source_audio.and_then(|s| {
        s.codec
            .clone()
    });
    // Copying audio the output container can't carry makes ffmpeg fail
    // mid-stream. Encode it instead, or refuse if audio transcoding is off.
    let format = ProgressiveFormat::for_request(&container, video_codec.is_copy());
    let audio_codec = if audio_codec.is_copy()
        && !format.can_copy_audio(source_audio_codec.as_deref())
    {
        if !permissions.audio_transcoding {
            return Err(anyhow!("Forbidden")
                .context_forbidden("Progressive playback requires audio transcoding"));
        }
        CodecTarget::from(format.fallback_audio_codec())
    } else {
        audio_codec
    };
    let burn_subtitle_prog = resolved_codecs.burn_subtitle;

    // Fast path: a Matroska source requested as Matroska is already the exact
    // output the client wants. Copy/copy MP4 requests are also promoted to
    // Matroska by `build_progressive_args`. Serve the source directly so its
    // Range support is preserved; piping FFmpeg's stdout cannot seek (#438).
    // Requests that select streams, burn subtitles, or seek by timestamp
    // still need FFmpeg.
    let source_is_mkv = matches!(
        media
            .probe_data
            .as_ref()
            .and_then(|p| p
                .container
                .as_ref()),
        Some(VideoContainer::Mkv)
    );
    if is_copy_video
        && source_is_mkv
        && !matches!(&descriptor, crate::stream::StreamDescriptor::Rtsp { .. })
        && can_serve_mkv_source_directly(
            &container,
            requested_audio_codec.as_deref(),
            q.audio_bit_rate
                .is_some()
                || q.audio_channels
                    .is_some(),
        )
        && !wants_stream_selection
        && !burn_subtitle_prog
        && q.start_time_ticks
            .unwrap_or(0)
            == 0
    {
        record_served(ServedPlayback::Direct);
        let resp = if let Some(addon_id) = descriptor.addon_id() {
            let addon = state
                .ctx
                .addons
                .get(addon_id)
                .context_not_found("addon not found")?;
            addon
                .stream
                .as_ref()
                .context_not_found("addon does not support streams")?
                .serve_stream(&descriptor, &headers)
                .await?
        } else {
            descriptor
                .clone()
                .into_source()
                .serve(&state, &headers)
                .await?
        };
        return Ok(resp.into_response());
    }

    record_served(ServedPlayback::Ffmpeg {
        video: FfmpegTrack::new(&video_codec.clone(), source_video_codec.as_deref()),
        audio: FfmpegTrack::new(&audio_codec.clone(), source_audio_codec.as_deref()),
    });

    let params = crate::playback::engine::ProgressiveTranscodeParams {
        audio_sample_rate: None,
        input_url: url,
        input_is_hls: media.probes_as_hls(),
        container: container.clone(),
        audio_only: false,
        video_codec,
        audio_codec,
        start_time_ticks: q.start_time_ticks,
        max_width: q
            .max_width
            .map(|v| v as u32),
        max_height: q
            .max_height
            .map(|v| v as u32),
        video_bitrate: Some(crate::playback::engine::effective_video_bitrate(
            media
                .probe_data
                .as_ref()
                .and_then(|p| p.video_bitrate()),
            q.video_bit_rate,
            q.max_streaming_bitrate,
        )),
        audio_bitrate: q
            .audio_bit_rate
            .map(|v| v as u32),
        audio_channels: q
            .audio_channels
            .map(|v| v as u32),
        audio_stream_index: q
            .audio_stream_index
            .map(|v| v as i32)
            .filter(|&v| v >= 0),
        subtitle_stream_index: q
            .subtitle_stream_index
            .map(|v| v as i32),
        burn_subtitle: burn_subtitle_prog,
        subtitle_width: None,
        subtitle_height: None,
        encoding_preset: encoding_opts.encoding_preset,
        source_video_codec,
        source_audio_codec,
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
        normalize_audio_loudness: encoding_opts
            .normalize_audio_loudness
            .unwrap_or(false),
    };

    let stream = crate::playback::engine::start_progressive_transcode(params)?;
    let body = Body::from_stream(stream);

    // The engine transparently promotes copy+mp4 → matroska (no BSF needed for Matroska).
    // Reflect that in the Content-Type so players don't get confused.
    let effective_container = if is_copy_video && container == "mp4" {
        "mkv"
    } else {
        container.as_str()
    };
    let content_type = match effective_container {
        "ts" | "mpegts" => "video/mp2t",
        "webm" => "video/webm",
        "mkv" | "matroska" => "video/x-matroska",
        _ => "video/mp4",
    };

    Ok(Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", content_type)
        .header("Cache-Control", "no-cache, no-store")
        .body(body)
        .unwrap())
}

/// Returns additional parts for a multi-file video item.
#[get("/videos/{id}/additionalparts")]
pub async fn video_additional_parts(
    State(_state): State<AppState>,
    _session: auth::AuthSession,
    Path(_id): Path<Uuid>,
) -> Result<impl IntoResponse> {
    Ok(Json(api::BaseItemDtoQueryResult::default()))
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct UniversalAudioQuery {
    #[serde(alias = "playSessionId")]
    play_session_id: Option<String>,
    #[serde(alias = "mediaSourceId")]
    media_source_id: Option<Uuid>,
    /// Containers the *client* can already play, comma-separated, each
    /// optionally `container|codec` (Jellyfin sends e.g.
    /// `opus,webm|opus,mp3,aac,m4a|aac,flac,wav,ogg`).
    ///
    /// Leaving this unread is why every source was transcoded: with no client
    /// capability to consult, `TranscodingContainer` fell through to its `mp3`
    /// default and a lossless FLAC was re-encoded on every play.
    container: Option<String>,
    #[serde(alias = "transcodingContainer")]
    transcoding_container: Option<String>,
    #[serde(alias = "transcodingProtocol")]
    transcoding_protocol: Option<String>,
    #[serde(alias = "audioCodec")]
    audio_codec: Option<String>,
    #[serde(alias = "audioBitRate")]
    audio_bit_rate: Option<i32>,
    #[serde(alias = "maxStreamingBitrate")]
    max_streaming_bitrate: Option<i64>,
    #[serde(alias = "maxAudioChannels")]
    max_audio_channels: Option<i32>,
    #[serde(alias = "transcodingAudioChannels")]
    transcoding_audio_channels: Option<i32>,
    #[serde(alias = "maxAudioSampleRate")]
    max_audio_sample_rate: Option<i64>,
    #[serde(alias = "maxAudioBitDepth")]
    max_audio_bit_depth: Option<i64>,
    #[serde(alias = "startTimeTicks")]
    start_time_ticks: Option<i64>,
    #[serde(alias = "deviceId")]
    device_id: Option<String>,
    #[serde(alias = "userId")]
    user_id: Option<Uuid>,
    #[serde(alias = "enableRemoteMedia")]
    enable_remote_media: Option<bool>,
    #[serde(alias = "enableAudioVbrEncoding")]
    enable_audio_vbr_encoding: Option<bool>,
    #[serde(alias = "enableRedirection")]
    enable_redirection: Option<bool>,
    #[serde(alias = "breakOnNonKeyFrames")]
    break_on_non_key_frames: Option<bool>,
}

/// What the source actually is, for the direct-play decision.
#[derive(Debug, Default, Clone, Copy)]
struct SourceAudio<'a> {
    channels: Option<i64>,
    container: Option<&'a str>,
    codec: Option<&'a str>,
    bitrate: Option<i64>,
    sample_rate: Option<i64>,
    bit_depth: Option<i64>,
}

/// What the client says it can accept.
#[derive(Debug, Default, Clone, Copy)]
struct ClientAudioLimits<'a> {
    max_channels: Option<i64>,
    /// Raw `Container` value; empty or absent means the client declared nothing.
    containers: Option<&'a str>,
    max_bitrate: Option<i64>,
    max_sample_rate: Option<i64>,
    max_bit_depth: Option<i64>,
}

/// Codecs that appear as a "video" stream but are really embedded artwork.
const COVER_ART_CODECS: [&str; 5] = ["mjpeg", "png", "bmp", "gif", "webp"];

/// Whether this source carries audio and no actual video.
///
/// A tagged music file embeds its cover as an mjpeg *video* stream, so a bare
/// "has no video stream" test rejects most of the library's music.
fn probe_is_audio_only(probe: &api::MediaSourceInfo) -> bool {
    let has_audio = probe
        .media_streams
        .iter()
        .any(|stream| stream.type_ == Some(api::MediaStreamType::Audio));
    if !has_audio {
        return false;
    }
    probe
        .media_streams
        .iter()
        .filter(|stream| stream.type_ == Some(api::MediaStreamType::Video))
        .all(|stream| {
            stream
                .codec
                .as_deref()
                .is_some_and(|codec| {
                    COVER_ART_CODECS.contains(
                        &codec
                            .to_ascii_lowercase()
                            .as_str(),
                    )
                })
        })
}

/// The `audio/*` MIME type for a source container, when one is known.
///
/// Returns `None` rather than guessing, so a genuinely unknown container keeps
/// whatever the byte path reported instead of being mislabelled.
fn audio_content_type_for(container: Option<&str>) -> Option<http::HeaderValue> {
    let container = container?.to_ascii_lowercase();
    let mime = match container.as_str() {
        "flac" => "audio/flac",
        "mp3" | "mpeg" | "mpga" => "audio/mpeg",
        "m4a" | "m4b" | "mp4" | "mov,mp4,m4a,3gp,3g2,mj2" => "audio/mp4",
        "ogg" => "audio/ogg",
        "opus" => "audio/opus",
        "wav" => "audio/wav",
        "aac" | "adts" => "audio/aac",
        "webm" | "matroska,webm" => "audio/webm",
        "wv" => "audio/x-wavpack",
        _ => return None,
    };
    Some(http::HeaderValue::from_static(mime))
}

/// Whether the client can already play the source as-is.
///
/// Jellyfin's universal endpoint direct-plays when the source matches what the
/// client declared and stays inside its caps; only otherwise does it transcode.
/// Remux always transcoded, so every lossless track was re-encoded to mp3 and
/// served without range support.
///
/// A client that declares nothing gets a transcode, matching Jellyfin: an
/// unknown decoder is not a reason to hand over a FLAC.
fn universal_direct_play(source: &SourceAudio, limits: &ClientAudioLimits) -> bool {
    let Some(source_container) = source
        .container
        .map(str::to_ascii_lowercase)
    else {
        return false;
    };
    let Some(declared) = limits
        .containers
        .map(str::trim)
        .filter(|c| !c.is_empty())
    else {
        return false;
    };

    let source_codec = source
        .codec
        .map(str::to_ascii_lowercase);
    let container_supported = declared
        .split(',')
        .filter_map(|entry| {
            let entry = entry.trim();
            (!entry.is_empty()).then_some(entry)
        })
        .any(|entry| {
            // `container|codec` constrains the codec too; a bare token does not.
            let mut parts = entry.splitn(2, '|');
            let container = parts
                .next()
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase();
            if container != source_container {
                return false;
            }
            match parts.next() {
                None => true,
                Some(codec) => source_codec
                    .as_deref()
                    .is_some_and(|c| {
                        codec
                            .trim()
                            .to_ascii_lowercase()
                            == c
                    }),
            }
        });
    if !container_supported {
        return false;
    }

    // A cap only rules direct play out when the source is *known* to exceed it;
    // an unknown value must not force a needless re-encode.
    let within = |cap: Option<i64>, actual: Option<i64>| match (cap, actual) {
        (Some(cap), Some(actual)) => actual <= cap,
        _ => true,
    };
    within(limits.max_channels, source.channels)
        && within(limits.max_bitrate, source.bitrate)
        && within(limits.max_sample_rate, source.sample_rate)
        && within(limits.max_bit_depth, source.bit_depth)
}

/// Picks the (container, encoder, MIME) triple for a universal-audio transcode.
///
/// Infallible on purpose. This used to reject any combination outside its
/// whitelist with a 400 — `mp4`+`aac`, which stock Jellyfin clients send, was
/// missing, and that alone broke universal audio for six users across 59
/// requests. A convenience endpoint must never fail on an unrecognised client
/// *hint*; an unknown combination degrades to mp3, which every client plays.
fn audio_download_format(
    container: Option<&str>,
    codec: Option<&str>,
) -> (&'static str, &'static str, &'static str) {
    const DEFAULT: (&str, &str, &str) = ("mp3", "libmp3lame", "audio/mpeg");

    let container = container
        .unwrap_or("mp3")
        .to_ascii_lowercase();
    let codec = codec
        .map(str::to_ascii_lowercase)
        .unwrap_or_else(|| match container.as_str() {
            "ogg" | "opus" | "webm" => "opus".to_string(),
            "m4a" | "m4b" | "mp4" | "aac" => "aac".to_string(),
            "flac" => "flac".to_string(),
            "wav" => "pcm_s16le".to_string(),
            _ => "mp3".to_string(),
        });

    match (container.as_str(), codec.as_str()) {
        ("ogg" | "opus", "opus" | "libopus") => ("ogg", "libopus", "audio/ogg"),
        ("webm" | "webma", "opus" | "libopus") => ("webm", "libopus", "audio/webm"),
        ("mp3", "mp3" | "libmp3lame") => ("mp3", "libmp3lame", "audio/mpeg"),
        ("m4a" | "m4b", "aac") => ("m4a", "aac", "audio/mp4"),
        ("mp4", "aac") => ("mp4", "aac", "audio/mp4"),
        ("m4a" | "m4b" | "mp4", "alac") => ("m4a", "alac", "audio/mp4"),
        ("aac", "aac") => ("aac", "aac", "audio/aac"),
        ("flac", "flac") => ("flac", "flac", "audio/flac"),
        ("wav", "pcm_s16le" | "pcm") => ("wav", "pcm_s16le", "audio/wav"),
        _ => {
            debug!(
                %container,
                %codec,
                "universal audio: unrecognised container/codec hint, falling back to mp3"
            );
            DEFAULT
        }
    }
}

#[get("/audio/{id}/universal")]
pub async fn audio_universal(
    headers: headers::HeaderMap,
    State(state): State<AppState>,
    session: auth::AuthSession,
    Path(id): Path<Uuid>,
    Query(q): Query<UniversalAudioQuery>,
) -> Result<axum::response::Response> {
    let _play_session_id = q
        .play_session_id
        .clone()
        .unwrap_or_else(|| {
            common::get_uuid()
                .as_simple()
                .to_string()
        });

    let media = StreamService::lookup(
        &state.ctx,
        id,
        q.media_source_id,
        Some(
            session
                .device
                .id
                .as_str(),
        ),
        Some(
            session
                .user
                .id,
        ),
    )
    .await
    .map_err(stream_lookup_error)?;

    // Direct play whenever the client already handles the source. Delegating to
    // `videos_stream_inner` reuses the range-capable byte path that serves
    // opendal/local/http/torrent descriptors, so seeking works and a lossless
    // file is not needlessly re-encoded.
    let probe = media
        .probe_data
        .as_ref();
    let audio_stream = probe.and_then(|p| p.audio_stream());
    let source = SourceAudio {
        channels: audio_stream.and_then(|st| st.channels),
        container: probe.and_then(|p| {
            p.container
                .as_deref()
        }),
        codec: audio_stream.and_then(|st| {
            st.codec
                .as_deref()
        }),
        bitrate: probe.and_then(|p| p.bitrate),
        sample_rate: audio_stream.and_then(|st| st.sample_rate),
        bit_depth: audio_stream.and_then(|st| st.bit_depth),
    };
    let limits = ClientAudioLimits {
        max_channels: q
            .max_audio_channels
            .map(i64::from),
        containers: q
            .container
            .as_deref(),
        max_bitrate: q.max_streaming_bitrate,
        max_sample_rate: q.max_audio_sample_rate,
        max_bit_depth: q.max_audio_bit_depth,
    };
    if universal_direct_play(&source, &limits) {
        debug!(
            item_id = %id,
            container = ?source.container,
            codec = ?source.codec,
            "universal audio: direct play"
        );
        let response = videos_stream_inner(
            headers,
            state,
            Some(
                session
                    .user
                    .id,
            ),
            id,
            api::VideoStreamQuery {
                static_: Some(true),
                media_source_id: q.media_source_id,
                device_id: Some(
                    session
                        .device
                        .id
                        .clone(),
                ),
                ..Default::default()
            },
        )
        .await?
        .into_response();
        // `videos_stream_inner` already normalises an audio source's
        // Content-Type, so nothing more is needed here.
        return Ok(response);
    }

    if q.transcoding_protocol
        .as_deref()
        .is_some_and(|p| p.eq_ignore_ascii_case("hls"))
    {
        let hls = api::HlsVideoQuery {
            play_session_id: q.play_session_id,
            media_source_id: Some(media.id),
            audio_codec: Some("aac".into()),
            audio_bit_rate: q
                .audio_bit_rate
                .or(q
                    .max_streaming_bitrate
                    .and_then(|n| i32::try_from(n).ok())),
            audio_sample_rate: q
                .max_audio_sample_rate
                .and_then(|n| u32::try_from(n).ok()),
            max_audio_channels: q
                .transcoding_audio_channels
                .or(q.max_audio_channels)
                .and_then(|n| u32::try_from(n).ok()),
            start_time_ticks: q.start_time_ticks,
            ..Default::default()
        };
        return Ok(super::hls::master_hls_audio(
            State(state),
            session,
            Path(id),
            Query(hls),
        )
        .await?
        .into_response());
    }

    let (container, audio_codec, content_type) = audio_download_format(
        q.transcoding_container
            .as_deref(),
        q.audio_codec
            .as_deref(),
    );

    let descriptor = media
        .stream_info
        .as_ref()
        .context_not_found("media source has no URL")?
        .descriptor
        .clone();
    let input_url = descriptor.server_input(
        media.id,
        state
            .ctx
            .config
            .port,
    );
    let encoding_opts = db::Settings::get_encoding_config(
        &state
            .ctx
            .db,
    )
    .await
    .unwrap_or_default();
    let source_audio_codec = media
        .probe_data
        .as_ref()
        .and_then(|probe| probe.audio_stream())
        .and_then(|stream| {
            stream
                .codec
                .clone()
        });
    let params = crate::playback::engine::ProgressiveTranscodeParams {
        audio_sample_rate: q
            .max_audio_sample_rate
            .and_then(|n| u32::try_from(n).ok())
            .map(|n| n.clamp(8000, 192000)),
        input_url,
        container: container.to_string(),
        audio_only: true,
        video_codec: "copy".to_string(),
        audio_codec: audio_codec.to_string(),
        start_time_ticks: q.start_time_ticks,
        max_width: None,
        max_height: None,
        video_bitrate: None,
        // Prefer the explicit AudioBitRate, else fall back to the client's
        // overall MaxStreamingBitrate cap, which was previously ignored.
        audio_bitrate: q
            .audio_bit_rate
            .map(i64::from)
            .or(q.max_streaming_bitrate)
            .and_then(|value| u32::try_from(value).ok()),
        audio_channels: q
            .transcoding_audio_channels
            .or(q.max_audio_channels)
            .and_then(|value| u32::try_from(value).ok()),
        audio_stream_index: None,
        subtitle_stream_index: None,
        burn_subtitle: false,
        subtitle_width: None,
        subtitle_height: None,
        encoding_preset: encoding_opts.encoding_preset,
        source_video_codec: None,
        source_audio_codec,
        hardware_acceleration_type: remux_sdks::remux::HardwareAccelerationType::None,
        vaapi_device: encoding_opts
            .vaapi_device
            .unwrap_or_else(|| "/dev/dri/renderD128".to_string()),
        vaapi_driver: encoding_opts
            .vaapi_driver
            .unwrap_or_default(),
        source_video_range_type: None,
        enable_tonemapping: false,
        enable_vpp_tonemapping: false,
        tonemapping_algorithm: "hable".to_string(),
        tonemapping_desat: 0.0,
        tonemapping_peak: 0.0,
        allow_hevc_encoding: false,
        allow_av1_encoding: false,
        h264_crf: 23,
        h265_crf: 28,
        normalize_audio_loudness: encoding_opts
            .normalize_audio_loudness
            .unwrap_or(false),
    };
    let body = Body::from_stream(crate::playback::engine::start_progressive_transcode(
        params,
    )?);
    // No Content-Disposition: this is a streaming endpoint, and marking it as an
    // attachment made clients treat playback as a download.
    // `/items/{id}/download` is the endpoint that legitimately does that.
    // `Accept-Ranges: none` stays — a live transcode genuinely cannot seek, and
    // it matches the stock Jellyfin contract fixture.
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header(http::header::CONTENT_TYPE, content_type)
        .header(http::header::ACCEPT_RANGES, "none")
        .header(http::header::CACHE_CONTROL, "no-cache, no-store")
        .body(body)
        .expect("valid audio stream response"))
}

/// Whether the client's `Container` list (comma separated) covers the source.
/// An entry must name the source's container, optionally qualified with its
/// audio codec as `container|codec`. A codec alone says nothing about the
/// container (AAC inside Matroska), so it never matches.
fn universal_can_direct_play(
    client_containers: Option<&str>,
    source_container: Option<&remux_sdks::remux::VideoContainer>,
    source_audio_codec: Option<&str>,
) -> bool {
    let (Some(list), Some(container)) = (client_containers, source_container) else {
        return false;
    };
    let container = container.to_string();
    let same_container = |wanted: &str| {
        let wanted = wanted.trim();
        wanted.eq_ignore_ascii_case(&container)
            || matches!(
                (
                    wanted.parse::<remux_sdks::remux::VideoContainer>(),
                    container.parse::<remux_sdks::remux::VideoContainer>()
                ),
                (Ok(a), Ok(b)) if a == b
            )
    };
    list.split(',')
        .any(|entry| match entry.split_once('|') {
            Some((c, codec)) => {
                same_container(c)
                    && source_audio_codec
                        .is_some_and(|a| a.eq_ignore_ascii_case(codec.trim()))
            }
            None => same_container(entry),
        })
}

#[query]
pub struct UniversalAudioQuery {
    pub container: Option<String>,
    #[serde(alias = "playSessionId")]
    pub play_session_id: Option<String>,
    #[serde(alias = "mediaSourceId")]
    pub media_source_id: Option<Uuid>,
}

/// Smallest and largest body a bitrate test may ask for. Jellyfin's range;
/// outside it the request is rejected rather than answered with a different
/// size, because a client divides by the size it asked for.
const BITRATE_TEST_DEFAULT_BYTES: u64 = 102_400;
const BITRATE_TEST_MAX_BYTES: u64 = 100_000_000;
const BITRATE_TEST_CHUNK_BYTES: u64 = 64 * 1024;

/// Bitrate test endpoint - returns a body of the requested size for bandwidth measurement.
///
/// The body is random and streamed in chunks: random so compression on the
/// way (a proxy) cannot shrink it and inflate the measured speed, streamed so
/// the first byte leaves immediately instead of after building the whole body.
#[get("/playback/bitratetest")]
pub async fn playback_bitratetest_sized(
    Query(q): Query<BitrateTestQuery>,
) -> Result<impl IntoResponse> {
    let size = q
        .size
        .unwrap_or(BITRATE_TEST_DEFAULT_BYTES);
    (1..=BITRATE_TEST_MAX_BYTES)
        .contains(&size)
        .then_some(())
        .context_bad_request(&format!(
            "The requested size must be between 1 and {BITRATE_TEST_MAX_BYTES}"
        ))?;
    let body = futures_util::stream::unfold(size, |left| async move {
        if left == 0 {
            return None;
        }
        let len = left.min(BITRATE_TEST_CHUNK_BYTES) as usize;
        let mut chunk = vec![0u8; len];
        rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut chunk);
        Some((
            Ok::<_, io::Error>(bytes::Bytes::from(chunk)),
            left - len as u64,
        ))
    });
    Ok(Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "application/octet-stream")
        .header("Content-Length", size.to_string())
        .header("Content-Encoding", "identity")
        .header("Cache-Control", "no-store")
        .body(Body::from_stream(body))
        .unwrap())
}

#[query]
pub struct BitrateTestQuery {
    pub size: Option<u64>,
}

#[cfg(test)]
mod tests {
    use http::{StatusCode, header::HeaderValue};
    use serde_json::json;

    use super::{
        ClientAudioLimits, NoPlayableSources, SourceAudio, UniversalAudioQuery,
        audio_download_format, stream_lookup_error, universal_direct_play,
    };

    fn flac_source() -> SourceAudio<'static> {
        SourceAudio {
            channels: Some(2),
            container: Some("flac"),
            codec: Some("flac"),
            bitrate: Some(1_085_498),
            sample_rate: Some(44_100),
            bit_depth: Some(16),
        }
    }

    #[test]
    fn mp4_aac_no_longer_400s() {
        // 59 requests across 6 real users hit `400 unsupported audio download
        // combination: container=mp4, codec=aac` because this pair was missing.
        assert_eq!(
            audio_download_format(Some("mp4"), Some("aac")),
            ("mp4", "aac", "audio/mp4")
        );
    }

    #[test]
    fn an_unrecognised_hint_degrades_to_mp3_instead_of_failing() {
        assert_eq!(
            audio_download_format(Some("nonsense"), Some("rubbish")),
            ("mp3", "libmp3lame", "audio/mpeg")
        );
        assert_eq!(
            audio_download_format(None, None),
            ("mp3", "libmp3lame", "audio/mpeg")
        );
    }

    #[test]
    fn known_containers_still_map_to_their_own_encoders() {
        assert_eq!(
            audio_download_format(Some("flac"), None),
            ("flac", "flac", "audio/flac")
        );
        assert_eq!(
            audio_download_format(Some("ogg"), None),
            ("ogg", "libopus", "audio/ogg")
        );
        assert_eq!(
            audio_download_format(Some("WAV"), None),
            ("wav", "pcm_s16le", "audio/wav")
        );
    }

    #[test]
    fn cover_art_does_not_make_a_music_file_look_like_video() {
        use super::probe_is_audio_only;
        use crate::api::{MediaSourceInfo, MediaStream, MediaStreamType};

        let stream = |type_, codec: &str| MediaStream {
            type_: Some(type_),
            codec: Some(codec.to_string()),
            ..Default::default()
        };

        // A tagged FLAC: audio plus an embedded 800x800 mjpeg cover.
        let tagged_music = MediaSourceInfo {
            container: Some("flac".into()),
            media_streams: vec![
                stream(MediaStreamType::Audio, "flac"),
                stream(MediaStreamType::Video, "mjpeg"),
            ],
            ..Default::default()
        };
        assert!(probe_is_audio_only(&tagged_music));

        // A real video is not audio, however it is containerised.
        let video = MediaSourceInfo {
            container: Some("mp4".into()),
            media_streams: vec![
                stream(MediaStreamType::Audio, "aac"),
                stream(MediaStreamType::Video, "h264"),
            ],
            ..Default::default()
        };
        assert!(!probe_is_audio_only(&video));

        // Neither is something with no audio at all.
        let silent = MediaSourceInfo {
            media_streams: vec![stream(MediaStreamType::Video, "mjpeg")],
            ..Default::default()
        };
        assert!(!probe_is_audio_only(&silent));
    }

    #[test]
    fn direct_play_always_advertises_an_audio_content_type() {
        // The byte path reports the source's own type, which for some local
        // files is application/octet-stream — a music client is entitled to
        // audio/* from the audio endpoint.
        use super::audio_content_type_for;
        assert_eq!(audio_content_type_for(Some("flac")).unwrap(), "audio/flac");
        assert_eq!(audio_content_type_for(Some("MP3")).unwrap(), "audio/mpeg");
        // ffprobe reports mp4 audio under its demuxer's full name.
        assert_eq!(
            audio_content_type_for(Some("mov,mp4,m4a,3gp,3g2,mj2")).unwrap(),
            "audio/mp4"
        );
        // Unknown containers keep whatever the byte path reported rather than
        // being mislabelled.
        assert!(audio_content_type_for(Some("something-new")).is_none());
        assert!(audio_content_type_for(None).is_none());
    }

    #[test]
    fn a_client_that_lists_the_source_container_direct_plays() {
        let limits = ClientAudioLimits {
            containers: Some("mp3,aac,flac,wav"),
            ..Default::default()
        };
        assert!(universal_direct_play(&flac_source(), &limits));
    }

    #[test]
    fn a_client_that_cannot_decode_the_source_still_transcodes() {
        let limits = ClientAudioLimits {
            containers: Some("mp3,aac"),
            ..Default::default()
        };
        assert!(!universal_direct_play(&flac_source(), &limits));
    }

    #[test]
    fn a_client_that_declares_nothing_gets_a_transcode() {
        // Matches Jellyfin: an unknown decoder is not a reason to hand over a
        // lossless file.
        for containers in [None, Some(""), Some("  ")] {
            let limits = ClientAudioLimits {
                containers,
                ..Default::default()
            };
            assert!(!universal_direct_play(&flac_source(), &limits));
        }
    }

    #[test]
    fn a_container_pipe_codec_entry_constrains_the_codec_too() {
        // Jellyfin sends entries like `webm|opus`.
        let source = SourceAudio {
            container: Some("webm"),
            codec: Some("vorbis"),
            ..Default::default()
        };
        let limits = ClientAudioLimits {
            containers: Some("mp3,webm|opus"),
            ..Default::default()
        };
        assert!(!universal_direct_play(&source, &limits));

        let opus = SourceAudio {
            codec: Some("opus"),
            ..source
        };
        assert!(universal_direct_play(&opus, &limits));
    }

    #[test]
    fn a_cap_the_source_exceeds_forces_a_transcode() {
        let containers = Some("flac");
        assert!(!universal_direct_play(
            &flac_source(),
            &ClientAudioLimits {
                containers,
                max_bitrate: Some(320_000),
                ..Default::default()
            }
        ));
        assert!(!universal_direct_play(
            &flac_source(),
            &ClientAudioLimits {
                containers,
                max_sample_rate: Some(22_050),
                ..Default::default()
            }
        ));
        assert!(!universal_direct_play(
            &flac_source(),
            &ClientAudioLimits {
                containers,
                max_bit_depth: Some(8),
                ..Default::default()
            }
        ));
    }

    #[test]
    fn an_unknown_source_value_does_not_force_a_needless_transcode() {
        let source = SourceAudio {
            channels: None,
            container: Some("flac"),
            codec: Some("flac"),
            bitrate: None,
            sample_rate: None,
            bit_depth: None,
        };
        assert!(universal_direct_play(
            &source,
            &ClientAudioLimits {
                containers: Some("flac"),
                max_bitrate: Some(320_000),
                max_sample_rate: Some(48_000),
                max_bit_depth: Some(16),
                max_channels: Some(2),
            }
        ));
    }

    #[test]
    fn universal_query_accepts_both_pascal_and_camel_case() {
        // jellyfin-web sends PascalCase; several clients send camelCase.
        let pascal: UniversalAudioQuery = serde_urlencoded::from_str(
            "Container=flac,mp3&TranscodingContainer=mp4&AudioCodec=aac\
             &MaxStreamingBitrate=320000&MaxAudioSampleRate=48000&MaxAudioBitDepth=16\
             &EnableRedirection=true",
        )
        .expect("PascalCase query should deserialize");
        assert_eq!(
            pascal
                .container
                .as_deref(),
            Some("flac,mp3")
        );
        assert_eq!(
            pascal
                .transcoding_container
                .as_deref(),
            Some("mp4")
        );
        assert_eq!(pascal.max_streaming_bitrate, Some(320_000));
        assert_eq!(pascal.max_audio_sample_rate, Some(48_000));
        assert_eq!(pascal.max_audio_bit_depth, Some(16));
        assert_eq!(pascal.enable_redirection, Some(true));

        let camel: UniversalAudioQuery = serde_urlencoded::from_str(
            "transcodingContainer=mp4&audioCodec=aac&maxStreamingBitrate=192000",
        )
        .expect("camelCase query should deserialize");
        assert_eq!(
            camel
                .transcoding_container
                .as_deref(),
            Some("mp4")
        );
        assert_eq!(camel.max_streaming_bitrate, Some(192_000));
    }

    #[test]
    fn an_unresolvable_source_is_a_404_not_a_500() {
        let err = stream_lookup_error(NoPlayableSources::new(uuid::Uuid::nil()).into());
        assert_eq!(err.status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn an_unresolvable_source_stays_a_404_when_it_has_been_given_context() {
        // The failure travels up through several `?`s, so the mapper has to
        // find it by downcast rather than by inspecting the outermost error.
        let err: anyhow::Error =
            NoPlayableSources::with_detail(uuid::Uuid::nil(), "filtered out").into();
        assert!(NoPlayableSources::is_cause_of(&err));
        assert_eq!(stream_lookup_error(err).status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn any_other_failure_is_still_a_500() {
        let err = stream_lookup_error(anyhow::anyhow!("database is on fire"));
        assert_eq!(err.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[test]
    fn playbackinfo_reports_no_compatible_stream_and_omits_it_on_success() {
        let unavailable = crate::api::PlaybackInfoResponse {
            media_sources: vec![],
            play_session_id: Some("session".into()),
            error_code: Some(crate::api::PlaybackErrorCode::NoCompatibleStream),
        };
        let json = serde_json::to_value(&unavailable).unwrap();
        assert_eq!(json["ErrorCode"], "NoCompatibleStream");
        assert_eq!(json["MediaSources"], serde_json::json!([]));

        // The happy path must stay byte-identical to stock Jellyfin, which
        // omits ErrorCode entirely.
        let ok = crate::api::PlaybackInfoResponse {
            media_sources: vec![],
            play_session_id: Some("session".into()),
            error_code: None,
        };
        let json = serde_json::to_value(&ok).unwrap();
        assert!(
            json.get("ErrorCode")
                .is_none(),
            "ErrorCode must be absent, not null, on success"
        );
    }

    use crate::integration_test::{
        AUTH_HEADER, auth_header_with_token, authenticated_server, insert_test_source,
        new_test_server,
    };

    #[tokio::test]
    async fn bitrate_test_returns_exactly_the_requested_size() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        for size in [1usize, 65_536, 65_537, 300_000] {
            let response = server
                .get(&format!("/playback/bitratetest?size={size}"))
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .await;
            response.assert_status_ok();
            assert_eq!(
                response.header(http::header::CONTENT_LENGTH),
                size.to_string()
                    .as_str()
            );
            assert_eq!(
                response
                    .as_bytes()
                    .len(),
                size
            );
        }

        let body = server
            .get("/playback/bitratetest?size=200000")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .await
            .into_bytes();
        assert!(
            body.iter()
                .any(|b| *b != 0),
            "a zero-filled body would compress away on the wire"
        );

        let default = server
            .get("/playback/bitratetest")
            .add_header(http::header::AUTHORIZATION, auth)
            .await;
        default.assert_status_ok();
        assert_eq!(
            default
                .as_bytes()
                .len(),
            102_400
        );
    }

    #[tokio::test]
    async fn bitrate_test_rejects_sizes_it_will_not_serve() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        for size in ["0", "-1", "100000001", "1000000000", "abc"] {
            let response = server
                .get(&format!("/playback/bitratetest?size={size}"))
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .expect_failure()
                .await;
            assert_eq!(
                response.status_code(),
                StatusCode::BAD_REQUEST,
                "size={size}"
            );
        }
    }

    /// A device whose profile carries a `MaxStaticBitrate` gets the release below
    /// it first, whether the profile comes with the request or was stored by
    /// capabilities. A client that sends a different profile later replaces it.
    #[tokio::test]
    async fn a_device_bitrate_ceiling_picks_the_version_that_fits() {
        use crate::integration_test::seed_movie;

        let (server, guard, token) = authenticated_server().await;
        let ctx = &guard.0;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();
        let owner = seed_movie(ctx).await;
        let now = chrono::Utc::now().naive_utc();
        for (name, bitrate) in [("heavy", 50_000_000), ("light", 5_000_000)] {
            let template = insert_test_source(ctx).await;
            let mut probe = template
                .probe_data
                .unwrap();
            probe.bitrate = Some(bitrate);
            let mut release = crate::db::Media {
                title: name.to_string(),
                kind: crate::db::MediaKind::Stream,
                parent_id: Some(owner.id),
                stream_info: template.stream_info,
                probe_data: Some(probe),
                created_at: now,
                updated_at: now,
                ..Default::default()
            };
            release
                .save(&ctx.db)
                .await
                .unwrap();
        }
        sqlx::query("UPDATE media SET streams_refreshed_at = ? WHERE id = ?")
            .bind(chrono::Utc::now().naive_utc() - chrono::Duration::seconds(5))
            .bind(owner.id)
            .execute(&ctx.db)
            .await
            .unwrap();

        let ranked = async |body: serde_json::Value| {
            let resp = server
                .post(&format!("/items/{}/playbackinfo", owner.id))
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .json(&body)
                .await;
            resp.assert_status_ok();
            let body: serde_json::Value = resp.json();
            body["MediaSources"][0]["Bitrate"]
                .as_i64()
                .unwrap()
        };
        let profile = |static_bitrate: Option<i64>| {
            let mut profile = json!({
                "Name": "Remux Client",
                "DirectPlayProfiles": [
                    { "Type": "Video", "Container": "*", "VideoCodec": "*", "AudioCodec": "*" }
                ],
                "TranscodingProfiles": [],
                "CodecProfiles": []
            });
            if let Some(bitrate) = static_bitrate {
                profile["MaxStaticBitrate"] = json!(bitrate);
            }
            profile
        };

        assert_eq!(
            ranked(json!({})).await,
            50_000_000,
            "without a ceiling the heavier release leads"
        );

        // Reported through capabilities, then used by a request that sends no profile.
        server
            .post("/sessions/capabilities/full")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({
                "PlayableMediaTypes": ["Video"],
                "DeviceProfile": profile(Some(8_000_000))
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);
        assert_eq!(ranked(json!({})).await, 5_000_000);

        // Sent with the request itself.
        assert_eq!(
            ranked(json!({ "DeviceProfile": profile(Some(8_000_000)) })).await,
            5_000_000
        );

        // Zero is no ceiling.
        assert_eq!(
            ranked(json!({ "DeviceProfile": profile(Some(0)) })).await,
            50_000_000
        );

        // A later profile without one replaces it: the client has to send it
        // in both places.
        assert_eq!(
            ranked(json!({ "DeviceProfile": profile(None) })).await,
            50_000_000
        );
        assert_eq!(ranked(json!({})).await, 50_000_000);
    }

    async fn device_user(ctx: &crate::AppContext, token: &str) -> uuid::Uuid {
        crate::db::auth::Device::get_by_access_token(&ctx.db, token)
            .await
            .unwrap()
            .unwrap()
            .user_id
    }

    #[test]
    fn universal_direct_plays_only_what_the_client_lists() {
        use remux_sdks::remux::VideoContainer;
        let webm = VideoContainer::Webm;
        let list = Some("mp3,aac,m4a|aac,flac");
        // Container list names neither webm nor opus: transcode.
        assert!(!super::universal_can_direct_play(
            list,
            Some(&webm),
            Some("opus")
        ));
        // A listed codec alone is not enough: AAC inside WebM/Matroska stays
        // unreadable for the client.
        assert!(!super::universal_can_direct_play(
            list,
            Some(&webm),
            Some("aac")
        ));
        assert!(!super::universal_can_direct_play(
            list,
            Some(&VideoContainer::Mkv),
            Some("aac")
        ));
        // Listed by container, and by container|codec pair.
        assert!(super::universal_can_direct_play(
            Some("webm"),
            Some(&webm),
            Some("opus")
        ));
        assert!(super::universal_can_direct_play(
            Some("mp4|aac"),
            Some(&VideoContainer::Mp4),
            Some("AAC")
        ));
        assert!(!super::universal_can_direct_play(
            Some("mp4|aac"),
            Some(&VideoContainer::Mp4),
            Some("alac")
        ));
        assert!(!super::universal_can_direct_play(
            None,
            Some(&webm),
            Some("opus")
        ));
        // Unprobed source: nothing to negotiate on.
        assert!(!super::universal_can_direct_play(list, None, None));
    }

    #[test]
    fn mkv_source_direct_path_accepts_bare_and_copy_mkv_requests() {
        assert!(super::can_serve_mkv_source_directly("mkv", None, false));
        assert!(super::can_serve_mkv_source_directly(
            "mkv",
            Some("copy"),
            false
        ));
        assert!(super::can_serve_mkv_source_directly(
            "matroska",
            Some("COPY"),
            false
        ));
        assert!(!super::can_serve_mkv_source_directly(
            "mkv",
            Some("aac"),
            false
        ));
        assert!(!super::can_serve_mkv_source_directly("mkv", None, true));

        // A copy/copy MP4 request is remuxed as Matroska by FFmpeg, whereas
        // omitting AudioCodec retains its progressive AAC default.
        assert!(super::can_serve_mkv_source_directly(
            "mp4",
            Some("copy"),
            false
        ));
        assert!(!super::can_serve_mkv_source_directly("mp4", None, false));
    }

    #[tokio::test]
    async fn progressive_refuses_uncopyable_audio_when_audio_transcoding_is_disabled() {
        use crate::{
            api::{MediaSourceInfo, MediaStream, MediaStreamType},
            db, stream,
        };

        let (server, guard, token) = authenticated_server().await;
        let fixture = std::env::temp_dir()
            .join(format!("remux-flac-{}.mkv", uuid::Uuid::new_v4()));
        tokio::fs::write(&fixture, b"0123456789abcdef")
            .await
            .unwrap();

        let now = chrono::Utc::now().naive_utc();
        let mut media = db::Media {
            title: "FLAC fixture".to_string(),
            kind: db::MediaKind::Stream,
            stream_info: Some(stream::StreamInfo {
                descriptor: stream::StreamDescriptor::Local(fixture.clone()),
                ..Default::default()
            }),
            probe_data: Some(MediaSourceInfo {
                container: Some(VideoContainer::Mkv),
                media_streams: vec![
                    MediaStream {
                        codec: Some("h264".to_string()),
                        type_: MediaStreamType::Video,
                        index: 0,
                        ..Default::default()
                    },
                    MediaStream {
                        codec: Some("flac".to_string()),
                        type_: MediaStreamType::Audio,
                        index: 1,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        media
            .save(
                &guard
                    .0
                    .db,
            )
            .await
            .unwrap();

        // Remuxing stays allowed, so this reaches the progressive ffmpeg path
        // with audio forced to copy.
        let mut encoding = crate::api::EncodingOptions::default();
        encoding.enable_audio_transcoding = Some(false);
        crate::db::Settings::set_encoding_config(
            &guard
                .0
                .db,
            &encoding,
        )
        .await
        .unwrap();

        let response = server
            .get(&format!(
                "/videos/{}/stream.ts?VideoCodec=copy&AudioCodec=aac",
                media.id,
            ))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth_header_with_token(&token)).unwrap(),
            )
            .expect_failure()
            .await;
        response.assert_status(StatusCode::FORBIDDEN);

        tokio::fs::remove_file(fixture)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn bare_mkv_stream_preserves_range_requests() {
        use crate::{
            api::{MediaSourceInfo, MediaStream, MediaStreamType},
            db, stream,
        };

        let (server, guard, token) = authenticated_server().await;
        let fixture = std::env::temp_dir()
            .join(format!("remux-range-{}.mkv", uuid::Uuid::new_v4()));
        tokio::fs::write(&fixture, b"0123456789abcdef")
            .await
            .unwrap();

        let now = chrono::Utc::now().naive_utc();
        let mut media = db::Media {
            title: "MKV range fixture".to_string(),
            kind: db::MediaKind::Stream,
            stream_info: Some(stream::StreamInfo {
                descriptor: stream::StreamDescriptor::Local(fixture.clone()),
                ..Default::default()
            }),
            probe_data: Some(MediaSourceInfo {
                container: Some(VideoContainer::Mkv),
                media_streams: vec![
                    MediaStream {
                        codec: Some("h264".to_string()),
                        ref_frames: Some(1),
                        type_: MediaStreamType::Video,
                        index: 0,
                        ..Default::default()
                    },
                    MediaStream {
                        codec: Some("aac".to_string()),
                        type_: MediaStreamType::Audio,
                        index: 1,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        media
            .save(
                &guard
                    .0
                    .db,
            )
            .await
            .unwrap();

        let auth = auth_header_with_token(&token);
        let response = server
            .get(&format!("/videos/{}/stream.mkv", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .add_header(http::header::RANGE, HeaderValue::from_static("bytes=4-7"))
            .await;

        response.assert_status(StatusCode::PARTIAL_CONTENT);
        assert_eq!(response.header("content-range"), "bytes 4-7/16");
        assert_eq!(response.header("accept-ranges"), "bytes");

        // Client codec parameters must not override disabled playback processing.
        // The progressive endpoint may serve the original bytes, but an HLS request
        // must fail because redirecting it to raw media changes the requested protocol.
        let mut encoding = crate::api::EncodingOptions::default();
        encoding.enable_remuxing = Some(false);
        encoding.enable_video_transcoding = Some(false);
        encoding.enable_audio_transcoding = Some(false);
        crate::db::Settings::set_encoding_config(
            &guard
                .0
                .db,
            &encoding,
        )
        .await
        .unwrap();

        let playback_info = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "EnableDirectPlay": false,
                "EnableDirectStream": true,
                "EnableTranscoding": true
            }))
            .await;
        playback_info.assert_status_ok();
        playback_info.assert_json_contains(&json!({
            "MediaSources": [{
                "SupportsDirectPlay": true,
                // The unchanged file through the server needs no processing.
                "SupportsDirectStream": true,
                "SupportsTranscoding": false
            }]
        }));
        let playback_body: serde_json::Value = playback_info.json();
        assert!(
            playback_body["MediaSources"][0]
                .get("TranscodingUrl")
                .map_or(true, serde_json::Value::is_null),
            "direct-play-only response must not advertise a transcode URL"
        );

        let forced_play_session_id = "forced-direct-play";
        let transcode_attempt = server
            .get(&format!(
                "/videos/{}/stream.mkv?PlaySessionId={forced_play_session_id}&VideoCodec=h264&AudioCodec=aac",
                media.id,
            ))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .add_header(http::header::RANGE, HeaderValue::from_static("bytes=8-11"))
            .await;
        transcode_attempt.assert_status(StatusCode::PARTIAL_CONTENT);
        assert_eq!(transcode_attempt.header("content-range"), "bytes 8-11/16");

        let forced_hls = server
            .get(&format!(
                "/videos/{}/master.m3u8?PlaySessionId={forced_play_session_id}&MediaSourceId={}&VideoCodec=h264&AudioCodec=aac",
                media.id, media.id,
            ))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .expect_failure()
            .await;
        forced_hls.assert_status(StatusCode::FORBIDDEN);

        // The progressive endpoint ultimately served the original file, so it
        // must correct the client's initial direct-stream decision, and later
        // client reports must not overwrite what the server recorded.
        server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": media.id,
                "MediaSourceId": media.id,
                "PlaySessionId": forced_play_session_id,
                "PlayMethod": "DirectStream"
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);
        assert_eq!(
            guard
                .0
                .sessions
                .get(forced_play_session_id)
                .and_then(|session| session.play_method),
            Some("DirectPlay".to_string())
        );

        server
            .post("/sessions/playing/progress")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": media.id,
                "PlaySessionId": forced_play_session_id,
                "PlayMethod": "Transcode",
                "PositionTicks": 10_000_000
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);
        assert_eq!(
            guard
                .0
                .sessions
                .get(forced_play_session_id)
                .and_then(|session| session.play_method),
            Some("DirectPlay".to_string())
        );

        // Without a server-recorded method, client reports are still clamped
        // to what the user's permissions allow, on start and on progress.
        let client_play_session_id = "client-reported-only";
        server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": media.id,
                "MediaSourceId": media.id,
                "PlaySessionId": client_play_session_id,
                "PlayMethod": "DirectPlay"
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);
        server
            .post("/sessions/playing/progress")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": media.id,
                "PlaySessionId": client_play_session_id,
                "PlayMethod": "Transcode",
                "PositionTicks": 10_000_000
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);
        assert_eq!(
            guard
                .0
                .sessions
                .get(client_play_session_id)
                .and_then(|session| session.play_method),
            Some("DirectPlay".to_string())
        );

        tokio::fs::remove_file(fixture)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn direct_stream_without_play_session_uses_probe_fallback() {
        use crate::integration_test::seed_probe_fallback;

        let (server, guard, token) = authenticated_server().await;
        let fixture =
            seed_probe_fallback(&guard.0, &token, "playbackinfo-session", "h264").await;
        let (owner, rejected) = (&fixture.owner, &fixture.rejected);

        // Infuse omits PlaySessionId and DeviceId, and sends the rejected ID.
        let response = server
            .get(&format!(
                "/videos/{}/stream?MediaSourceId={}&Static=true",
                owner.id, rejected.id
            ))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth_header_with_token(&token)).unwrap(),
            )
            .await;
        response.assert_status_ok();
        assert_eq!(response.text(), "fallback stream");
    }

    #[tokio::test]
    async fn download_without_playback_info_skips_an_error_clip_release() {
        let upstream = httpmock::MockServer::start();
        let mut blocked = upstream.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path("/blocked");
            then.status(307)
                .header("Location", "/static/unavailable_for_legal_reasons.mp4");
        });
        for (path, body) in [
            ("/static/unavailable_for_legal_reasons.mp4", "error clip"),
            ("/release.mkv", "release"),
        ] {
            upstream.mock(|when, then| {
                when.method(httpmock::Method::GET)
                    .path(path);
                then.status(200)
                    .body(body);
            });
        }

        let (server, guard, token) = authenticated_server().await;
        let ctx = &guard.0;
        // An episode with two releases in stored order.
        let item_with = async |imdb: &str, paths: [&str; 2]| {
            let episode = crate::integration_test::seed_episode_with(
                ctx,
                crate::db::ExternalIds {
                    imdb: crate::db::NonEmptyString::try_new(imdb.to_string()).ok(),
                    ..Default::default()
                },
            )
            .await;
            for (idx, path) in paths
                .into_iter()
                .enumerate()
            {
                let mut source = insert_test_source(ctx).await;
                source
                    .stream_info
                    .as_mut()
                    .unwrap()
                    .descriptor =
                    crate::stream::StreamDescriptor::http(upstream.url(path));
                source
                    .save(&ctx.db)
                    .await
                    .unwrap();
                sqlx::query("UPDATE media SET parent_id = ?, idx = ? WHERE id = ?")
                    .bind(episode.id)
                    .bind(idx as i64)
                    .bind(source.id)
                    .execute(&ctx.db)
                    .await
                    .unwrap();
            }
            // Fresh streams: no addon refresh, and both rows count as current.
            sqlx::query("UPDATE media SET streams_refreshed_at = ? WHERE id = ?")
                .bind(chrono::Utc::now().naive_utc() - chrono::Duration::seconds(30))
                .bind(episode.id)
                .execute(&ctx.db)
                .await
                .unwrap();
            episode.id
        };
        let download = async |id: uuid::Uuid| {
            server
                .get(&format!("/items/{id}/download"))
                .add_header(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(&auth_header_with_token(&token)).unwrap(),
                )
                .await
        };

        // The first release now resolves to the clip.
        let episode = item_with("tt0306414", ["/blocked", "/release.mkv"]).await;
        let response = download(episode).await;
        response.assert_status_ok();
        assert_eq!(response.text(), "release");

        // The pick holds for later (Range) requests even once the first
        // release works again, so the client keeps getting the same file.
        blocked.delete();
        upstream.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path("/blocked");
            then.status(200)
                .body("first release");
        });
        let response = download(episode).await;
        response.assert_status_ok();
        assert_eq!(response.text(), "release");

        // A release that doesn't answer the check in time, like a slow
        // debrid resolve, isn't gone and keeps its place.
        upstream.mock(|when, then| {
            when.method(httpmock::Method::GET)
                .path("/slow");
            then.status(200)
                .delay(std::time::Duration::from_secs(6))
                .body("slow release");
        });
        let episode = item_with("tt0000002", ["/slow", "/release.mkv"]).await;
        let response = download(episode).await;
        response.assert_status_ok();
        assert_eq!(response.text(), "slow release");
    }

    #[test]
    fn finamp_ogg_opus_download_format_is_progressive_audio() {
        assert_eq!(
            super::audio_download_format(Some("ogg"), Some("opus")),
            ("ogg", "libopus", "audio/ogg")
        );
    }

    #[test]
    fn a_mismatched_universal_audio_format_falls_back_instead_of_rejecting() {
        // Previously a 400. Rejecting an unrecognised client *hint* broke
        // playback outright; mp3 is a format every client can decode.
        assert_eq!(
            super::audio_download_format(Some("ogg"), Some("aac")),
            ("mp3", "libmp3lame", "audio/mpeg")
        );
    }

    /// A stream URL whose host is only reachable from remux's own network
    /// (here, a bare Docker-style hostname) must never be handed to the
    /// client as a redirect target, even with `http_redirect_stream` enabled —
    /// it falls back to proxying instead.
    #[tokio::test]
    async fn http_redirect_stream_skips_redirect_for_internal_host() {
        use crate::{addons::addon::Addon, stream};
        use chrono::Utc;
        use remux_sdks::{remux::AddonPresetRef, stremio::ResourceType};
        use uuid::Uuid;

        let (server, guard, token) = authenticated_server().await;
        let ctx = &guard.0;
        let now = Utc::now().naive_utc();
        let addon_id = Uuid::new_v4();
        let stream_url = "http://internal-addon-service:1234/movie.mp4";

        let addon = Addon {
            id: addon_id,
            name: "redirect-test-addon-internal".to_string(),
            preset: AddonPresetRef {
                kind: "stremio".to_string(),
                config: serde_json::json!({
                    "manifest_url": "https://example.com/addon/manifest.json"
                })
                .into(),
            },
            resources: vec![ResourceType::Stream],
            types: None,
            enabled: true,
            priority: 0,
            system: false,
            is_default: false,
            http_redirect_stream: true,
            subtitle_extraction: false,
            probe_on_scan: false,
            service_filter: vec![],
            created_at: now,
            updated_at: now,
        };
        addon
            .insert(&ctx.db)
            .await
            .unwrap();

        ctx.addons
            .reload(&ctx.db, &ctx.config)
            .await
            .unwrap();

        let mut media = crate::db::Media {
            title: "Redirect Test Internal".to_string(),
            kind: crate::db::MediaKind::Stream,
            stream_info: Some(stream::StreamInfo {
                descriptor: stream::StreamDescriptor::http(stream_url),
                addon_id: Some(addon_id),
                ..Default::default()
            }),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        media
            .save(&ctx.db)
            .await
            .unwrap();

        let resp = server
            .get(&format!("/videos/{}/stream", media.id))
            .add_query_params([("Static", "true"), ("ApiKey", &token)])
            .expect_failure()
            .await;

        assert_ne!(
            resp.status_code(),
            StatusCode::TEMPORARY_REDIRECT,
            "must not redirect a client to an internal-only host"
        );
    }

    #[tokio::test]
    async fn test_playback_start() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        let resp = server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "VolumeLevel": 100,
                "IsMuted": false,
                "IsPaused": false,
                "RepeatMode": "RepeatNone",
                "MaxStreamingBitrate": 3000000,
                "PositionTicks": 0,
                "PlayMethod": "DirectPlay",
                "PlaySessionId": "test-session-001",
                "MediaSourceId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "CanSeek": true,
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "NowPlayingQueue": [
                    {
                        "Id": "80ce1832bb797ffafaf65059b8b3dc9e",
                        "PlaylistItemId": "playlistItem0"
                    }
                ]
            }))
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_playback_start_minimal_payload() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // Clients may send very minimal payloads
        let resp = server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": "test-session-minimal"
            }))
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_playback_progress() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // Start playback first
        server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": "test-session-progress",
                "PositionTicks": 0
            }))
            .await;

        // Report progress
        let resp = server
            .post("/sessions/playing/progress")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": "test-session-progress",
                "PositionTicks": 300000000,
                "IsPaused": false,
                "IsMuted": false,
                "VolumeLevel": 80,
                "AudioStreamIndex": 1,
                "SubtitleStreamIndex": 0
            }))
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_playback_stopped() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // Start playback
        server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": "test-session-stop",
                "PositionTicks": 0
            }))
            .await;

        // Stop playback
        let resp = server
            .post("/sessions/playing/stopped")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": "test-session-stop",
                "PositionTicks": 500000000
            }))
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_playback_full_lifecycle() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let psid = "test-session-lifecycle";

        // 1. Start
        let resp = server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": psid,
                "PositionTicks": 0,
                "CanSeek": true,
                "PlayMethod": "DirectPlay"
            }))
            .await;
        resp.assert_status(StatusCode::NO_CONTENT);

        // 2. Progress updates
        for ticks in [100_000_000i64, 200_000_000, 500_000_000] {
            let resp = server
                .post("/sessions/playing/progress")
                .add_header(
                    http::header::AUTHORIZATION,
                    HeaderValue::from_str(&auth).unwrap(),
                )
                .json(&json!({
                    "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                    "PlaySessionId": psid,
                    "PositionTicks": ticks,
                    "IsPaused": false,
                    "IsMuted": false
                }))
                .await;
            resp.assert_status(StatusCode::NO_CONTENT);
        }

        // 3. Ping
        let resp = server
            .post(&format!("/sessions/playing/ping?PlaySessionId={}", psid))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;
        resp.assert_status(StatusCode::NO_CONTENT);

        // 4. Stop
        let resp = server
            .post("/sessions/playing/stopped")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": psid,
                "PositionTicks": 600_000_000i64
            }))
            .await;
        resp.assert_status(StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_ping_session() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        let resp = server
            .post("/sessions/playing/ping?PlaySessionId=some-session-id")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_playback_progress_without_start_is_noop() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // Progress with non-existent session should still return 204
        let resp = server
            .post("/sessions/playing/progress")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": "nonexistent-session",
                "PositionTicks": 100000000
            }))
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_playback_stopped_without_start_is_noop() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        let resp = server
            .post("/sessions/playing/stopped")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": "nonexistent-session",
                "PositionTicks": 100000000
            }))
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);
    }

    /// A progressive FFmpeg stream has no HLS job, so `/Sessions` builds its
    /// `TranscodingInfo` from what the endpoint recorded. jellyfin-web labels
    /// the session from it, reading a missing `VideoCodec` as audio-only: a
    /// re-encoded video with copied audio must name its codec, or it shows as
    /// "Remuxing".
    #[tokio::test]
    async fn test_sessions_progressive_video_transcode_is_not_labelled_remux() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let play_session_id = "progressive-video-transcode";

        server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": play_session_id,
                "PlayMethod": "Transcode"
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);
        // What the progressive endpoint records for VideoCodec=h264&AudioCodec=copy.
        guard
            .0
            .sessions
            .record_server_play_method(
                play_session_id,
                crate::playback_session::ServedPlayback::Ffmpeg {
                    video: crate::playback_session::FfmpegTrack::new(
                        &"h264".into(),
                        Some("hevc"),
                    ),
                    audio: crate::playback_session::FfmpegTrack::new(
                        &"copy".into(),
                        Some("aac"),
                    ),
                },
            );

        let resp = server
            .get("/sessions")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;
        resp.assert_status_ok();
        let sessions: Vec<crate::api::SessionInfoDto> = resp.json();
        let session = &sessions[0];
        assert_eq!(
            session
                .play_state
                .as_ref()
                .and_then(|ps| ps
                    .play_method
                    .clone()),
            Some("Transcode".to_string())
        );
        let info = session
            .transcoding_info
            .as_ref()
            .expect("a progressive FFmpeg stream must carry TranscodingInfo");
        assert!(!info.is_video_direct);
        assert!(info.is_audio_direct);
        assert_eq!(
            info.video_codec
                .as_deref(),
            Some("h264")
        );
        assert_eq!(
            info.audio_codec
                .as_deref(),
            Some("aac")
        );
    }

    /// DirectPlay clients (e.g. Plezy) omit PlaySessionId from progress/stopped
    /// reports. The server must fall back to the active session for the device.
    #[tokio::test]
    async fn test_progress_and_stopped_without_play_session_id() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // Start — no PlaySessionId (server generates one internally)
        server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PositionTicks": 0,
                "CanSeek": true,
                "PlayMethod": "DirectPlay"
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);

        // Progress — no PlaySessionId; device-based fallback must find the session
        server
            .post("/sessions/playing/progress")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PositionTicks": 300_000_000i64,
                "IsPaused": false,
                "IsMuted": false
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);

        // Sessions endpoint must reflect the updated position
        let resp = server
            .get("/sessions")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;
        resp.assert_status_ok();
        let sessions: Vec<crate::api::SessionInfoDto> = resp.json();
        let position = sessions[0]
            .play_state
            .as_ref()
            .and_then(|ps| ps.position_ticks);
        assert_eq!(
            position,
            Some(300_000_000),
            "position_ticks must be updated via device fallback"
        );

        // Stopped — also no PlaySessionId
        server
            .post("/sessions/playing/stopped")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PositionTicks": 600_000_000i64
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);

        // Session must be gone after stop
        let resp = server
            .get("/sessions")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;
        resp.assert_status_ok();
        let sessions: Vec<crate::api::SessionInfoDto> = resp.json();
        assert!(
            sessions[0]
                .now_playing_item
                .is_none(),
            "session must have no now_playing_item after stop"
        );
    }

    #[tokio::test]
    async fn test_get_sessions_empty() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        let resp = server
            .get("/sessions")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        resp.assert_status_ok();
        let sessions: Vec<crate::api::SessionInfoDto> = resp.json();
        // One device session exists from the authentication step
        assert_eq!(sessions.len(), 1);
    }

    #[tokio::test]
    async fn test_get_sessions_with_active_session() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // Start a playback session
        let psid = "test-session-get";
        server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": psid,
                "PositionTicks": 0
            }))
            .await;

        // Get all sessions
        let resp = server
            .get("/sessions")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        resp.assert_status_ok();
        let sessions: Vec<crate::api::SessionInfoDto> = resp.json();
        assert_eq!(sessions.len(), 1);
        // id is the device id from the auth header, not the play session id
        assert_eq!(sessions[0].id, Some("test-device".to_string()));
        // now_playing_item is populated for the active playback session
        assert!(
            sessions[0]
                .now_playing_item
                .is_some()
        );
    }

    #[tokio::test]
    async fn test_get_sessions_refreshes_device_metadata_from_auth_header() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = format!(
            "MediaBrowser Client=\"Jellyfin Web\", Device=\"Chrome Laptop\", DeviceId=\"test-device\", Version=\"10.11.0\", Token=\"{}\"",
            token
        );

        let resp = server
            .get("/sessions")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        resp.assert_status_ok();
        let sessions: Vec<crate::api::SessionInfoDto> = resp.json();
        assert_eq!(sessions.len(), 1);
        assert_eq!(
            sessions[0]
                .device_name
                .as_deref(),
            Some("Chrome Laptop")
        );
        assert_eq!(
            sessions[0]
                .client
                .as_deref(),
            Some("Jellyfin Web")
        );
        assert_eq!(
            sessions[0]
                .application_version
                .as_deref(),
            Some("10.11.0")
        );
    }

    #[tokio::test]
    async fn test_playbackinfo_requires_auth() {
        let (server, _ctx) = new_test_server()
            .await
            .unwrap();
        let fake_id = uuid::Uuid::new_v4();

        server
            .post(&format!("/items/{}/playbackinfo", fake_id))
            .expect_failure()
            .json(&json!({}))
            .await
            .assert_status(StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn test_playbackinfo_not_found() {
        let (server, _ctx, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let fake_id = uuid::Uuid::new_v4();

        server
            .post(&format!("/items/{}/playbackinfo", fake_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .expect_failure()
            .json(&json!({}))
            .await
            .assert_status(StatusCode::NOT_FOUND);
    }

    /// Without a device profile the server defaults to direct play.
    #[tokio::test]
    async fn test_playbackinfo_no_profile_returns_direct_play() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_test_source(&guard.0).await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        // When no MediaSourceId is given, the first source Id must equal the item id
        // so Android TV and other clients can resolve the stream from the path parameter.
        resp.assert_json_contains(&json!({
            "MediaSources": [{
                "Id": media.id.simple().to_string(),
                "SupportsTranscoding": true,
                "SupportsDirectPlay": true,
            }]
        }));
    }

    /// A trailer row plays its own URL, like a source that is its own item.
    #[tokio::test]
    async fn a_trailer_plays_its_own_url() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let trailer = crate::integration_test::insert_test_source_of_kind(
            &guard.0,
            crate::db::MediaKind::Trailer,
        )
        .await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", trailer.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        resp.assert_json_contains(&json!({
            "MediaSources": [{
                "Id": trailer.id.simple().to_string(),
                "SupportsDirectPlay": true,
            }]
        }));
    }

    /// A client that changes audio track mid-playback asks PlaybackInfo again
    /// with the item id (the id auto-play handed out for source 0). That must
    /// stay on the release being played, not rank the releases anew, or the
    /// track index chosen for the old release lands on another language.
    #[tokio::test]
    async fn playbackinfo_during_playback_stays_on_the_playing_release() {
        use crate::{
            integration_test::{auth_header_with_token, seed_movie},
            services::stream_service::{StreamService, StreamServiceConfig},
        };

        let (server, guard, token) = authenticated_server().await;
        let ctx = &guard.0;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();
        let owner = seed_movie(ctx).await;
        let now = chrono::Utc::now().naive_utc();
        let mut releases = vec![];
        for name in ["first", "second"] {
            let template = insert_test_source(ctx).await;
            let mut release = crate::db::Media {
                title: name.to_string(),
                kind: crate::db::MediaKind::Stream,
                parent_id: Some(owner.id),
                stream_info: template.stream_info,
                probe_data: template.probe_data,
                created_at: now,
                updated_at: now,
                ..Default::default()
            };
            release
                .save(&ctx.db)
                .await
                .unwrap();
            releases.push(release);
        }
        // Already refreshed, so no refresh drops the releases as stale.
        sqlx::query("UPDATE media SET streams_refreshed_at = ? WHERE id = ?")
            .bind(chrono::Utc::now().naive_utc() - chrono::Duration::seconds(5))
            .bind(owner.id)
            .execute(&ctx.db)
            .await
            .unwrap();
        // The release playing is the one that does not rank first.
        let playing = releases
            .iter()
            .map(|r| r.id)
            .max()
            .unwrap();
        let device = crate::db::auth::Device::get_by_access_token(&ctx.db, &token)
            .await
            .unwrap()
            .unwrap();
        StreamService::new(StreamServiceConfig {
            ctx: ctx.clone(),
            item_id: owner.id,
            requested_id: None,
            show_ungrouped: true,
            stream_filter: None,
            user_id: Some(device.user_id),
        })
        .save_selected_stream("running", &device.id, false, playing, playing);

        let ask = async || {
            let resp = server
                .post(&format!(
                    "/items/{}/playbackinfo?MediaSourceId={}&AudioStreamIndex=1",
                    owner.id, owner.id
                ))
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .json(&json!({}))
                .await;
            resp.assert_status_ok();
            let body: serde_json::Value = resp.json();
            let ids = body["MediaSources"]
                .as_array()
                .unwrap()
                .iter()
                .map(|s| {
                    s["Id"]
                        .as_str()
                        .unwrap()
                        .to_string()
                })
                .collect::<Vec<_>>();
            (
                ids,
                body["PlaySessionId"]
                    .as_str()
                    .unwrap()
                    .to_string(),
            )
        };

        assert_eq!(
            ask()
                .await
                .0[0],
            owner
                .id
                .simple()
                .to_string(),
            "nothing is playing: auto-play lists the best release under the item id"
        );

        server
            .post("/sessions/playing")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({
                "ItemId": owner.id.simple().to_string(),
                "PlaySessionId": "running",
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);
        let playing_ids = vec![
            playing
                .simple()
                .to_string(),
        ];
        let (ids, next_session) = ask().await;
        assert_eq!(ids, playing_ids, "playback is running: stay on its release");

        // The client starts the session the answer named; a second switch
        // (by item id again, or without any id) must still stay on it.
        server
            .post("/sessions/playing")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({
                "ItemId": owner.id.simple().to_string(),
                "PlaySessionId": next_session,
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);
        assert_eq!(
            ask()
                .await
                .0,
            playing_ids,
            "the restarted session keeps the release too"
        );

        server
            .post("/sessions/playing/stopped")
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .json(&json!({
                "ItemId": owner.id.simple().to_string(),
                "PlaySessionId": next_session,
            }))
            .await
            .assert_status(StatusCode::NO_CONTENT);
        assert_eq!(
            ask()
                .await
                .0
                .len(),
            2,
            "playback ended: a fresh play ranks anew"
        );
    }

    /// Switching audio (and subtitles) while watching one title is remembered
    /// as a language, and the next title starts with it — whatever release it
    /// plays and wherever that language sits in its track list.
    #[tokio::test]
    async fn a_chosen_track_language_carries_over_to_the_next_title() {
        use remux_sdks::remux::{MediaStream, MediaStreamType};

        let (server, guard, token) = authenticated_server().await;
        let ctx = &guard.0;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();
        let now = chrono::Utc::now().naive_utc();

        // One movie with a single release, audio tracks in the given order.
        let movie_with = async |title: &str, imdb: &str, languages: [&str; 2]| {
            let mut movie = crate::db::Media {
                title: title.to_string(),
                external_ids: crate::db::ExternalIds {
                    imdb: crate::db::NonEmptyString::try_new(imdb.to_string()).ok(),
                    ..Default::default()
                },
                kind: crate::db::MediaKind::Movie,
                runtime: Some(7200),
                created_at: now,
                updated_at: now,
                ..Default::default()
            };
            movie
                .save(&ctx.db)
                .await
                .unwrap();
            sqlx::query("UPDATE media SET streams_refreshed_at = ? WHERE id = ?")
                .bind(now - chrono::Duration::seconds(5))
                .bind(movie.id)
                .execute(&ctx.db)
                .await
                .unwrap();
            let template = insert_test_source(ctx).await;
            let mut probe = template
                .probe_data
                .clone()
                .unwrap();
            probe
                .media_streams
                .truncate(1);
            for (offset, language) in languages
                .iter()
                .enumerate()
            {
                probe
                    .media_streams
                    .push(MediaStream {
                        codec: Some("aac".to_string()),
                        type_: MediaStreamType::Audio,
                        index: 1 + offset as i64,
                        language: Some(language.to_string()),
                        ..Default::default()
                    });
            }
            let mut release = crate::db::Media {
                title: format!("{title} release"),
                kind: crate::db::MediaKind::Stream,
                parent_id: Some(movie.id),
                stream_info: template.stream_info,
                probe_data: Some(probe),
                created_at: now,
                updated_at: now,
                ..Default::default()
            };
            release
                .save(&ctx.db)
                .await
                .unwrap();
            movie
        };
        let first = movie_with("First", "tt0000001", ["eng", "fra"]).await;
        // The same two languages, the other way round.
        let second = movie_with("Second", "tt0000002", ["fra", "eng"]).await;

        let playback_info = async |movie: &crate::db::Media| {
            let resp = server
                .post(&format!(
                    "/items/{}/playbackinfo?UserId={}",
                    movie.id, "ignored"
                ))
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .json(&json!({}))
                .await;
            resp.assert_status_ok();
            resp.json::<serde_json::Value>()
        };

        let info = playback_info(&first).await;
        assert_eq!(
            info["MediaSources"][0]["DefaultAudioStreamIndex"],
            json!(1),
            "nothing remembered and no preference: the first audio track"
        );
        let psid = info["PlaySessionId"]
            .as_str()
            .unwrap();

        let report = |path: &'static str, audio: i64| {
            let body = json!({
                "ItemId": first.id.simple().to_string(),
                "PlaySessionId": psid,
                "AudioStreamIndex": audio,
                "SubtitleStreamIndex": -1,
            });
            let request = server
                .post(path)
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .json(&body);
            async move {
                request
                    .await
                    .assert_status(StatusCode::NO_CONTENT)
            }
        };
        report("/sessions/playing", 1).await;
        // The client repeating the track it started on is not a choice.
        report("/sessions/playing/progress", 1).await;
        let remembered = async || {
            crate::db::UserMediaState::remembered_languages(
                &ctx.db,
                &device_user(ctx, &token).await,
                &second.id,
            )
            .await
        };
        assert_eq!(
            remembered()
                .await
                .audio,
            None
        );

        // Switching to French while watching is.
        report("/sessions/playing/progress", 2).await;
        assert_eq!(
            remembered()
                .await
                .audio
                .as_deref(),
            Some("fr")
        );

        let info = playback_info(&second).await;
        assert_eq!(
            info["MediaSources"][0]["DefaultAudioStreamIndex"],
            json!(1),
            "French is the first track of the other title's release"
        );
    }

    #[tokio::test]
    async fn test_playbackinfo_minimal() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_test_source(&guard.0).await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "DeviceProfile": {
                    "DirectPlayProfiles": [
                        { "Type": "Video", "Container": "*", "VideoCodec": "*", "AudioCodec": "*" }
                    ],
                    "TranscodingProfiles": [],
                    "CodecProfiles": []
                },
                "EnableDirectPlay": true,
                "EnableTranscoding": false
            }))
            .await;

        resp.assert_status_ok();
        resp.assert_json_contains(&json!({
            "MediaSources": [{
                "Id": media.id.simple().to_string(),
                "Container": "mp4",
                "RunTimeTicks": 100000000,
                "SupportsDirectPlay": true,
                "SupportsTranscoding": true
            }]
        }));
        // Sanity-check bitrate is probed and non-zero (exact value varies by probe).
        let body: serde_json::Value = resp.json();
        assert!(
            body["MediaSources"][0]["Bitrate"]
                .as_i64()
                .unwrap_or(0)
                > 0
        );
    }

    /// A device profile that supports direct play causes the endpoint to return a direct-play response.
    #[tokio::test]
    async fn test_playbackinfo_direct_play_profile() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_test_source(&guard.0).await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "DeviceProfile": {
                    "DirectPlayProfiles": [
                        { "Type": "Video", "Container": "*", "VideoCodec": "*", "AudioCodec": "*" }
                    ],
                    "TranscodingProfiles": [],
                    "CodecProfiles": []
                },
                "EnableDirectPlay": true,
                "EnableTranscoding": false
            }))
            .await;

        resp.assert_status_ok();
        // SupportsTranscoding is always true so the client can re-request for subtitle burn-in.
        // No MediaSourceId in request → source Id must equal the item id.
        resp.assert_json_contains(&json!({
            "MediaSources": [{
                "Id": media.id.simple().to_string(),
                "SupportsDirectPlay": true,
                "SupportsTranscoding": true,
            }]
        }));
    }

    /// When `MaxStreamingBitrate` is present the transcoding URL must include it
    /// so the HLS handler can cap the video bitrate accordingly.
    #[tokio::test]
    async fn test_playbackinfo_max_streaming_bitrate_in_url() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_test_source(&guard.0).await;
        let max_bitrate: i64 = 1_000_000;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({ "MaxStreamingBitrate": max_bitrate }))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        let url = body["MediaSources"][0]["TranscodingUrl"]
            .as_str()
            .expect("TranscodingUrl should be present");
        assert!(
            url.contains(&format!("MaxStreamingBitrate={}", max_bitrate)),
            "TranscodingUrl should contain MaxStreamingBitrate: {}",
            url
        );
    }

    /// The effective bitrate is the minimum of the per-request value and the
    /// device-profile value. Both should appear in the transcoding URL.
    #[tokio::test]
    async fn test_playbackinfo_effective_bitrate_is_minimum() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_test_source(&guard.0).await;

        // Query says 8 Mbps, profile says 4 Mbps → effective should be 4 Mbps.
        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "MaxStreamingBitrate": 8_000_000i64,
                "DeviceProfile": {
                    "MaxStreamingBitrate": 4_000_000i64,
                    "DirectPlayProfiles": [],
                    "TranscodingProfiles": [],
                    "CodecProfiles": []
                }
            }))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        let url = body["MediaSources"][0]["TranscodingUrl"]
            .as_str()
            .expect("TranscodingUrl should be present");
        assert!(
            url.contains("MaxStreamingBitrate=4000000"),
            "effective bitrate should be 4 Mbps (minimum): {}",
            url
        );
    }

    /// Streamyfin's live TV playback sends `maxStreamingBitrate` (and other
    /// fields) as query-string params on the POST, with only `deviceProfile`
    /// in the body — the same split Jellyfin's own obsolete `[FromQuery]`
    /// params support on this endpoint. The device profile alone declares an
    /// effectively unbounded bitrate (Streamyfin's real profile does this),
    /// so the query param must not be silently dropped.
    #[tokio::test]
    async fn test_playbackinfo_query_param_bitrate_applies_for_live_tv() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media =
            insert_test_source_of_kind(&guard.0, crate::db::MediaKind::TvChannel).await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .add_query_params([("maxStreamingBitrate", "2000000")])
            .json(&json!({
                "DeviceProfile": {
                    "MaxStreamingBitrate": 999_999_999i64,
                    "DirectPlayProfiles": [],
                    "TranscodingProfiles": [],
                    "CodecProfiles": []
                }
            }))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        let url = body["MediaSources"][0]["TranscodingUrl"]
            .as_str()
            .expect("TranscodingUrl should be present");
        assert!(
            url.contains("MaxStreamingBitrate=2000000"),
            "query-param bitrate must not be dropped in favour of the profile's: {}",
            url
        );
    }

    /// A camelCase body (as Streamyfin/MPV send it) with a 2 Mbps cap must force a
    /// transcode of an 8 Mbps source even when the profile declares an
    /// effectively unbounded bitrate and can direct play the container/codecs.
    #[tokio::test]
    async fn test_playbackinfo_camelcase_body_cap_forces_transcode() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_test_source(&guard.0).await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "deviceProfile": {
                    "Name": "1. MPV",
                    "MaxStaticBitrate": 999_999_999i64,
                    "MaxStreamingBitrate": 999_999_999i64,
                    "CodecProfiles": [],
                    "DirectPlayProfiles": [{
                        "Type": "Video",
                        "Container": "mp4,mkv",
                        "VideoCodec": "h264,hevc",
                        "AudioCodec": "aac,mp3"
                    }],
                    "TranscodingProfiles": [{
                        "Type": "Video",
                        "Context": "Streaming",
                        "Protocol": "hls",
                        "Container": "ts",
                        "VideoCodec": "h264,hevc",
                        "AudioCodec": "aac,mp3,ac3,dts",
                        "MaxAudioChannels": "6"
                    }],
                    "SubtitleProfiles": []
                },
                "isPlayback": true,
                "autoOpenLiveStream": true,
                "maxStreamingBitrate": 2_000_000i64,
                "audioStreamIndex": 0
            }))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        let source = &body["MediaSources"][0];
        assert_eq!(source["SupportsDirectPlay"], false, "{source}");
        assert_eq!(source["SupportsDirectStream"], false, "{source}");
        let url = source["TranscodingUrl"]
            .as_str()
            .expect("TranscodingUrl should be present");
        assert!(url.contains("MaxStreamingBitrate=2000000"), "{url}");
    }

    /// The Remux web client's profile: it direct plays mp4/mov/webm/mkv and
    /// asks for HLS in TS segments when it has to transcode.
    fn web_client_profile() -> serde_json::Value {
        json!({
            "Name": "Remux Web",
            "MaxStreamingBitrate": 120_000_000i64,
            "DirectPlayProfiles": [
                {
                    "Type": "Video",
                    "Container": "mp4,m4v,mov",
                    "VideoCodec": "h264,hevc,av1,vp9",
                    "AudioCodec": "aac,mp3,opus,flac,ac3,eac3"
                },
                {
                    "Type": "Video",
                    "Container": "webm",
                    "VideoCodec": "vp8,vp9,av1",
                    "AudioCodec": "opus,vorbis"
                },
                {
                    "Type": "Video",
                    "Container": "mkv",
                    "VideoCodec": "h264,hevc,av1,vp9",
                    "AudioCodec": "aac,mp3,opus,flac,ac3,eac3"
                }
            ],
            "TranscodingProfiles": [{
                "Type": "Video",
                "Context": "Streaming",
                "Protocol": "hls",
                "Container": "ts",
                "VideoCodec": "h264",
                "AudioCodec": "aac"
            }],
            "CodecProfiles": [],
            "SubtitleProfiles": []
        })
    }

    async fn playback_info(
        server: &axum_test::TestServer,
        token: &str,
        item_id: uuid::Uuid,
        profile: serde_json::Value,
    ) -> serde_json::Value {
        server
            .post(&format!("/items/{item_id}/playbackinfo"))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth_header_with_token(token)).unwrap(),
            )
            .json(&json!({ "DeviceProfile": profile }))
            .await
            .json::<serde_json::Value>()
    }

    /// A raw MPEG-TS stream is not an HLS playlist. The web client's transcoding
    /// container is "ts" (HLS segments), which used to match a live source in
    /// "ts" and turn the copy-copy remux into a "direct play" of the raw
    /// stream, one a browser cannot play and the device's direct-play
    /// profiles do not list.
    #[tokio::test]
    async fn live_ts_source_is_not_direct_played_by_a_browser() {
        let (server, guard, token) = authenticated_server().await;
        let media = crate::integration_test::insert_test_source_with_container(
            &guard.0,
            crate::db::MediaKind::TvChannel,
            VideoContainer::Ts,
        )
        .await;

        let body = playback_info(&server, &token, media.id, web_client_profile()).await;
        let source = &body["MediaSources"][0];
        assert_eq!(source["SupportsDirectPlay"], false, "{source}");
        assert!(
            source["TranscodingUrl"]
                .as_str()
                .is_some(),
            "a TS source must come back as an HLS transcode: {source}"
        );
    }

    /// A Dispatcharr channel URL names no `.m3u8` but redirects to a playlist
    /// with relative segment URLs. On a host only we reach, the browser can't
    /// open it, and proxied its segments would resolve against our URL, so it
    /// is remuxed into our own HLS.
    #[tokio::test]
    async fn a_live_hls_source_the_client_cannot_reach_is_remuxed_to_hls() {
        let (server, guard, token) = authenticated_server().await;
        // A loopback host stands in for a tailnet one: both are internal, and
        // the cached probe is only reused while the source answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap();
        let addr = listener
            .local_addr()
            .unwrap();
        tokio::spawn(async move {
            let app = axum::Router::new().fallback(|| async { "#EXTM3U\n" });
            axum::serve(listener, app)
                .await
                .unwrap();
        });
        let url = format!("http://{addr}/proxy/ts/stream/abc?output_format=hls");
        let mut media = crate::integration_test::insert_test_source_with_container(
            &guard.0,
            crate::db::MediaKind::TvChannel,
            VideoContainer::Other("hls".to_string()),
        )
        .await;
        media.stream_info = Some(crate::stream::StreamInfo {
            descriptor: crate::stream::StreamDescriptor::http(url),
            ..Default::default()
        });
        media
            .save(
                &guard
                    .0
                    .db,
            )
            .await
            .unwrap();

        let body = playback_info(&server, &token, media.id, web_client_profile()).await;
        let source = &body["MediaSources"][0];
        assert_eq!(source["SupportsDirectPlay"], false, "{source}");
        let transcoding_url = source["TranscodingUrl"]
            .as_str()
            .unwrap_or_default();
        assert!(
            transcoding_url.contains("/master.m3u8")
                && transcoding_url.contains("VideoCodec=copy"),
            "{source}"
        );
    }

    /// The same profile still direct plays a source it lists.
    #[tokio::test]
    async fn mp4_h264_aac_source_still_direct_plays_in_a_browser() {
        let (server, guard, token) = authenticated_server().await;
        let media = insert_test_source(&guard.0).await;

        let body = playback_info(&server, &token, media.id, web_client_profile()).await;
        let source = &body["MediaSources"][0];
        assert_eq!(source["SupportsDirectPlay"], true, "{source}");
        assert!(source["TranscodingUrl"].is_null(), "{source}");
    }

    /// A native player that lists ts in its direct-play profiles keeps
    /// playing the raw stream directly.
    #[tokio::test]
    async fn live_ts_source_still_direct_plays_when_the_device_lists_ts() {
        let (server, guard, token) = authenticated_server().await;
        let media = crate::integration_test::insert_test_source_with_container(
            &guard.0,
            crate::db::MediaKind::TvChannel,
            VideoContainer::Ts,
        )
        .await;
        let mut profile = web_client_profile();
        profile["Name"] = json!("MPV");
        profile["DirectPlayProfiles"] = json!([{
            "Type": "Video",
            "Container": "mp4,mkv,ts",
            "VideoCodec": "h264,hevc",
            "AudioCodec": "aac,mp3,ac3"
        }]);

        let body = playback_info(&server, &token, media.id, profile).await;
        let source = &body["MediaSources"][0];
        assert_eq!(source["SupportsDirectPlay"], true, "{source}");
    }

    /// The passthrough is only for the playlists ffmpeg refuses by mistake
    /// (`is_rejected_master_playlist`): a live playlist that is simply
    /// unreachable still fails, here rather than later in the player.
    #[tokio::test]
    async fn a_live_hls_playlist_that_cannot_be_reached_still_fails() {
        let (server, guard, token) = authenticated_server().await;
        let db = &guard
            .0
            .db;
        // `.example` never resolves.
        let playlist = "https://live.example/channel/master.m3u8";
        let mut channel = crate::db::Media {
            title: "Unreachable Channel".to_string(),
            kind: crate::db::MediaKind::TvChannel,
            ..Default::default()
        };
        channel
            .save(db)
            .await
            .unwrap();
        let mut stream = crate::db::Media {
            title: "720p".to_string(),
            kind: crate::db::MediaKind::Stream,
            parent_id: Some(channel.id),
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::http(playlist),
                ..Default::default()
            }),
            ..Default::default()
        };
        stream
            .save(db)
            .await
            .unwrap();

        server
            .post(&format!("/items/{}/playbackinfo", channel.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth_header_with_token(&token)).unwrap(),
            )
            .json(&json!({ "DeviceProfile": web_client_profile() }))
            .expect_failure()
            .await
            .assert_status(StatusCode::INTERNAL_SERVER_ERROR);

        // Played statically, which only a passthrough source is, a live HLS
        // playlist is a redirect: proxied, its relative variant and segment
        // URLs would resolve against our own URL.
        let resp = server
            .get(&format!(
                "/videos/{}/stream?Static=true&ApiKey={token}",
                channel.id
            ))
            .expect_failure()
            .await;
        resp.assert_status(StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(resp.header("location"), playlist);
    }

    /// `enable_direct_play: false` must force transcoding even with a matching
    /// direct-play profile.
    #[tokio::test]
    async fn test_playbackinfo_force_transcode_when_direct_play_disabled() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_test_source(&guard.0).await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "EnableDirectPlay": false,
                "DeviceProfile": {
                    "DirectPlayProfiles": [
                        { "Type": "Video", "Container": "*" }
                    ],
                    "TranscodingProfiles": [],
                    "CodecProfiles": []
                }
            }))
            .await;

        resp.assert_status_ok();
        resp.assert_json_contains(&json!({
            "MediaSources": [{ "SupportsTranscoding": true }]
        }));
    }

    #[tokio::test]
    async fn test_playbackinfo_accepts_pgs_aliases_for_selected_subtitle() {
        use crate::api::{MediaSourceInfo, MediaStream, MediaStreamType};

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let now = chrono::Utc::now().naive_utc();
        let addon_id = insert_extraction_addon(&guard.0).await;

        let mut media = crate::db::Media {
            title: "PGS Alias Test".to_string(),
            kind: crate::db::MediaKind::Stream,
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::Local(
                    "test-fixture.mkv".into(),
                ),
                addon_id: Some(addon_id),
                ..Default::default()
            }),
            probe_data: Some(MediaSourceInfo {
                container: Some("mkv".to_string()),
                default_subtitle_stream_index: Some(2),
                media_streams: vec![
                    MediaStream {
                        codec: Some("h264".to_string()),
                        ref_frames: Some(1),
                        type_: MediaStreamType::Video,
                        index: 0,
                        width: Some(1920),
                        height: Some(1080),
                        ..Default::default()
                    },
                    MediaStream {
                        codec: Some("aac".to_string()),
                        type_: MediaStreamType::Audio,
                        index: 1,
                        ..Default::default()
                    },
                    MediaStream {
                        codec: Some("hdmv_pgs_subtitle".to_string()),
                        type_: MediaStreamType::Subtitle,
                        index: 2,
                        is_text_subtitle_stream: false,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        media
            .save(
                &guard
                    .0
                    .db,
            )
            .await
            .expect("save media");

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "SubtitleStreamIndex": 2,
                "DeviceProfile": {
                    "DirectPlayProfiles": [
                        { "Type": "Video", "Container": "*", "VideoCodec": "*", "AudioCodec": "*" }
                    ],
                    "SubtitleProfiles": [
                        { "Format": "pgs", "Method": "External" }
                    ],
                    "TranscodingProfiles": [],
                    "CodecProfiles": []
                }
            }))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        let source = &body["MediaSources"][0];
        let delivery_url = source["MediaStreams"][2]["DeliveryUrl"]
            .as_str()
            .expect("subtitle delivery url");
        let reasons = source["TranscodingReasons"]
            .as_array()
            .cloned()
            .unwrap_or_default();

        assert!(
            delivery_url.contains("/Stream.sup?"),
            "expected PGS alias to map to SUP delivery, got {delivery_url}"
        );
        assert!(
            !reasons
                .iter()
                .any(|r| r.as_str() == Some("SubtitleCodecNotSupported")),
            "PGS alias should not force subtitle transcode: {reasons:?}"
        );
    }

    /// Response always contains a `PlaySessionId`.
    #[tokio::test]
    async fn test_playbackinfo_has_play_session_id() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_test_source(&guard.0).await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert!(
            body["PlaySessionId"]
                .as_str()
                .is_some_and(|s| !s.is_empty()),
            "PlaySessionId must be present and non-empty"
        );
    }

    /// When MediaSourceId in the request body equals the item id (Android TV auto-play pattern),
    /// source[0].Id must still equal the item id — not the internal source UUID.
    #[tokio::test]
    async fn test_playbackinfo_media_source_id_equals_item_id() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_test_source(&guard.0).await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            // Android TV sends MediaSourceId == the item id for auto-play
            .json(&json!({ "MediaSourceId": media.id.simple().to_string() }))
            .await;

        resp.assert_status_ok();
        resp.assert_json_contains(&json!({
            "MediaSources": [{
                "Id": media.id.simple().to_string(),
            }]
        }));
    }

    /// When a real specific MediaSourceId is provided (different from the item id),
    /// source[0].Id must equal that source's UUID — not the item id — so the client
    /// can send it back on subsequent requests to resolve the correct stream.
    #[tokio::test]
    async fn test_playbackinfo_specific_media_source_id_preserved() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        // insert_test_source creates a Stream which is already its own source
        let source = insert_test_source(&guard.0).await;

        // Request using just the item id (no MediaSourceId) — source Id will be item id.
        let resp_no_sid = server
            .post(&format!("/items/{}/playbackinfo", source.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;
        resp_no_sid.assert_status_ok();
        let body: serde_json::Value = resp_no_sid.json();
        // Without MediaSourceId the server overrides source[0].Id to the item id.
        assert_eq!(
            body["MediaSources"][0]["Id"]
                .as_str()
                .unwrap(),
            source
                .id
                .simple()
                .to_string(),
            "source Id should equal item id when no MediaSourceId given"
        );

        // Now request with MediaSourceId == item id (Android TV pattern) — same result.
        let resp_with_sid = server
            .post(&format!("/items/{}/playbackinfo", source.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({ "MediaSourceId": source.id.simple().to_string() }))
            .await;
        resp_with_sid.assert_status_ok();
        let body2: serde_json::Value = resp_with_sid.json();
        assert_eq!(
            body2["MediaSources"][0]["Id"]
                .as_str()
                .unwrap(),
            source
                .id
                .simple()
                .to_string(),
            "source Id must equal item id when MediaSourceId == item id (Android TV)"
        );
    }

    /// A Movie with two Stream children and a specific MediaSourceId:
    /// - must return exactly one source
    /// - source Id must equal the requested MediaSourceId (never the other stream's id)
    /// - ETag must also match
    ///
    /// Without MediaSourceId, first source Id must equal the item (Movie) id.
    /// Both paths exercise the unconditional id-stamp that prevents probe fallback
    /// from leaking the fallback stream's UUID to the client.
    #[tokio::test]
    async fn test_playbackinfo_source_id_never_leaks_fallback_id() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let ctx = &guard.0;
        let now = chrono::Utc::now().naive_utc();

        use crate::{
            api::{MediaSourceInfo, MediaStream, MediaStreamType},
            db,
        };

        let make_probe = || MediaSourceInfo {
            container: Some("mp4".to_string()),
            bitrate: Some(8_000_000),
            run_time_ticks: Some(100_000_000),
            media_streams: vec![
                MediaStream {
                    codec: Some("h264".to_string()),
                    ref_frames: Some(1),
                    type_: MediaStreamType::Video,
                    index: 0,
                    width: Some(1920),
                    height: Some(1080),
                    ..Default::default()
                },
                MediaStream {
                    codec: Some("aac".to_string()),
                    type_: MediaStreamType::Audio,
                    index: 1,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let mut movie = db::Media {
            title: "Test Track".to_string(),
            kind: db::MediaKind::Track,
            external_ids: db::ExternalIds {
                youtube_id: Some("test_track_id".to_string()),
                ..Default::default()
            },
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        movie
            .save(&ctx.db)
            .await
            .expect("save track");

        // Mark streams as already-refreshed so refresh_streams exits via the
        // TTL fast-path and never sets streams_refreshed_at to CURRENT_TIMESTAMP
        // (second-granularity). Without this, a second boundary crossed in slow
        // CI would make the staleness filter drop the test streams.
        sqlx::query("UPDATE media SET streams_refreshed_at = ? WHERE id = ?")
            .bind(now)
            .bind(movie.id)
            .execute(&ctx.db)
            .await
            .expect("set streams_refreshed_at");

        let fixture_a = tempfile::NamedTempFile::new().unwrap();
        let fixture_b = tempfile::NamedTempFile::new().unwrap();
        let mut source_a = db::Media {
            title: "1080p".to_string(),
            kind: db::MediaKind::Stream,
            parent_id: Some(movie.id),
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::Local(
                    fixture_a
                        .path()
                        .to_owned(),
                ),
                ..Default::default()
            }),
            probe_data: Some(make_probe()),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        source_a
            .save(&ctx.db)
            .await
            .expect("save source_a");

        let mut source_b = db::Media {
            title: "720p".to_string(),
            kind: db::MediaKind::Stream,
            parent_id: Some(movie.id),
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::Local(
                    fixture_b
                        .path()
                        .to_owned(),
                ),
                ..Default::default()
            }),
            probe_data: Some(make_probe()),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        source_b
            .save(&ctx.db)
            .await
            .expect("save source_b");

        // Specific source requested: must return exactly one source with that id.
        let resp = server
            .post(&format!("/items/{}/playbackinfo", movie.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({ "MediaSourceId": source_a.id.simple().to_string() }))
            .await;
        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"]
                .as_array()
                .unwrap()
                .len(),
            1,
            "specific source requested: must return exactly one MediaSource"
        );
        assert_eq!(
            body["MediaSources"][0]["Id"]
                .as_str()
                .unwrap(),
            source_a
                .id
                .simple()
                .to_string(),
            "Id must equal the requested MediaSourceId, not source_b's id"
        );
        assert_eq!(
            body["MediaSources"][0]["ETag"]
                .as_str()
                .unwrap(),
            source_a
                .id
                .simple()
                .to_string(),
            "ETag must equal the requested MediaSourceId"
        );

        // No MediaSourceId: first source Id must equal the Movie id.
        let resp2 = server
            .post(&format!("/items/{}/playbackinfo", movie.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;
        resp2.assert_status_ok();
        let body2: serde_json::Value = resp2.json();
        assert_eq!(
            body2["MediaSources"][0]["Id"]
                .as_str()
                .unwrap(),
            movie
                .id
                .simple()
                .to_string(),
            "without MediaSourceId, first source Id must equal the item id, not a stream's id"
        );
        assert_eq!(
            body2["MediaSources"][0]["ETag"]
                .as_str()
                .unwrap(),
            movie
                .id
                .simple()
                .to_string(),
            "without MediaSourceId, ETag must equal the item id"
        );
    }

    #[tokio::test]
    async fn test_kill_active_encodings_no_session_is_noop() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        let resp = server
            .delete("/videos/activeencodings?DeviceId=test-device&PlaySessionId=nonexistent-session")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn test_kill_active_encodings_with_live_session_returns_204() {
        let (server, _guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let psid = "kill-test-session";

        server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": "80ce1832bb797ffafaf65059b8b3dc9e",
                "PlaySessionId": psid,
                "PositionTicks": 0
            }))
            .await;

        let resp = server
            .delete(&format!(
                "/videos/activeencodings?DeviceId=test-device&PlaySessionId={}",
                psid
            ))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await;

        resp.assert_status(StatusCode::NO_CONTENT);
    }

    // ── User preference tests ──────────────────────────────────────────────────

    /// Full UserConfiguration JSON with sensible defaults. Merge in per-test
    /// overrides before posting to `/users/{id}/configuration`.
    fn default_user_config() -> serde_json::Value {
        json!({
            "PlayDefaultAudioTrack": true,
            "DisplayMissingEpisodes": false,
            "SubtitleMode": "Default",
            "EnableLocalPassword": false,
            "HidePlayedInLatest": true,
            "RememberAudioSelections": true,
            "RememberSubtitleSelections": true,
            "EnableNextEpisodeAutoPlay": true,
            "DisplayCollectionsView": false
        })
    }

    /// Merge `overrides` into `default_user_config()`.
    fn user_config_with(overrides: serde_json::Value) -> serde_json::Value {
        let mut base = default_user_config();
        if let (Some(base_obj), Some(ov_obj)) =
            (base.as_object_mut(), overrides.as_object())
        {
            for (k, v) in ov_obj {
                base_obj.insert(k.clone(), v.clone());
            }
        }
        base
    }

    /// Build a Stream source with Dutch (index 1) and English (index 2) audio tracks.
    async fn insert_multilang_source(ctx: &crate::AppContext) -> crate::db::Media {
        use crate::{
            api::{MediaSourceInfo, MediaStream, MediaStreamType},
            db,
        };
        let now = chrono::Utc::now().naive_utc();
        let probe = MediaSourceInfo {
            container: Some("mp4".to_string()),
            bitrate: Some(8_000_000),
            run_time_ticks: Some(100_000_000),
            media_streams: vec![
                MediaStream {
                    codec: Some("h264".to_string()),
                    ref_frames: Some(1),
                    type_: MediaStreamType::Video,
                    index: 0,
                    width: Some(1920),
                    height: Some(1080),
                    ..Default::default()
                },
                MediaStream {
                    codec: Some("aac".to_string()),
                    type_: MediaStreamType::Audio,
                    index: 1,
                    language: Some("nl".to_string()),
                    ..Default::default()
                },
                MediaStream {
                    codec: Some("aac".to_string()),
                    type_: MediaStreamType::Audio,
                    index: 2,
                    language: Some("en".to_string()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut media = db::Media {
            title: "Multilang Test".to_string(),
            kind: db::MediaKind::Stream,
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::Local(
                    "test-fixture-multilang.mp4".into(),
                ),
                ..Default::default()
            }),
            probe_data: Some(probe),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        media
            .save(&ctx.db)
            .await
            .expect("insert_multilang_source failed");
        media
    }

    /// `AudioLanguagePreference = "nl"` → Dutch track (index 1) selected as default.
    #[tokio::test]
    async fn test_audio_language_preference_selects_matching_track() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_multilang_source(&guard.0).await;

        let me: serde_json::Value = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await
            .json();
        let user_id = me["Id"]
            .as_str()
            .unwrap();

        server
            .post(&format!("/users/{}/configuration", user_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&user_config_with(
                json!({ "AudioLanguagePreference": "nl", "PlayDefaultAudioTrack": false }),
            ))
            .await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"][0]["DefaultAudioStreamIndex"].as_i64(),
            Some(1),
            "Dutch track (index 1) should be selected when AudioLanguagePreference=nl"
        );
    }

    /// `AudioLanguagePreference` set to a language not present in the source
    /// → nothing matches and no stream is flagged default, so
    /// `DefaultAudioStreamIndex` is the first audio track, as in Jellyfin.
    #[tokio::test]
    async fn test_audio_language_preference_no_match_falls_back_to_first_audio() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_multilang_source(&guard.0).await;

        let me: serde_json::Value = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await
            .json();
        let user_id = me["Id"]
            .as_str()
            .unwrap();

        server
            .post(&format!("/users/{}/configuration", user_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&user_config_with(
                json!({ "AudioLanguagePreference": "de" }),
            ))
            .await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"][0]["DefaultAudioStreamIndex"].as_i64(),
            Some(1),
            "With no German track present and no stream flagged default, the first audio track is the default"
        );
    }

    /// PlayDefaultAudioTrack=true selects the audio track whose language
    /// matches the item's `original_language` from DB metadata, even when it
    /// is not the container's first track (Dutch here, index 1).
    #[tokio::test]
    async fn test_play_default_audio_track_uses_original_language() {
        use crate::{
            api::{MediaSourceInfo, MediaStream, MediaStreamType},
            db,
        };
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);

        // Build a media item whose original_language is "en" but whose first
        // audio track is Dutch — the server must pick English (index 2).
        let now = chrono::Utc::now().naive_utc();
        let probe = MediaSourceInfo {
            container: Some("mp4".to_string()),
            bitrate: Some(8_000_000),
            run_time_ticks: Some(100_000_000),
            media_streams: vec![
                MediaStream {
                    codec: Some("h264".to_string()),
                    ref_frames: Some(1),
                    type_: MediaStreamType::Video,
                    index: 0,
                    width: Some(1920),
                    height: Some(1080),
                    ..Default::default()
                },
                MediaStream {
                    codec: Some("aac".to_string()),
                    type_: MediaStreamType::Audio,
                    index: 1,
                    language: Some("nl".to_string()),
                    ..Default::default()
                },
                MediaStream {
                    codec: Some("aac".to_string()),
                    type_: MediaStreamType::Audio,
                    index: 2,
                    language: Some("en".to_string()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut media = db::Media {
            title: "Original Lang Test".to_string(),
            kind: db::MediaKind::Stream,
            original_language: Some("en".to_string()),
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::Local(
                    "test-fixture-orig-lang.mp4".into(),
                ),
                ..Default::default()
            }),
            probe_data: Some(probe),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        media
            .save(
                &guard
                    .0
                    .db,
            )
            .await
            .expect("insert media failed");

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"][0]["DefaultAudioStreamIndex"].as_i64(),
            Some(2),
            "PlayDefaultAudioTrack=true should select the track matching original_language=en (index 2)"
        );
    }

    /// An episode without its own original_language inherits the series' for PlayDefaultAudioTrack.
    #[tokio::test]
    async fn test_play_default_audio_track_inherits_series_original_language() {
        use crate::{
            api::{MediaSourceInfo, MediaStream, MediaStreamType},
            db,
        };
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let ctx = &guard.0;
        let now = chrono::Utc::now().naive_utc();

        let episode = crate::integration_test::seed_episode(ctx).await;
        sqlx::query("UPDATE media SET original_language = 'en' WHERE id = ?")
            .bind(episode.grandparent_id)
            .execute(&ctx.db)
            .await
            .expect("set series original_language");
        // Mark streams fresh so refresh_streams doesn't replace the fixture source.
        sqlx::query("UPDATE media SET streams_refreshed_at = ? WHERE id = ?")
            .bind(now - chrono::Duration::seconds(30))
            .bind(episode.id)
            .execute(&ctx.db)
            .await
            .expect("set streams_refreshed_at");

        // French is the container default; English is the series' language.
        let probe = MediaSourceInfo {
            container: Some(VideoContainer::Mp4),
            media_streams: vec![
                MediaStream {
                    type_: MediaStreamType::Audio,
                    index: 0,
                    language: Some("fre".to_string()),
                    is_default: true,
                    ..Default::default()
                },
                MediaStream {
                    type_: MediaStreamType::Audio,
                    index: 1,
                    language: Some("eng".to_string()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut source = db::Media {
            title: "1080p".to_string(),
            kind: db::MediaKind::Stream,
            parent_id: Some(episode.id),
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::Local(
                    "test-fixture-episode-orig-lang.mp4".into(),
                ),
                ..Default::default()
            }),
            probe_data: Some(probe),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        source
            .save(&ctx.db)
            .await
            .expect("save source");

        let resp = server
            .post(&format!("/items/{}/playbackinfo", episode.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;
        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"][0]["DefaultAudioStreamIndex"].as_i64(),
            Some(1),
            "PlaybackInfo"
        );

        let resp = server
            .get(&format!("/items/{}", episode.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .add_query_params(&[("Fields", "MediaSources")])
            .await;
        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"][0]["DefaultAudioStreamIndex"].as_i64(),
            Some(1),
            "item details"
        );
    }

    /// After reporting progress with `AudioStreamIndex=2`, the next PlaybackInfo
    /// request should recall that selection as `DefaultAudioStreamIndex`.
    #[tokio::test]
    async fn test_remember_audio_selections_recalls_saved_track() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_multilang_source(&guard.0).await;
        // The index is saved with the release this play session's PlaybackInfo
        // answer selected, as a client plays it.
        let info: serde_json::Value = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await
            .json();
        let psid = info["PlaySessionId"]
            .as_str()
            .expect("PlaySessionId")
            .to_string();

        server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": media.id.simple().to_string(),
                "PlaySessionId": psid,
                "PositionTicks": 0
            }))
            .await;

        server
            .post("/sessions/playing/progress")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": media.id.simple().to_string(),
                "PlaySessionId": psid,
                "PositionTicks": 100_000_000i64,
                "AudioStreamIndex": 2
            }))
            .await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"][0]["DefaultAudioStreamIndex"].as_i64(),
            Some(2),
            "Saved audio selection (index 2) should be recalled as DefaultAudioStreamIndex"
        );
    }

    /// A remembered track index belongs to the release it was played on. Another
    /// release of the same episode with a different track order gets its
    /// original-language default instead of the language at that index.
    #[tokio::test]
    async fn remembered_audio_index_stays_with_its_release() {
        use crate::{
            api::{MediaSourceInfo, MediaStream, MediaStreamType},
            db,
        };
        use uuid::Uuid;
        let (server, guard, token) = authenticated_server().await;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();
        let ctx = &guard.0;
        let now = chrono::Utc::now().naive_utc();

        let episode = crate::integration_test::seed_episode(ctx).await;
        sqlx::query("UPDATE media SET original_language = 'en' WHERE id = ?")
            .bind(episode.grandparent_id)
            .execute(&ctx.db)
            .await
            .expect("set series original_language");
        // Mark streams fresh so refresh_streams doesn't replace the fixtures.
        sqlx::query("UPDATE media SET streams_refreshed_at = ? WHERE id = ?")
            .bind(now - chrono::Duration::seconds(30))
            .bind(episode.id)
            .execute(&ctx.db)
            .await
            .expect("set streams_refreshed_at");

        let audio = |index: i64, language: &str| MediaStream {
            codec: Some("aac".to_string()),
            type_: MediaStreamType::Audio,
            index,
            language: Some(language.to_string()),
            ..Default::default()
        };
        let mut releases = Vec::new();
        for (title, tracks) in [
            ("compatible", [audio(1, "eng"), audio(2, "rus")]),
            ("quality", [audio(1, "rus"), audio(2, "eng")]),
        ] {
            let mut source = db::Media {
                title: title.to_string(),
                kind: db::MediaKind::Stream,
                parent_id: Some(episode.id),
                stream_info: Some(crate::stream::StreamInfo {
                    descriptor: crate::stream::StreamDescriptor::Local(
                        format!("test-fixture-{title}.mp4").into(),
                    ),
                    ..Default::default()
                }),
                probe_data: Some(MediaSourceInfo {
                    container: Some(VideoContainer::Mp4),
                    media_streams: tracks.to_vec(),
                    ..Default::default()
                }),
                created_at: now,
                updated_at: now,
                ..Default::default()
            };
            source
                .save(&ctx.db)
                .await
                .expect("save source");
            releases.push(source.id);
        }
        let (compatible, quality) = (releases[0], releases[1]);

        let default_audio = |info: &serde_json::Value, release: Uuid| {
            info["MediaSources"]
                .as_array()
                .unwrap()
                .iter()
                .find(|s| {
                    s["Id"]
                        .as_str()
                        .and_then(|id| Uuid::parse_str(id).ok())
                        == Some(release)
                })
                .unwrap_or_else(|| panic!("release {release} in {info}"))
                ["DefaultAudioStreamIndex"]
                .as_i64()
        };
        let playback_info = |release: Uuid| {
            server
                .post(&format!("/items/{}/playbackinfo", episode.id))
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .json(&json!({ "MediaSourceId": release.to_string() }))
        };

        // Play the compatible release on its English track, index 1.
        let info: serde_json::Value = playback_info(compatible)
            .await
            .json();
        assert_eq!(default_audio(&info, compatible), Some(1));
        let psid = info["PlaySessionId"]
            .as_str()
            .expect("PlaySessionId")
            .to_string();
        for (path, position) in [
            ("/sessions/playing", 0),
            ("/sessions/playing/progress", 100_000_000i64),
        ] {
            server
                .post(path)
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .json(&json!({
                    "ItemId": episode.id.to_string(),
                    "MediaSourceId": compatible.to_string(),
                    "PlaySessionId": psid,
                    "PositionTicks": position,
                    "AudioStreamIndex": 1
                }))
                .await
                .assert_status_success();
        }

        let info: serde_json::Value = playback_info(quality)
            .await
            .json();
        assert_eq!(
            default_audio(&info, quality),
            Some(2),
            "index 1 is Russian in this release: English comes from the original language"
        );
        let details: serde_json::Value = server
            .get(&format!("/items/{}", episode.id))
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .add_query_params(&[("Fields", "MediaSources")])
            .await
            .json();
        assert_eq!(default_audio(&details, quality), Some(2), "item details");
        let info: serde_json::Value = playback_info(compatible)
            .await
            .json();
        assert_eq!(
            default_audio(&info, compatible),
            Some(1),
            "the release it was saved on still recalls it"
        );
    }

    /// With `RememberAudioSelections=false`, a track switch during playback must
    /// NOT be persisted and must NOT be recalled on the next PlaybackInfo request.
    #[tokio::test]
    async fn test_remember_audio_selections_false_does_not_persist() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_multilang_source(&guard.0).await;
        let psid = "no-recall-audio-test";

        let me: serde_json::Value = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await
            .json();
        let user_id = me["Id"]
            .as_str()
            .unwrap();

        server
            .post(&format!("/users/{}/configuration", user_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&user_config_with(
                json!({ "RememberAudioSelections": false }),
            ))
            .await;

        server
            .post("/sessions/playing")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": media.id.simple().to_string(),
                "PlaySessionId": psid,
                "PositionTicks": 0
            }))
            .await;

        server
            .post("/sessions/playing/progress")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({
                "ItemId": media.id.simple().to_string(),
                "PlaySessionId": psid,
                "PositionTicks": 100_000_000i64,
                "AudioStreamIndex": 2
            }))
            .await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"][0]["DefaultAudioStreamIndex"].as_i64(),
            Some(1),
            "With RememberAudioSelections=false, the switch to track 2 is not recalled: the first audio track is the default"
        );
    }

    /// When an item has multiple stream groups, each group's source ID in the
    /// initial PlaybackInfo response must be the StreamGroup UUID (not a stream UUID).
    /// Selecting a group by its UUID must return only streams from that group,
    /// not the first stream from the first group.
    #[tokio::test]
    async fn test_stream_group_selection_uses_group_uuid_and_plays_correct_stream() {
        use crate::{api, db};
        use remux_sdks::remux::{
            FilterMatchMode, SetOp, StreamFilter, StreamQuality, StreamResolution,
            StreamRule,
        };

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let ctx = &guard.0;
        let now = chrono::Utc::now().naive_utc();

        // Groups: WEB (priority 0) and Blu-ray (priority 1)
        let _web_group = crate::db::StreamGroup::create(
            &ctx.db,
            "1080p · WEB",
            StreamFilter {
                match_mode: FilterMatchMode::All,
                rules: vec![
                    StreamRule::Resolution {
                        op: SetOp::In,
                        values: vec![StreamResolution::R1080p],
                    },
                    StreamRule::Quality {
                        op: SetOp::In,
                        values: vec![StreamQuality::WebDl, StreamQuality::WebRip],
                    },
                ],
            },
            0,
        )
        .await
        .unwrap();

        let bluray_group = crate::db::StreamGroup::create(
            &ctx.db,
            "1080p · Blu-ray",
            StreamFilter {
                match_mode: FilterMatchMode::All,
                rules: vec![
                    StreamRule::Resolution {
                        op: SetOp::In,
                        values: vec![StreamResolution::R1080p],
                    },
                    StreamRule::Quality {
                        op: SetOp::In,
                        values: vec![StreamQuality::BluRay, StreamQuality::BluRayRemux],
                    },
                ],
            },
            1,
        )
        .await
        .unwrap();

        let make_probe = || api::MediaSourceInfo {
            container: Some("mkv".to_string()),
            bitrate: Some(8_000_000),
            run_time_ticks: Some(100_000_000),
            media_streams: vec![
                api::MediaStream {
                    codec: Some("h264".to_string()),
                    ref_frames: Some(1),
                    type_: api::MediaStreamType::Video,
                    index: 0,
                    width: Some(1920),
                    height: Some(1080),
                    ..Default::default()
                },
                api::MediaStream {
                    codec: Some("aac".to_string()),
                    type_: api::MediaStreamType::Audio,
                    index: 1,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        let mut movie = db::Media {
            title: "Test Movie".to_string(),
            kind: db::MediaKind::Movie,
            external_ids: db::ExternalIds {
                imdb: db::NonEmptyString::try_new("tt9999999").ok(),
                ..Default::default()
            },
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        movie.id = uuid::Uuid::from(&movie.media_id_raw());
        movie
            .save(&ctx.db)
            .await
            .unwrap();

        sqlx::query("UPDATE media SET streams_refreshed_at = ? WHERE id = ?")
            .bind(now)
            .bind(movie.id)
            .execute(&ctx.db)
            .await
            .unwrap();

        let mut web_stream = db::Media {
            title: "TestMovie.2026.1080p.WEB-DL.H264.mkv".to_string(),
            kind: db::MediaKind::Stream,
            parent_id: Some(movie.id),
            idx: Some(0),
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::Local(
                    "TestMovie.2026.1080p.WEB-DL.H264.mkv".into(),
                ),
                filename: Some("TestMovie.2026.1080p.WEB-DL.H264.mkv".to_string()),
                ..Default::default()
            }),
            probe_data: Some(make_probe()),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        web_stream
            .save(&ctx.db)
            .await
            .unwrap();

        let mut bluray_stream = db::Media {
            title: "TestMovie.2026.1080p.BluRay.x264.mkv".to_string(),
            kind: db::MediaKind::Stream,
            parent_id: Some(movie.id),
            idx: Some(1),
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::Local(
                    "TestMovie.2026.1080p.BluRay.x264.mkv".into(),
                ),
                filename: Some("TestMovie.2026.1080p.BluRay.x264.mkv".to_string()),
                ..Default::default()
            }),
            probe_data: Some(make_probe()),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        bluray_stream
            .save(&ctx.db)
            .await
            .unwrap();

        // ── Initial PlaybackInfo: no MediaSourceId ────────────────────────────
        let resp = server
            .post(&format!("/items/{}/playbackinfo", movie.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;
        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        let sources = body["MediaSources"]
            .as_array()
            .unwrap();

        assert_eq!(sources.len(), 2, "expected one source per group");
        // Source[0] (WEB group) gets its Id overridden to item_id
        assert_eq!(
            sources[0]["Id"]
                .as_str()
                .unwrap(),
            movie
                .id
                .simple()
                .to_string()
        );
        // Source[1] (Blu-ray group) must carry the StreamGroup UUID, not a stream UUID
        assert_eq!(
            sources[1]["Id"]
                .as_str()
                .unwrap(),
            bluray_group
                .id
                .simple()
                .to_string(),
            "blu-ray group source Id must be the StreamGroup UUID"
        );

        // ── Select Blu-ray group by its UUID ─────────────────────────────────
        let resp2 = server
            .post(&format!("/items/{}/playbackinfo", movie.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({ "MediaSourceId": bluray_group.id.simple().to_string() }))
            .await;
        resp2.assert_status_ok();
        let body2: serde_json::Value = resp2.json();
        let sources2 = body2["MediaSources"]
            .as_array()
            .unwrap();

        assert_eq!(
            sources2.len(),
            1,
            "specific group request must return one source"
        );
        // The source Id must remain the group UUID (not the item Id)
        assert_eq!(
            sources2[0]["Id"]
                .as_str()
                .unwrap(),
            bluray_group
                .id
                .simple()
                .to_string(),
            "source Id must be the Blu-ray group UUID"
        );
        // Path must reference the blu-ray stream file, not the WEB stream
        let path = sources2[0]["Path"]
            .as_str()
            .unwrap_or("");
        assert!(
            path.contains(
                &bluray_stream
                    .id
                    .to_string()
            ),
            "source Path must reference the Blu-ray stream ({}), got: {path}",
            bluray_stream.id
        );
    }

    /// When the client POSTs an explicit `AudioStreamIndex`, language preference
    /// must not override `DefaultAudioStreamIndex` in the response.
    #[tokio::test]
    async fn test_client_audio_index_skips_language_preference() {
        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let media = insert_multilang_source(&guard.0).await;

        let me: serde_json::Value = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await
            .json();
        let user_id = me["Id"]
            .as_str()
            .unwrap();

        // Language preference would normally select Dutch (index 1)
        server
            .post(&format!("/users/{}/configuration", user_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&user_config_with(
                json!({ "AudioLanguagePreference": "nl" }),
            ))
            .await;

        // Client explicitly requests English (index 2)
        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({ "AudioStreamIndex": 2 }))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_ne!(
            body["MediaSources"][0]["DefaultAudioStreamIndex"].as_i64(),
            Some(1),
            "Client's explicit AudioStreamIndex must prevent language preference from selecting Dutch (index 1)"
        );
    }

    /// Insert an addon row that has opted in to subtitle extraction.
    async fn insert_extraction_addon(ctx: &crate::AppContext) -> uuid::Uuid {
        use crate::addons::addon::Addon;
        use chrono::Utc;
        use remux_sdks::{remux::AddonPresetRef, stremio::ResourceType};
        use uuid::Uuid;
        let now = Utc::now().naive_utc();
        let addon = Addon {
            id: Uuid::new_v4(),
            name: "extraction-test-addon".to_string(),
            preset: AddonPresetRef {
                kind: "opendal-local".to_string(),
                config: serde_json::json!({}).into(),
            },
            resources: vec![ResourceType::Stream],
            types: None,
            enabled: true,
            priority: 0,
            system: false,
            is_default: false,
            http_redirect_stream: false,
            subtitle_extraction: true,
            probe_on_scan: false,
            service_filter: vec![],
            created_at: now,
            updated_at: now,
        };
        addon
            .insert(&ctx.db)
            .await
            .unwrap();
        addon.id
    }

    /// Build a Stream with French (index 2) and English (index 3) subtitle tracks.
    async fn insert_subtitle_source(ctx: &crate::AppContext) -> crate::db::Media {
        use crate::{
            api::{MediaSourceInfo, MediaStream, MediaStreamType},
            db,
        };
        let addon_id = insert_extraction_addon(ctx).await;
        let now = chrono::Utc::now().naive_utc();
        let probe = MediaSourceInfo {
            container: Some("mkv".to_string()),
            bitrate: Some(8_000_000),
            run_time_ticks: Some(100_000_000),
            media_streams: vec![
                MediaStream {
                    codec: Some("h264".to_string()),
                    ref_frames: Some(1),
                    type_: MediaStreamType::Video,
                    index: 0,
                    width: Some(1920),
                    height: Some(1080),
                    ..Default::default()
                },
                MediaStream {
                    codec: Some("aac".to_string()),
                    type_: MediaStreamType::Audio,
                    index: 1,
                    ..Default::default()
                },
                MediaStream {
                    codec: Some("subrip".to_string()),
                    type_: MediaStreamType::Subtitle,
                    index: 2,
                    language: Some("fra".to_string()),
                    is_text_subtitle_stream: true,
                    ..Default::default()
                },
                MediaStream {
                    codec: Some("subrip".to_string()),
                    type_: MediaStreamType::Subtitle,
                    index: 3,
                    language: Some("eng".to_string()),
                    is_text_subtitle_stream: true,
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let mut media = db::Media {
            title: "Subtitle Fallback Test".to_string(),
            kind: db::MediaKind::Stream,
            stream_info: Some(crate::stream::StreamInfo {
                descriptor: crate::stream::StreamDescriptor::Local(
                    "test-fixture-subs.mkv".into(),
                ),
                addon_id: Some(addon_id),
                ..Default::default()
            }),
            probe_data: Some(probe),
            created_at: now,
            updated_at: now,
            ..Default::default()
        };
        media
            .save(&ctx.db)
            .await
            .expect("insert_subtitle_source failed");
        media
    }

    /// When the user has no SubtitleLanguagePreference, the server's
    /// preferred_metadata_language fires as a fallback.
    #[tokio::test]
    async fn test_server_metadata_language_fallback_selects_subtitle() {
        use crate::{api::ServerConfiguration, db::Settings};

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let ctx = &guard.0;
        let media = insert_subtitle_source(ctx).await;

        Settings::set_config(
            &ctx.db,
            &ServerConfiguration {
                preferred_metadata_language: Some("fr".to_string()),
                ..ServerConfiguration::default()
            },
        )
        .await
        .expect("set server config");

        let me: serde_json::Value = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await
            .json();
        let user_id = me["Id"]
            .as_str()
            .unwrap();
        server
            .post(&format!("/users/{}/configuration", user_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&default_user_config())
            .await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"][0]["DefaultSubtitleStreamIndex"].as_i64(),
            Some(2),
            "server preferred_metadata_language 'fr' should select the French subtitle (index 2) when user has no preference"
        );
    }

    /// When the user has a SubtitleLanguagePreference that matches nothing, the server
    /// fallback must NOT fire — user preference wins even if it selects nothing.
    #[tokio::test]
    async fn test_server_fallback_does_not_fire_when_user_pref_set() {
        use crate::{api::ServerConfiguration, db::Settings};

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let ctx = &guard.0;
        let media = insert_subtitle_source(ctx).await;

        Settings::set_config(
            &ctx.db,
            &ServerConfiguration {
                preferred_metadata_language: Some("fr".to_string()),
                ..ServerConfiguration::default()
            },
        )
        .await
        .expect("set server config");

        let me: serde_json::Value = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await
            .json();
        let user_id = me["Id"]
            .as_str()
            .unwrap();
        // User prefers Japanese — not available in the fixture
        server
            .post(&format!("/users/{}/configuration", user_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&user_config_with(
                json!({ "SubtitleLanguagePreference": "jpn" }),
            ))
            .await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert!(
            body["MediaSources"][0]["DefaultSubtitleStreamIndex"].is_null(),
            "server fallback must not fire when user has a preference set, even if it matches nothing; no stream is flagged default"
        );
    }

    /// Jellyfin web/SDK send `"SubtitleLanguagePreference": ""` (empty string, not
    /// null) when the user has not configured a subtitle language. The server
    /// metadata-language fallback must still fire in that case.
    #[tokio::test]
    async fn test_server_fallback_fires_when_user_pref_is_empty_string() {
        use crate::{api::ServerConfiguration, db::Settings};

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let ctx = &guard.0;
        let media = insert_subtitle_source(ctx).await;

        Settings::set_config(
            &ctx.db,
            &ServerConfiguration {
                preferred_metadata_language: Some("fr".to_string()),
                ..ServerConfiguration::default()
            },
        )
        .await
        .expect("set server config");

        let me: serde_json::Value = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await
            .json();
        let user_id = me["Id"]
            .as_str()
            .unwrap();
        // Jellyfin sends an empty string when no subtitle language is configured
        server
            .post(&format!("/users/{}/configuration", user_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&user_config_with(
                json!({ "SubtitleLanguagePreference": "" }),
            ))
            .await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"][0]["DefaultSubtitleStreamIndex"].as_i64(),
            Some(2),
            "empty-string SubtitleLanguagePreference should be treated as unset, so the server fallback (fr) selects French subtitle (index 2)"
        );
    }
    /// probe.rs sets `default_subtitle_stream_index` to the first subtitle stream
    /// unconditionally (ignoring the container's disposition flags). Because
    /// `apply_user_playback_prefs` only runs its preference/fallback blocks when
    /// `default_subtitle_stream_index.is_none()`, the server metadata-language
    /// fallback never fires for real probed media. This test reproduces that.
    #[tokio::test]
    async fn test_server_fallback_ignored_when_probe_pre_set_default() {
        use crate::{api::ServerConfiguration, db::Settings};

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let ctx = &guard.0;

        // Mimic probe_media(): default subtitle index pre-set to the first subtitle
        // (eng, index 3) regardless of what the server fallback would pick.
        let mut media = insert_subtitle_source(ctx).await;
        if let Some(pd) = media
            .probe_data
            .as_mut()
        {
            pd.default_subtitle_stream_index = Some(3);
        }
        media
            .save(&ctx.db)
            .await
            .expect("re-save media");

        Settings::set_config(
            &ctx.db,
            &ServerConfiguration {
                preferred_metadata_language: Some("fr".to_string()),
                ..ServerConfiguration::default()
            },
        )
        .await
        .expect("set server config");

        let me: serde_json::Value = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await
            .json();
        let user_id = me["Id"]
            .as_str()
            .unwrap();
        server
            .post(&format!("/users/{}/configuration", user_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&default_user_config())
            .await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"][0]["DefaultSubtitleStreamIndex"].as_i64(),
            Some(2),
            "server metadata-language fallback (fr) should override the probe's container default (eng, index 3)"
        );
    }

    /// When the user has no subtitle preference AND the server has no metadata
    /// language, the container's default subtitle stream (the is_default flag
    /// recorded by the probe) is used as the last fallback — and the stream's
    /// is_default flag is left untouched.
    #[tokio::test]
    async fn test_container_default_subtitle_used_as_last_fallback() {
        use crate::{api::ServerConfiguration, db::Settings};

        let (server, guard, token) = authenticated_server().await;
        let auth = auth_header_with_token(&token);
        let ctx = &guard.0;

        // Probe-style: the container flags eng (index 3) as the default subtitle.
        let mut media = insert_subtitle_source(ctx).await;
        if let Some(pd) = media
            .probe_data
            .as_mut()
        {
            for s in &mut pd.media_streams {
                if matches!(s.type_, crate::api::MediaStreamType::Subtitle) {
                    s.is_default = s.index == 3;
                }
            }
            pd.default_subtitle_stream_index = Some(3);
        }
        media
            .save(&ctx.db)
            .await
            .expect("re-save media");

        // No global metadata language configured at all.
        Settings::set_config(
            &ctx.db,
            &ServerConfiguration {
                preferred_metadata_language: None,
                ..ServerConfiguration::default()
            },
        )
        .await
        .expect("set server config");

        let me: serde_json::Value = server
            .get("/users/me")
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .await
            .json();
        let user_id = me["Id"]
            .as_str()
            .unwrap();
        server
            .post(&format!("/users/{}/configuration", user_id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&default_user_config())
            .await;

        let resp = server
            .post(&format!("/items/{}/playbackinfo", media.id))
            .add_header(
                http::header::AUTHORIZATION,
                HeaderValue::from_str(&auth).unwrap(),
            )
            .json(&json!({}))
            .await;

        resp.assert_status_ok();
        let body: serde_json::Value = resp.json();
        assert_eq!(
            body["MediaSources"][0]["DefaultSubtitleStreamIndex"].as_i64(),
            Some(3),
            "container default subtitle (eng, index 3) should be used when no user preference and no global metadata language exist"
        );
        // The stream's is_default flag must be left exactly as the container set it.
        let subs = &body["MediaSources"][0]["MediaStreams"];
        for s in subs
            .as_array()
            .unwrap()
        {
            if s["Type"] == "Subtitle" {
                assert_eq!(
                    s["IsDefault"]
                        .as_bool()
                        .unwrap(),
                    s["Index"]
                        .as_i64()
                        .unwrap()
                        == 3,
                    "subtitle is_default flags must be preserved untouched"
                );
            }
        }
    }

    /// A title the user's policy hides can't be streamed, not even through an
    /// allowed title's PlaybackInfo that names the hidden stream as its source.
    #[tokio::test]
    async fn policy_hidden_title_cannot_be_streamed() {
        use crate::{
            api::{MediaSourceInfo, MediaStream, MediaStreamType},
            db, stream,
        };

        let (server, guard, token) = authenticated_server().await;
        let db = &guard
            .0
            .db;
        let auth = HeaderValue::from_str(&auth_header_with_token(&token)).unwrap();
        let set_age_limit = |age: i32| async move {
            let mut user = db::User::get_by_username(db, "test")
                .await
                .unwrap()
                .unwrap();
            let mut policy = user
                .policy
                .map(|p| p.0)
                .unwrap_or_default();
            policy.max_parental_rating = Some(age);
            user.policy = Some(sqlx::types::Json(policy));
            user.save(db)
                .await
                .unwrap();
        };

        let movie = |title: &str, age: i32, tmdb: i64| db::Media {
            title: title.to_string(),
            kind: db::MediaKind::Movie,
            certification_age: Some(age),
            external_ids: db::ExternalIds {
                tmdb: Some(tmdb),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut allowed = movie("Family Movie", 0, 9000001);
        let mut hidden = movie("Restricted Movie", 16, 9000002);
        allowed
            .save(db)
            .await
            .unwrap();
        hidden
            .save(db)
            .await
            .unwrap();
        let fixture = std::env::temp_dir()
            .join(format!("remux-policy-{}.mkv", uuid::Uuid::new_v4()));
        tokio::fs::write(&fixture, b"0123456789abcdef")
            .await
            .unwrap();
        let mut hidden_stream = db::Media {
            kind: db::MediaKind::Stream,
            parent_id: Some(hidden.id),
            stream_info: Some(stream::StreamInfo {
                descriptor: stream::StreamDescriptor::Local(fixture.clone()),
                ..Default::default()
            }),
            probe_data: Some(MediaSourceInfo {
                container: Some(VideoContainer::Mkv),
                media_streams: vec![
                    MediaStream {
                        codec: Some("h264".to_string()),
                        type_: MediaStreamType::Video,
                        index: 0,
                        ..Default::default()
                    },
                    MediaStream {
                        codec: Some("aac".to_string()),
                        type_: MediaStreamType::Audio,
                        index: 1,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            ..Default::default()
        };
        hidden_stream
            .save(db)
            .await
            .unwrap();
        let stream_path = format!("/videos/{}/stream.mkv", hidden_stream.id);
        let playback_info = |source: uuid::Uuid| {
            server
                .post(&format!("/items/{}/playbackinfo", allowed.id))
                .add_header(http::header::AUTHORIZATION, auth.clone())
                .json(&json!({ "MediaSourceId": source }))
        };

        set_age_limit(0).await;
        playback_info(hidden_stream.id)
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);
        server
            .get(&stream_path)
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .expect_failure()
            .await
            .assert_status(StatusCode::NOT_FOUND);

        // Once the limit allows the title, the same requests succeed.
        set_age_limit(16).await;
        playback_info(hidden_stream.id)
            .await
            .assert_status_ok();
        server
            .get(&stream_path)
            .add_header(http::header::AUTHORIZATION, auth.clone())
            .add_header(http::header::RANGE, HeaderValue::from_static("bytes=4-7"))
            .await
            .assert_status(StatusCode::PARTIAL_CONTENT);

        let _ = tokio::fs::remove_file(fixture).await;
    }
}
