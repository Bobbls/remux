use crate::{
    api, db,
    device_profile::{DeviceProfileExt, SubtitleCodec, VideoCodec},
    playback::codec::CodecTarget,
};
use remux_sdks::remux::{
    DlnaProfileType, EmbeddedSubtitleHandling, EncodingOptions, PlayMethod,
    TranscodingProtocol,
};
use uuid::Uuid;

/// Effective playback-processing permissions for a request.
///
/// Server-wide encoding settings and per-user policy are deliberately combined
/// here so playback negotiation and the endpoints that actually start FFmpeg
/// cannot disagree about what is allowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PlaybackPermissions {
    pub remuxing: bool,
    pub video_transcoding: bool,
    pub audio_transcoding: bool,
}

impl PlaybackPermissions {
    pub(crate) fn for_user(
        encoding: &EncodingOptions,
        user: Option<&db::User>,
    ) -> Self {
        let policy = user.and_then(|user| {
            user.policy
                .as_ref()
        });

        Self {
            remuxing: encoding
                .enable_remuxing
                .unwrap_or(true)
                && policy
                    .map(|p| p.enable_playback_remuxing)
                    .unwrap_or(true),
            video_transcoding: encoding
                .enable_video_transcoding
                .unwrap_or(true)
                && policy
                    .map(|p| p.enable_video_playback_transcoding)
                    .unwrap_or(true),
            audio_transcoding: encoding
                .enable_audio_transcoding
                .unwrap_or(true)
                && policy
                    .map(|p| p.enable_audio_playback_transcoding)
                    .unwrap_or(true),
        }
    }

    /// `audio_passthrough`: the requested audio codec equals the source's and
    /// no downmix or bitrate reduction is needed (see `audio_is_passthrough`).
    /// Resolve requested codecs and subtitle burn-in through the server/user
    /// permissions. Video resolves to `copy` or `h264` (burn-in forces a
    /// re-encode); disabled encoders become stream-copy requests. If that
    /// leaves a pure remux while remuxing is disabled, the caller must serve
    /// the source via direct play instead of starting FFmpeg.
    pub(crate) fn resolve_codecs(
        self,
        requested_video: &str,
        requested_audio: &str,
        audio_passthrough: bool,
        subtitle_burn_requested: bool,
    ) -> ResolvedPlaybackCodecs {
        let burn_subtitle = subtitle_burn_requested && self.video_transcoding;
        let requested_video = CodecTarget::from(requested_video);
        let requested_audio = CodecTarget::from(requested_audio);
        let video = if burn_subtitle
            || (!requested_video.is_copy() && self.video_transcoding)
        {
            CodecTarget::Transcode("h264".into())
        } else {
            CodecTarget::Copy
        };
        let audio = if self.audio_transcoding {
            requested_audio
        } else {
            CodecTarget::Copy
        };
        // Re-encoding audio into the codec it already has, without reshaping
        // it, is a pure remux in effect; the codec above is left alone so a
        // genuine AAC downmix still reaches FFmpeg when remuxing is on.
        let direct_play_only =
            video.is_copy() && (audio.is_copy() || audio_passthrough) && !self.remuxing;

        ResolvedPlaybackCodecs {
            video,
            audio,
            direct_play_only,
            burn_subtitle,
        }
    }

    pub(crate) fn processing_available(self) -> bool {
        self.remuxing || self.video_transcoding || self.audio_transcoding
    }

    /// Constrain a client-reported method to one the server is allowed to use.
    /// The stream endpoint records the exact effective method when it runs;
    /// this is the fallback for clients that report playback before requesting
    /// the media URL, or whose stream URL carries no PlaySessionId.
    /// `DirectStream` is stored as reported, like Jellyfin does.
    pub(crate) fn constrain_reported_method(self, method: PlayMethod) -> PlayMethod {
        match method {
            PlayMethod::Transcode if !self.processing_available() => {
                PlayMethod::DirectPlay
            }
            method => method,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResolvedPlaybackCodecs {
    pub video: CodecTarget,
    pub audio: CodecTarget,
    pub direct_play_only: bool,
    pub burn_subtitle: bool,
}

/// The audio track FFmpeg will map: the explicitly selected stream index,
/// otherwise the first audio track.
pub(crate) fn selected_audio_stream(
    source: &api::MediaSourceInfo,
    audio_stream_index: Option<i64>,
) -> Option<&api::MediaStream> {
    audio_stream_index
        .filter(|index| *index >= 0)
        .and_then(|index| {
            source
                .media_streams
                .iter()
                .find(|s| {
                    s.index == index && matches!(s.type_, api::MediaStreamType::Audio)
                })
        })
        .or_else(|| source.audio_stream())
}

/// True when encoding `requested_codec` would reproduce the source audio
/// as-is: same codec, and neither the channel nor bitrate cap cuts into it.
pub(crate) fn audio_is_passthrough(
    requested_codec: &str,
    source_codec: Option<&str>,
    source_channels: Option<i64>,
    source_bitrate: Option<i64>,
    max_channels: Option<i64>,
    max_bitrate: Option<i64>,
) -> bool {
    let Some(source_codec) = source_codec else {
        return false;
    };
    let exceeds = |cap: Option<i64>, source: Option<i64>| match (cap, source) {
        (Some(cap), Some(source)) => source > cap,
        (Some(_), None) => true,
        _ => false,
    };
    requested_codec.eq_ignore_ascii_case(source_codec)
        && !exceeds(max_channels, source_channels)
        && !exceeds(max_bitrate, source_bitrate)
}

/// Per-request config shared across all streams in the playback loop.
pub(crate) struct PlaybackConfig {
    pub encoding_cfg: EncodingOptions,
    pub device_profile: Option<api::DeviceProfile>,
    pub max_bitrate: Option<i64>,
    pub play_session_id: String,
    pub item_id: Uuid,
    pub subtitle_mode: EmbeddedSubtitleHandling,
    pub is_live: bool,
}

pub(crate) struct TranscodeOutcome {
    pub url: String,
    pub container: String,
    pub sub_protocol: String,
}

impl TranscodeOutcome {
    pub(crate) fn apply_to(self, source: &mut api::MediaSourceInfo) {
        source.supports_transcoding = true;
        source.transcoding_url = Some(self.url);
        source.transcoding_container = Some(self.container);
        source.transcoding_sub_protocol = self.sub_protocol;
        source.supports_direct_play = false;
        source.supports_direct_stream = false;
    }
}

/// The outcome of the transcode-vs-direct-play decision for one stream.
pub(crate) enum TranscodeDecision {
    /// Client can play directly; no transcode URL needed.
    DirectPlay,
    /// Video transcode is required but the user/config disallows it; drop this source.
    Skip,
    /// Transcode URL built; apply to the source.
    Transcode(TranscodeOutcome),
}

pub(crate) fn build_transcode_decision(
    source: &api::MediaSourceInfo,
    reasons: &api::TranscodeReasons,
    effective_sub_idx: Option<i64>,
    q: &api::PlaybackInfoQuery,
    session: &db::auth::AuthSession,
    cfg: &PlaybackConfig,
    allow_subtitle_extraction: bool,
) -> TranscodeDecision {
    let transcode_required = !reasons.is_empty()
        || !q
            .enable_direct_play
            .unwrap_or(true)
        || !q
            .enable_direct_stream
            .unwrap_or(true);
    if !transcode_required
        || !q
            .enable_transcoding
            .unwrap_or(true)
    {
        return TranscodeDecision::DirectPlay;
    }

    if source
        .video_stream()
        .is_none()
    {
        return TranscodeDecision::Transcode(build_audio_transcode(
            source,
            q,
            session,
            cfg,
            permissions.audio_transcoding,
        ));
    }
    build_video_transcode(
        source,
        reasons,
        effective_sub_idx,
        q,
        session,
        cfg,
        permissions,
        allow_subtitle_extraction,
    )
}

fn build_audio_transcode(
    source: &api::MediaSourceInfo,
    q: &api::PlaybackInfoQuery,
    session: &db::auth::AuthSession,
    cfg: &PlaybackConfig,
    audio_transcoding: bool,
) -> TranscodeOutcome {
    let trans_profile = cfg
        .device_profile
        .as_ref()
        .and_then(|p| p.audio_transcoding_profile());
    let container = trans_profile
        .and_then(|p| {
            p.container
                .clone()
        })
        .unwrap_or_else(|| "mp3".to_string());
    let audio_codec = trans_profile
        .and_then(|p| {
            p.audio_codec
                .as_deref()
        })
        .and_then(|c| {
            c.split(',')
                .next()
        })
        .map(|c| {
            c.trim()
                .to_string()
        })
        .unwrap_or_else(|| "aac".to_string());
    let start_time = q
        .start_time_ticks
        .map(|t| format!("&StartTimeTicks={t}"))
        .unwrap_or_default();

    TranscodeOutcome {
        url: format!(
            "/videos/{}/stream.{}?MediaSourceId={}&AudioCodec={}{}&ApiKey={}",
            cfg.item_id,
            container,
            source.id,
            audio_codec,
            start_time,
            session
                .device
                .access_token
                .expose(),
        ),
        container,
        sub_protocol: "http".to_string(),
    }
}

fn build_video_transcode(
    source: &api::MediaSourceInfo,
    reasons: &api::TranscodeReasons,
    effective_sub_idx: Option<i64>,
    q: &api::PlaybackInfoQuery,
    session: &db::auth::AuthSession,
    cfg: &PlaybackConfig,
    permissions: PlaybackPermissions,
    allow_subtitle_extraction: bool,
) -> TranscodeDecision {
    let needs_video_transcode = reasons
        .0
        .iter()
        .any(api::TranscodeReason::is_video)
        || reasons.contains(&api::TranscodeReason::ContainerBitrateExceedsLimit);
    let needs_audio_transcode = reasons
        .0
        .iter()
        .any(api::TranscodeReason::is_audio);
    let subtitle_method = subtitle_burn_method(
        source,
        effective_sub_idx,
        &cfg.subtitle_mode,
        &cfg.device_profile,
        allow_subtitle_extraction,
    );

    // When an encoder is not allowed (server setting or user policy), fall
    // through with copy — remux the container and transcode the other stream
    // as needed rather than dropping the source entirely.
    let codecs = permissions.resolve_codecs(
        if needs_video_transcode {
            "h264"
        } else {
            "copy"
        },
        if needs_audio_transcode { "aac" } else { "copy" },
        false,
        subtitle_method == Some(api::SubtitleDeliveryMethod::Encode),
    );
    if codecs.direct_play_only {
        return TranscodeDecision::DirectPlay;
    }
    // Burn-in requires video re-encoding; drop it when encoding is disabled.
    let subtitle_method = subtitle_method
        .filter(|m| *m != api::SubtitleDeliveryMethod::Encode || codecs.burn_subtitle);
    let (video_codec, audio_codec) = (codecs.video, codecs.audio);

    // Jellyfin Web advertises both fMP4 and MPEG-TS HLS profiles. Jellyfin
    // selects TS for live H.264; match the profile to our HLS output, which
    // is TS except when copying HEVC as fMP4/CMAF.
    let is_hevc_copy = video_codec.is_copy()
        && source
            .video_stream()
            .and_then(|s| {
                s.codec
                    .as_deref()
            })
            .and_then(|codec| {
                codec
                    .parse::<VideoCodec>()
                    .ok()
            })
            .is_some_and(|codec| codec.is_hevc());
    let trans_profile = cfg
        .device_profile
        .as_ref()
        .and_then(|profile| {
            if cfg.is_live && !is_hevc_copy {
                profile
                    .transcoding_profiles
                    .iter()
                    .find(|candidate| {
                        matches!(candidate.type_, Some(DlnaProfileType::Video))
                            && matches!(
                                candidate.protocol,
                                Some(TranscodingProtocol::Hls)
                            )
                            && candidate
                                .container
                                .as_ref()
                                .is_some_and(|container| {
                                    container
                                        .to_string()
                                        .split(',')
                                        .any(|value| {
                                            value
                                                .trim()
                                                .eq_ignore_ascii_case("ts")
                                        })
                                })
                    })
                    .or_else(|| profile.video_transcoding_profile())
            } else {
                profile.video_transcoding_profile()
            }
        });
    let (container, protocol) = trans_profile
        .map(|p| {
            (
                p.container
                    .clone()
                    .unwrap_or_else(|| "ts".to_string()),
                p.protocol
                    .clone()
                    .unwrap_or_else(|| "hls".to_string()),
            )
        })
        .unwrap_or_else(|| ("ts".to_string(), "hls".to_string()));

    let needs_video_transcode =
        requires_video_transcode(reasons, q.allow_video_stream_copy);

    let video_transcode_allowed = cfg
        .encoding_cfg
        .enable_video_transcoding
        .unwrap_or(true)
        && session
            .user
            .policy
            .as_ref()
            .map(|p| p.enable_video_playback_transcoding)
            .unwrap_or(true);

    if needs_video_transcode && !video_transcode_allowed {
        return TranscodeDecision::Skip;
    }

    let mut video_codec = if needs_video_transcode {
        "h264"
    } else {
        "copy"
    }
    .to_string();
    let needs_audio_transcode =
        requires_audio_transcode(reasons, q.allow_audio_stream_copy);
    let audio_codec = if needs_audio_transcode { "aac" } else { "copy" }.to_string();

    let subtitle_method = subtitle_burn_method(
        source,
        effective_sub_idx,
        &cfg.subtitle_mode,
        &cfg.device_profile,
    );
    if subtitle_method == Some(api::SubtitleDeliveryMethod::Encode) {
        video_codec = "h264".to_string();
    }

    let bitrate = cfg
        .max_bitrate
        .map(|b| format!("&MaxStreamingBitrate={b}"))
        .unwrap_or_default();
    let reasons_param = reasons
        .to_query_value()
        .map(|v| format!("&TranscodeReasons={v}"))
        .unwrap_or_default();
    let audio_idx = q
        .audio_stream_index
        .or(source.default_audio_stream_index)
        .map(|i| format!("&AudioStreamIndex={i}"))
        .unwrap_or_default();
    let sub_idx = effective_sub_idx
        .map(|i| format!("&SubtitleStreamIndex={i}"))
        .unwrap_or_default();
    let sub_method = subtitle_method
        .map(|m| format!("&SubtitleMethod={m}"))
        .unwrap_or_default();
    // The HLS request carries no PlaybackInfo body, so a channel cap the
    // client asked for there has to travel on the URL.
    let max_channels = q
        .max_audio_channels
        .filter(|&c| c > 0)
        .map(|c| format!("&TranscodingMaxAudioChannels={c}"))
        .unwrap_or_default();
    let start_time = q
        .start_time_ticks
        .map(|t| format!("&StartTimeTicks={t}"))
        .unwrap_or_default();
    // The DeviceProfile only exists on this request, but the tag is needed
    // later when the HLS session builds its ffmpeg args — carry the resolved
    // value on the URL, like every other per-playback decision above. Only a
    // stream copy of HEVC has a sample entry to write, so nothing else carries
    // the parameter.
    let video_codec_tag = q
        .device_profile
        .as_ref()
        .filter(|_| is_hevc_copy)
        .map(|p| format!("&VideoCodecTag={}", p.hevc_copy_tag(source)))
        .unwrap_or_default();

    let url = if protocol.eq_ignore_ascii_case("hls") {
        format!(
            "/videos/{}/master.m3u8?PlaySessionId={}&MediaSourceId={}&VideoCodec={}&AudioCodec={}{}{}{}{}{}{}{}{}&ApiKey={}",
            cfg.item_id,
            cfg.play_session_id,
            source.id,
            video_codec,
            audio_codec,
            bitrate,
            reasons_param,
            audio_idx,
            sub_idx,
            sub_method,
            start_time,
            max_channels,
            video_codec_tag,
            session
                .device
                .access_token
                .expose(),
        )
    } else {
        format!(
            "/videos/{}/stream.{}?PlaySessionId={}&MediaSourceId={}&VideoCodec={}&AudioCodec={}{}{}{}{}{}{}{}{}&ApiKey={}",
            cfg.item_id,
            container,
            cfg.play_session_id,
            source.id,
            video_codec,
            audio_codec,
            bitrate,
            reasons_param,
            audio_idx,
            sub_idx,
            sub_method,
            start_time,
            max_channels,
            video_codec_tag,
            session
                .device
                .access_token
                .expose(),
        )
    };

    TranscodeDecision::Transcode(TranscodeOutcome {
        url,
        container,
        sub_protocol: protocol,
    })
}

fn requires_video_transcode(
    reasons: &api::TranscodeReasons,
    allow_video_stream_copy: Option<bool>,
) -> bool {
    allow_video_stream_copy == Some(false)
        || reasons
            .contains(&api::TranscodeReason::VideoCodecNotSupported(String::new()))
        || reasons.contains(&api::TranscodeReason::ContainerBitrateExceedsLimit)
        || reasons.contains(&api::TranscodeReason::VideoRangeTypeNotSupported(
            String::new(),
        ))
}

fn requires_audio_transcode(
    reasons: &api::TranscodeReasons,
    allow_audio_stream_copy: Option<bool>,
) -> bool {
    allow_audio_stream_copy == Some(false)
        || reasons
            .contains(&api::TranscodeReason::AudioCodecNotSupported(String::new()))
}

/// Determines if a subtitle stream should be burned in by FFmpeg.
fn subtitle_burn_method(
    source: &api::MediaSourceInfo,
    effective_sub_idx: Option<i64>,
    subtitle_mode: &EmbeddedSubtitleHandling,
    device_profile: &Option<api::DeviceProfile>,
    allow_extraction: bool,
) -> Option<api::SubtitleDeliveryMethod> {
    let stream = effective_sub_idx.and_then(|idx| {
        source
            .media_streams
            .iter()
            .find(|s| {
                s.index == idx && matches!(s.type_, api::MediaStreamType::Subtitle)
            })
    })?;

    if stream.is_external
        || stream.is_text_subtitle_stream
        || *subtitle_mode != EmbeddedSubtitleHandling::Burn
    {
        return None;
    }

    // Same rule `subtitle_burn_reason` and `apply_subtitle_delivery` use, so
    // the URL asks for burn-in exactly when the stream is marked `Encode`.
    let codec = stream
        .codec
        .as_deref()
        .unwrap_or("");
    let not_in_profile = !crate::device_profile::subtitle_codec_deliverable(
        &SubtitleCodec::from_codec_name(codec),
        device_profile.as_ref(),
        allow_extraction,
    );

    if not_in_profile {
        Some(api::SubtitleDeliveryMethod::Encode)
    } else {
        None
    }
}

/// Assigns delivery URLs and methods to all subtitle streams in `source`.
// TODO: Embed is chosen from the profile alone. For a transcoded/HLS source,
// verify that the selected output actually carries the embedded track before
// advertising Embed. This is a generic delivery issue, not client-specific.
pub(crate) fn apply_subtitle_delivery(
    source: &mut api::MediaSourceInfo,
    item_id: Uuid,
    access_token: &str,
    device_profile: &Option<api::DeviceProfile>,
    subtitle_mode: EmbeddedSubtitleHandling,
    allow_extraction: bool,
) {
    let source_id = source.id;
    for stream in source
        .media_streams
        .iter_mut()
    {
        if stream.type_ != api::MediaStreamType::Subtitle {
            continue;
        }
        let codec = stream
            .codec
            .as_deref()
            .unwrap_or_default();
        let profile_supports = |c: SubtitleCodec| -> bool {
            crate::device_profile::profile_declares_subtitle_codec(
                device_profile.as_ref(),
                &c,
                None,
            )
        };
        let profile_embeds = |c: SubtitleCodec| -> bool {
            crate::device_profile::profile_embeds_subtitle_codec(
                device_profile.as_ref(),
                &c,
            )
        };
        let parsed_codec = codec
            .parse::<SubtitleCodec>()
            .ok();
        let is_image_sub = parsed_codec
            .as_ref()
            .map(SubtitleCodec::is_image)
            .unwrap_or(false);
        let format = if stream.is_text_subtitle_stream {
            if parsed_codec == Some(SubtitleCodec::Ass)
                && profile_supports(SubtitleCodec::Ass)
            {
                "ass"
            } else {
                "vtt"
            }
        } else if profile_supports(SubtitleCodec::Pgs) {
            "sup"
        } else {
            "vtt"
        };
        let idx = stream.index;
        let external_delivery = |stream: &mut api::MediaStream| {
            stream.delivery_url = Some(format!(
                "/Videos/{item_id}/{source_id}/Subtitles/{idx}/0/Stream.{format}?ApiKey={access_token}",
            ));
            stream.delivery_method = Some(api::SubtitleDeliveryMethod::External);
            stream.is_external_url = Some(false);
        };
        if stream.is_external {
            // Already an external URL — no extraction involved, feasibility
            // is irrelevant. Matches this function's pre-existing behavior
            // for genuinely external streams (e.g. ones inserted directly,
            // not via append_external_subtitles).
            external_delivery(stream);
        } else if parsed_codec
            .as_ref()
            .map(|c| profile_embeds(c.clone()))
            .unwrap_or(false)
        {
            stream.delivery_method = Some(api::SubtitleDeliveryMethod::Embed);
        } else if parsed_codec
            .as_ref()
            .is_some_and(|c| {
                crate::device_profile::subtitle_codec_deliverable(
                    c,
                    device_profile.as_ref(),
                    allow_extraction,
                )
            })
        {
            // Extraction feasible (local source, or remote with the setting
            // on) — always prefer it over burning in: lossless, and doesn't
            // force a video re-encode. Same rule the PlaybackInfo filter and
            // the burn-in reason use (`subtitle_codec_deliverable`), so a PGS
            // track is only offered as a `.sup` when the profile declares
            // External PGS support; otherwise it falls through to burn-in.
            external_delivery(stream);
        } else if is_image_sub && subtitle_mode == EmbeddedSubtitleHandling::Burn {
            // Extraction infeasible (or the client can't consume PGS
            // externally): an image subtitle can still be burned in. Text
            // subtitles have no burn-in path in the transcode pipeline, so
            // they fall through to the last branch below regardless of
            // subtitle_mode — same as a stream that survived the upstream
            // feasibility filter only because the client's own profile
            // claims some support for it.
            stream.delivery_method = Some(api::SubtitleDeliveryMethod::Encode);
        }
        // Otherwise: nothing we can do — extraction isn't feasible and it's
        // either a text subtitle (no burn-in path) or subtitle_mode is
        // Strip. Should be rare in practice: the upstream feasibility filter
        // (api/playback.rs, before resolve_default_streams) already drops a
        // stream in this state unless the client's own profile explicitly
        // claims some support for it — that one survives here with no
        // delivery method rather than an External URL that would just fail
        // when fetched.
    }

    // Container attachments (MKV fonts for ASS/SSA): jellyfin-web loads every
    // font one into its libass renderer. They're read from the source like an
    // embedded subtitle, so they're only offered when that's allowed —
    // otherwise drop them rather than advertise URLs that would 404. Always
    // sent as a list, like Jellyfin.
    let attachments = source
        .media_attachments
        .get_or_insert_default();
    if allow_extraction {
        for attachment in attachments.iter_mut() {
            let index = attachment.index;
            attachment.delivery_url = Some(format!(
                "/Videos/{item_id}/{source_id}/Attachments/{index}?ApiKey={access_token}",
            ));
        }
    } else {
        attachments.clear();
    }
}

#[cfg(test)]
mod stream_copy_tests {
    use super::*;

    #[test]
    fn explicit_video_copy_denial_forces_h264_even_without_profile_reasons() {
        let reasons = api::TranscodeReasons::default();
        assert!(requires_video_transcode(&reasons, Some(false)));
        assert!(!requires_video_transcode(&reasons, Some(true)));
        assert!(!requires_video_transcode(&reasons, None));
    }

    #[test]
    fn explicit_audio_copy_denial_forces_aac_even_without_profile_reasons() {
        let reasons = api::TranscodeReasons::default();
        assert!(requires_audio_transcode(&reasons, Some(false)));
        assert!(!requires_audio_transcode(&reasons, Some(true)));
        assert!(!requires_audio_transcode(&reasons, None));
    }

    #[test]
    fn incompatible_source_reasons_still_force_transcoding_when_copy_is_allowed() {
        let mut video_reasons = api::TranscodeReasons::default();
        video_reasons.insert(api::TranscodeReason::VideoCodecNotSupported(
            "hevc".to_string(),
        ));
        assert!(requires_video_transcode(&video_reasons, Some(true)));

        let mut audio_reasons = api::TranscodeReasons::default();
        audio_reasons.insert(api::TranscodeReason::AudioCodecNotSupported(
            "eac3".to_string(),
        ));
        assert!(requires_audio_transcode(&audio_reasons, Some(true)));
    }

    fn make_subtitle_source(
        text_codec: &str,
        image_codec: &str,
    ) -> api::MediaSourceInfo {
        api::MediaSourceInfo {
            id: Uuid::new_v4(),
            media_streams: vec![
                api::MediaStream {
                    codec: Some(text_codec.to_string()),
                    type_: api::MediaStreamType::Subtitle,
                    is_text_subtitle_stream: true,
                    index: 0,
                    ..Default::default()
                },
                api::MediaStream {
                    codec: Some(image_codec.to_string()),
                    type_: api::MediaStreamType::Subtitle,
                    is_text_subtitle_stream: false,
                    index: 1,
                    ..Default::default()
                },
            ],
            ..Default::default()
        }
    }

    #[test]
    fn extraction_feasible_offers_external_delivery_for_text_and_pgs_capable_image_subs()
     {
        // local source, or remote with the setting on: allow_extraction = true.
        // Both text and image subtitles should be offered as External, backed
        // by extraction, regardless of subtitle_mode — but only once the
        // client's profile actually declares it can consume the image
        // format externally (raw PGS; there's no OCR/text conversion for it).
        let mut source = make_subtitle_source("subrip", "hdmv_pgs_subtitle");
        let profile = api::DeviceProfile {
            subtitle_profiles: vec![api::SubtitleProfile {
                format: Some("pgs".to_string()),
                method: Some(api::SubtitleDeliveryMethod::External),
            }],
            ..Default::default()
        };
        apply_subtitle_delivery(
            &mut source,
            Uuid::new_v4(),
            "tok",
            &Some(profile),
            EmbeddedSubtitleHandling::Burn,
            true,
        );
        for stream in &source.media_streams {
            assert_eq!(
                stream.delivery_method,
                Some(api::SubtitleDeliveryMethod::External),
                "stream {:?} should be delivered externally when extraction is feasible \
                 and the client's profile can consume it",
                stream.codec
            );
        }
    }

    #[test]
    fn extraction_feasible_but_client_cant_consume_pgs_falls_back_to_burn() {
        // Regression test: allow_extraction = true but no profile declares
        // PGS support. The image subtitle must NOT be advertised as
        // External — that would produce a .vtt URL the extraction endpoint
        // can't satisfy (no OCR/text conversion for image subtitles) — it
        // should burn in instead when the mode allows it. The text
        // subtitle's extraction never depended on PGS support, so it's
        // unaffected.
        let mut source = make_subtitle_source("subrip", "hdmv_pgs_subtitle");
        apply_subtitle_delivery(
            &mut source,
            Uuid::new_v4(),
            "tok",
            &None,
            EmbeddedSubtitleHandling::Burn,
            true,
        );
        let text = &source.media_streams[0];
        let image = &source.media_streams[1];
        assert_eq!(
            text.delivery_method,
            Some(api::SubtitleDeliveryMethod::External),
            "text subtitle extraction doesn't depend on PGS support"
        );
        assert_eq!(
            image.delivery_method,
            Some(api::SubtitleDeliveryMethod::Encode),
            "image subtitle the client can't consume externally must burn in, \
             not get an unusable vtt URL"
        );
    }

    #[test]
    fn extraction_infeasible_burn_mode_falls_back_to_encode_for_image_only() {
        // remote source, setting off: allow_extraction = false. Burn mode
        // should burn in the image subtitle (Encode) but has no burn-in path
        // for text subtitles, so those get no delivery method at all.
        let mut source = make_subtitle_source("subrip", "hdmv_pgs_subtitle");
        apply_subtitle_delivery(
            &mut source,
            Uuid::new_v4(),
            "tok",
            &None,
            EmbeddedSubtitleHandling::Burn,
            false,
        );
        let text = &source.media_streams[0];
        let image = &source.media_streams[1];
        assert_eq!(
            text.delivery_method, None,
            "text subtitle has no burn-in path and extraction is infeasible"
        );
        assert_eq!(
            image.delivery_method,
            Some(api::SubtitleDeliveryMethod::Encode),
            "image subtitle should burn in when extraction is infeasible"
        );
    }

    #[test]
    fn extraction_infeasible_strip_mode_delivers_neither_stream() {
        let mut source = make_subtitle_source("subrip", "hdmv_pgs_subtitle");
        apply_subtitle_delivery(
            &mut source,
            Uuid::new_v4(),
            "tok",
            &None,
            EmbeddedSubtitleHandling::Strip,
            false,
        );
        for stream in &source.media_streams {
            assert_eq!(
                stream.delivery_method, None,
                "stream {:?} should not be deliverable in strip mode when extraction is infeasible",
                stream.codec
            );
        }
    }

    #[test]
    fn already_external_stream_ignores_extraction_feasibility() {
        // A stream that's already external (e.g. via append_external_subtitles)
        // must keep getting a delivery URL whether or not extraction is
        // feasible — it never needed extraction in the first place.
        let mut source = make_subtitle_source("subrip", "hdmv_pgs_subtitle");
        source.media_streams[0].is_external = true;
        apply_subtitle_delivery(
            &mut source,
            Uuid::new_v4(),
            "real-token",
            &None,
            EmbeddedSubtitleHandling::Strip,
            false,
        );
        let text = &source.media_streams[0];
        assert_eq!(
            text.delivery_method,
            Some(api::SubtitleDeliveryMethod::External)
        );
        assert!(
            text.delivery_url
                .as_deref()
                .unwrap_or_default()
                .contains("ApiKey=real-token"),
            "external stream should still carry a working delivery URL"
        );
        assert!(
            text.is_external,
            "a subtitle file stays external, as Jellyfin reports it"
        );
    }
}
