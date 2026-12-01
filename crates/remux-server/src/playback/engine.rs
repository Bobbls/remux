use anyhow::{Result, anyhow};
#[cfg(unix)]
use libc;
use std::{
    collections::HashMap,
    path::PathBuf,
    process::Stdio,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::RwLock;
use tracing::{debug, error, info, warn};

use crate::{
    common::{TickUnit, ToRunTimeTicks},
    device_profile::{AudioCodec, VideoCodec},
};
use remux_sdks::remux::{EncodingPreset, HardwareAccelerationType, VideoRangeType};

use super::session::{HlsSegmentFile, TranscodeSession, TranscodeState};

pub async fn detect_hardware_acceleration() -> HardwareAccelerationType {
    let detected = probe_hw_accel().await;
    info!(hw_accel = ?detected, "Hardware acceleration detected");
    detected
}

/// Detect the VAAPI driver name for the primary DRM render node.
/// Returns "iHD" for Intel (vendor 0x8086), empty string for others.
/// Probe the VAAPI device by running ffmpeg in verbose mode and inspecting
/// the driver string it reports.  Mirrors Jellyfin's `CheckVaapiDeviceByDriverName`.
///
/// Returns "iHD" for Intel iHD driver, "i965" for Intel legacy, or "" if
/// the device is unavailable or the driver is unknown.
pub async fn detect_vaapi_driver(vaapi_device: &str) -> String {
    let device = if vaapi_device.is_empty() {
        "/dev/dri/renderD128"
    } else {
        vaapi_device
    };

    let result = tokio::process::Command::new(crate::tools::ffmpeg())
        .args([
            "-v",
            "verbose",
            "-hide_banner",
            "-init_hw_device",
            &format!("vaapi=va:{device}"),
        ])
        .output()
        .await;

    let output = match result {
        Ok(o) => String::from_utf8_lossy(&o.stderr).into_owned(),
        Err(e) => {
            warn!("Could not probe VAAPI device for driver detection: {e}");
            return String::new();
        }
    };

    if output.contains("Intel iHD driver") {
        "iHD".to_string()
    } else if output.contains("Intel i965 driver") {
        "i965".to_string()
    } else {
        String::new()
    }
}

/// PCI vendor IDs as reported by `/sys/class/drm/renderD128/device/vendor`.
const PCI_VENDOR_INTEL: &str = "0x8086";
/// NVIDIA's kernel driver creates a DRM render node just like Intel/AMD, but its
/// VA-API shim (nvidia-vaapi-driver) is **decode-only** — `vainfo` reports every
/// profile as `VAEntrypointVLD` and no `VAEntrypointEncSlice`. Selecting VAAPI on
/// NVIDIA therefore always fails at encoder-open time with
/// "No usable encoding entrypoint found", so the vendor must be excluded.
const PCI_VENDOR_NVIDIA: &str = "0x10de";

/// The h264 encoder implementing each acceleration type. Encoder availability is
/// the only trustworthy capability signal — `ffmpeg -hwaccels` lists *decode*
/// methods and says nothing about whether the matching encoder exists.
fn h264_encoder_for(accel: HardwareAccelerationType) -> Option<&'static str> {
    match accel {
        HardwareAccelerationType::Nvenc => Some("h264_nvenc"),
        HardwareAccelerationType::Qsv => Some("h264_qsv"),
        HardwareAccelerationType::Vaapi => Some("h264_vaapi"),
        HardwareAccelerationType::Amf => Some("h264_amf"),
        HardwareAccelerationType::VideoToolbox => Some("h264_videotoolbox"),
        HardwareAccelerationType::V4l2m2m => Some("h264_v4l2m2m"),
        HardwareAccelerationType::Rkmpp => Some("h264_rkmpp"),
        HardwareAccelerationType::None => None,
    }
}

async fn probe_hw_accel() -> HardwareAccelerationType {
    let encoders = match tokio::process::Command::new(ffmpeg_bin())
        .args(["-hide_banner", "-encoders"])
        .output()
        .await
    {
        Ok(out) => String::from_utf8_lossy(&out.stdout).to_string(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            warn!(
                "ffmpeg not found — transcoding and hardware acceleration detection will not work. \
                 Set the FFMPEG_PATH environment variable to the ffmpeg binary path."
            );
            String::new()
        }
        Err(e) => {
            warn!("Could not run ffmpeg to detect encoders: {e}");
            String::new()
        }
    };

    let candidates = hw_accel_candidates(
        &encoders,
        |p| std::path::Path::new(p).exists(),
        || {
            std::fs::read_to_string("/sys/class/drm/renderD128/device/vendor")
                .ok()
                .map(|s| {
                    s.trim()
                        .to_string()
                })
        },
    );

    // A candidate passing the static checks above can still fail to open at
    // runtime (wrong driver, no free session, kernel/userspace mismatch). Prove
    // each one with a real one-frame encode before committing to it.
    for accel in candidates {
        match encoder_smoke_test(accel).await {
            Ok(()) => return accel,
            Err(e) => warn!(
                ?accel,
                error = %e,
                "Hardware encoder failed its smoke test — trying next candidate"
            ),
        }
    }

    HardwareAccelerationType::None
}

/// Run a one-frame encode to prove the accelerator can actually encode.
async fn encoder_smoke_test(accel: HardwareAccelerationType) -> Result<(), String> {
    let Some(encoder) = h264_encoder_for(accel) else {
        return Ok(());
    };

    let mut args: Vec<String> =
        vec!["-hide_banner".into(), "-v".into(), "error".into()];
    // VAAPI and QSV encode from GPU surfaces, so the test frame must be uploaded.
    // NVENC/VideoToolbox/V4L2/RKMPP accept system-memory frames directly.
    let needs_upload = matches!(
        accel,
        HardwareAccelerationType::Vaapi | HardwareAccelerationType::Qsv
    );
    if needs_upload {
        args.extend(["-vaapi_device".into(), "/dev/dri/renderD128".into()]);
    }
    args.extend([
        "-f".into(),
        "lavfi".into(),
        "-i".into(),
        "testsrc=size=320x240:rate=1:duration=1".into(),
    ]);
    if needs_upload {
        args.extend(["-vf".into(), "format=nv12,hwupload".into()]);
    }
    args.extend([
        "-c:v".into(),
        encoder.into(),
        "-f".into(),
        "null".into(),
        "-".into(),
    ]);

    let out = tokio::process::Command::new(ffmpeg_bin())
        .args(&args)
        .output()
        .await
        .map_err(|e| format!("could not spawn ffmpeg: {e}"))?;

    if out
        .status
        .success()
    {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&out.stderr)
            .trim()
            .to_string())
    }
}

/// Acceleration types viable on this host, in preference order.
///
/// `encoders_output` is the stdout of `ffmpeg -encoders`.
pub(crate) fn hw_accel_candidates(
    encoders_output: &str,
    device_exists: impl Fn(&str) -> bool,
    drm_vendor: impl Fn() -> Option<String>,
) -> Vec<HardwareAccelerationType> {
    // `ffmpeg -encoders` rows look like " V....D h264_nvenc  NVIDIA NVENC ...".
    let has_encoder = |name: &str| {
        encoders_output
            .lines()
            .any(|l| {
                l.split_whitespace()
                    .nth(1)
                    == Some(name)
            })
    };

    let has_render_node = device_exists("/dev/dri/renderD128");
    let vendor = drm_vendor();
    let is_intel = vendor.as_deref() == Some(PCI_VENDOR_INTEL);
    let is_nvidia = vendor.as_deref() == Some(PCI_VENDOR_NVIDIA);

    let viable = |accel: HardwareAccelerationType| -> bool {
        let encoder_present = h264_encoder_for(accel).is_some_and(has_encoder);
        encoder_present
            && match accel {
                HardwareAccelerationType::Nvenc => device_exists("/dev/nvidia0"),
                HardwareAccelerationType::Qsv => has_render_node && is_intel,
                HardwareAccelerationType::Vaapi => has_render_node && !is_nvidia,
                HardwareAccelerationType::VideoToolbox => cfg!(target_os = "macos"),
                HardwareAccelerationType::V4l2m2m => device_exists("/dev/video0"),
                HardwareAccelerationType::Rkmpp => device_exists("/dev/mpp_service"),
                HardwareAccelerationType::Amf | HardwareAccelerationType::None => false,
            }
    };

    [
        HardwareAccelerationType::Nvenc,
        HardwareAccelerationType::Qsv,
        HardwareAccelerationType::Vaapi,
        HardwareAccelerationType::VideoToolbox,
        HardwareAccelerationType::V4l2m2m,
        HardwareAccelerationType::Rkmpp,
    ]
    .into_iter()
    .filter(|a| viable(*a))
    .collect()
}

/// First viable acceleration type, ignoring runtime validation.
#[cfg(test)]
pub(crate) fn select_hw_accel(
    encoders_output: &str,
    device_exists: impl Fn(&str) -> bool,
    drm_vendor: impl Fn() -> Option<String>,
) -> HardwareAccelerationType {
    hw_accel_candidates(encoders_output, device_exists, drm_vendor)
        .first()
        .copied()
        .unwrap_or(HardwareAccelerationType::None)
}

/// Substrings that identify a failure originating in the hardware encoder or its
/// device stack, as opposed to an I/O, network, or muxer fault that merely
/// occurred while hardware acceleration was enabled.
const HW_FAILURE_SIGNATURES: &[&str] = &[
    "no usable encoding entrypoint",
    "error while opening encoder",
    "could not open encoder",
    "openencodesessionex failed",
    "initializeencoder failed",
    "no capable devices found",
    "cannot load libcuda",
    "device creation failed",
    "failed to create",
    "hwupload",
    "impossible to convert between the formats",
    "function not implemented",
    "the requested vaprofile is not supported",
    "no nvenc capable devices",
];

/// Whether ffmpeg's stderr implicates the hardware encoder itself.
///
/// Returning false for an unrelated fault keeps the session on hardware; the old
/// behaviour blamed HW accel for *any* non-zero exit, so a missing output
/// directory would silently downgrade a session to libx264 for its whole life.
pub(crate) fn is_hw_encoder_failure(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    HW_FAILURE_SIGNATURES
        .iter()
        .any(|sig| lower.contains(sig))
}

/// Stderr signatures implicating the INPUT side of the pipeline: the remote
/// source read failed (flaky debrid/HTTP stream). Only these justify an
/// auto-restart at the last produced segment; encoder and output faults take
/// their own paths.
const INPUT_FAILURE_SIGNATURES: &[&str] = &[
    "error during demuxing",
    "error opening input",
    "connection reset by peer",
    "connection refused",
    "connection timed out",
];

/// Whether ffmpeg's stderr implicates a read failure of the input source.
/// Output-side I/O (e.g. a full disk) must not trigger a restart loop, so a
/// bare "input/output error" only counts alongside ffmpeg's `in#0` marker.
pub(crate) fn is_input_source_failure(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    INPUT_FAILURE_SIGNATURES
        .iter()
        .any(|sig| lower.contains(sig))
        || (lower.contains("in#0") && lower.contains("input/output error"))
}

/// Consecutive hardware-encoder failures before hardware is abandoned
/// process-wide. Without this, every new session re-attempts a doomed encoder,
/// burning one wasted ffmpeg spawn apiece.
const HW_FAILURE_LIMIT: u32 = 3;
static HW_FAILURES: AtomicU32 = AtomicU32::new(0);
static HW_LOCKED_OUT: AtomicBool = AtomicBool::new(false);

fn note_hw_failure(accel: HardwareAccelerationType) {
    let failures = HW_FAILURES.fetch_add(1, Ordering::Relaxed) + 1;
    if failures >= HW_FAILURE_LIMIT && !HW_LOCKED_OUT.swap(true, Ordering::Relaxed) {
        warn!(
            ?accel,
            failures,
            "Hardware encoding failed {HW_FAILURE_LIMIT} times — falling back to software for \
             all new sessions until restart"
        );
    }
}

fn note_hw_success() {
    HW_FAILURES.store(0, Ordering::Relaxed);
}

fn hw_accel_locked_out() -> bool {
    HW_LOCKED_OUT.load(Ordering::Relaxed)
}

/// Map the shared x264-style preset onto NVENC's p1..p7 scale (p1 fastest).
fn nvenc_preset(preset: EncodingPreset) -> &'static str {
    match preset {
        EncodingPreset::Ultrafast => "p1",
        EncodingPreset::Superfast => "p2",
        EncodingPreset::Veryfast => "p3",
        EncodingPreset::Faster | EncodingPreset::Fast => "p4",
        EncodingPreset::Medium => "p5",
        EncodingPreset::Slow => "p6",
        EncodingPreset::Slower | EncodingPreset::Slowest => "p7",
    }
}

/// An active viewer is guaranteed this much encoded media ahead.
const GUARANTEED_BUFFER_SECS: u32 = 180;
/// During otherwise idle capacity one session may race toward completion.
const IDLE_FILL_BUFFER_SECS: u32 = 86_400;
/// A speculative Item Details warmup must never download an entire episode.
const PREWARM_BUFFER_SECS: u32 = 12;
/// Protect remote sources and the encoder from a thundering herd of cold starts.
const STARTUP_PRIORITY_SLOTS: usize = 2;
/// Rotate the idle completion slot so one long episode cannot monopolize it.
const IDLE_FILL_QUANTUM_SECS: u64 = 60;
/// Seconds behind the playback position before a segment is eligible for deletion.
const SEGMENT_KEEP_SECS: u32 = 30;

#[derive(Debug, Clone)]
struct BufferDemand {
    ahead_secs: u32,
    prewarm: bool,
    first_seen: Instant,
    last_seen: Instant,
    last_fill_turn: u64,
}

#[derive(Debug, Default)]
struct AdaptiveBufferState {
    sessions: HashMap<String, BufferDemand>,
    filler: Option<(String, Instant)>,
    fill_turn: u64,
}

impl AdaptiveBufferState {
    fn target_for(
        &mut self,
        session_id: &str,
        ahead_secs: u32,
        prewarm: bool,
        segment_length: u32,
        now: Instant,
    ) -> u32 {
        self.sessions
            .retain(|_, demand| {
                now.saturating_duration_since(demand.last_seen) < Duration::from_secs(5)
            });
        let demand = self
            .sessions
            .entry(session_id.to_string())
            .or_insert(BufferDemand {
                ahead_secs,
                prewarm,
                first_seen: now,
                last_seen: now,
                last_fill_turn: 0,
            });
        demand.ahead_secs = ahead_secs;
        demand.prewarm = prewarm;
        demand.last_seen = now;

        if prewarm {
            return PREWARM_BUFFER_SECS;
        }

        let mut startups = self
            .sessions
            .iter()
            .filter(|(_, candidate)| {
                !candidate.prewarm && candidate.ahead_secs < GUARANTEED_BUFFER_SECS
            })
            .map(|(id, candidate)| (id.clone(), candidate.first_seen))
            .collect::<Vec<_>>();
        startups.sort_by_key(|(_, first_seen)| *first_seen);
        if !startups.is_empty() {
            self.filler = None;
            if startups
                .iter()
                .take(STARTUP_PRIORITY_SLOTS)
                .any(|(id, _)| id == session_id)
            {
                return GUARANTEED_BUFFER_SECS;
            }
            // Non-priority sessions may still produce one complete segment so
            // their manifest becomes playable while they await a startup slot.
            return ahead_secs.max(segment_length);
        }

        let filler_expired = self
            .filler
            .as_ref()
            .is_none_or(|(id, started)| {
                !self
                    .sessions
                    .contains_key(id)
                    || now.saturating_duration_since(*started)
                        >= Duration::from_secs(IDLE_FILL_QUANTUM_SECS)
            });
        if filler_expired {
            self.fill_turn = self
                .fill_turn
                .saturating_add(1);
            let next = self
                .sessions
                .iter()
                .filter(|(_, candidate)| !candidate.prewarm)
                .min_by_key(|(_, candidate)| candidate.last_fill_turn)
                .map(|(id, _)| id.clone());
            self.filler = next.map(|id| {
                if let Some(candidate) = self
                    .sessions
                    .get_mut(&id)
                {
                    candidate.last_fill_turn = self.fill_turn;
                }
                (id, now)
            });
        }

        if self
            .filler
            .as_ref()
            .is_some_and(|(id, _)| id == session_id)
        {
            IDLE_FILL_BUFFER_SECS
        } else {
            GUARANTEED_BUFFER_SECS
        }
    }

    fn remove(&mut self, session_id: &str) {
        self.sessions
            .remove(session_id);
        if self
            .filler
            .as_ref()
            .is_some_and(|(id, _)| id == session_id)
        {
            self.filler = None;
        }
    }
}

static ADAPTIVE_BUFFER_STATE: LazyLock<Mutex<AdaptiveBufferState>> =
    LazyLock::new(|| Mutex::new(AdaptiveBufferState::default()));

fn adaptive_buffer_limit_secs(
    session_id: &str,
    ahead_secs: u32,
    prewarm: bool,
    segment_length: u32,
) -> u32 {
    ADAPTIVE_BUFFER_STATE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .target_for(
            session_id,
            ahead_secs,
            prewarm,
            segment_length,
            Instant::now(),
        )
}

fn remove_adaptive_buffer_session(session_id: &str) {
    ADAPTIVE_BUFFER_STATE
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(session_id);
}

fn ffmpeg_bin() -> String {
    std::env::var("FFMPEG_PATH").unwrap_or_else(|_| "ffmpeg".into())
}

/// Send SIGSTOP/SIGCONT to a process by PID on Unix.
#[cfg(unix)]
fn send_signal(pid: u32, sig: libc::c_int) {
    unsafe { libc::kill(pid as libc::pid_t, sig) };
}
#[cfg(not(unix))]
fn send_signal(_pid: u32, _sig: i32) {}

/// Spawn the buffer-throttle task. It pauses/resumes ffmpeg so it never
/// encodes more than MAX_BUFFER_SECS ahead of what the client has requested.
///
/// A live stream is never paused: the source keeps sending, so a stopped
/// ffmpeg falls behind or loses the connection, and a client that sends no
/// progress reports would read as "nothing played" and stall after
/// MAX_BUFFER_SECS. Jellyfin throttles only recorded files. Its segments are
/// kept for LIVE_REWIND_SECS (ffmpeg's sliding playlist deletes them), so a
/// viewer can pause and rewind.
///
/// `start_index` is this run's `-start_number` (see `segment_start_index`):
/// segment file names are numbered from the seek position, not from 0, so
/// it must be subtracted from whatever index ffmpeg has reached before
/// converting to a duration — otherwise a seek into the middle of a long
/// file reads as already having buffered the seek offset itself and pauses
/// ffmpeg almost immediately.
fn spawn_buffer_monitor(
    output_dir: PathBuf,
    segment_length: u32,
    start_index: u32,
    playback_offset_secs: Arc<AtomicU32>,
    prewarm: Arc<AtomicBool>,
    ffmpeg_pid: Arc<AtomicU32>,
    mut stop_rx: tokio::sync::oneshot::Receiver<()>,
    play_session_id: String,
    is_live: bool,
) {
    tokio::spawn(async move {
        let mut paused = false;
        let mut ticks: u32 = 0;
        loop {
            tokio::select! {
                _ = &mut stop_rx => break,
                _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
            }
            ticks += 1;

            let pid = ffmpeg_pid.load(Ordering::Relaxed);
            let buffered_secs = buffered_secs_from_segments(
                highest_segment_index(&output_dir),
                start_index,
                segment_length,
            );
            // playback_offset_secs is how far the client has actually played
            // relative to the start of this transcode session (from progress reports).
            let playback_secs = playback_offset_secs.load(Ordering::Relaxed);

            let ahead = buffered_secs.saturating_sub(playback_secs);
            let is_prewarm = prewarm.load(Ordering::Relaxed);
            let max_buffer_secs = adaptive_buffer_limit_secs(
                &play_session_id,
                ahead,
                is_prewarm,
                segment_length,
            );

            if pid != 0 && !paused && ahead >= max_buffer_secs {
                debug!(
                    play_session_id,
                    pid,
                    ahead,
                    prewarm = is_prewarm,
                    "Buffer full — pausing ffmpeg"
                );
                #[cfg(unix)]
                send_signal(pid, libc::SIGSTOP);
                paused = true;
            } else if pid != 0
                && paused
                && ahead < max_buffer_secs.saturating_sub(segment_length * 2)
            {
                debug!(
                    play_session_id,
                    pid, ahead, "Buffer drained — resuming ffmpeg"
                );
                #[cfg(unix)]
                send_signal(pid, libc::SIGCONT);
                paused = false;
            }

            // Every 30 seconds, delete segments that are no longer needed.
            if ticks % 30 == 0 {
                if let Some(cutoff_idx) =
                    cleanup_cutoff(is_live, playback_secs, segment_length)
                {
                    delete_old_segments(&output_dir, cutoff_idx);
                }
            }
        }

        // Ensure ffmpeg isn't left paused when we stop monitoring.
        if paused {
            let pid = ffmpeg_pid.load(Ordering::Relaxed);
            if pid != 0 {
                #[cfg(unix)]
                send_signal(pid, libc::SIGCONT);
            }
        }
        remove_adaptive_buffer_session(&play_session_id);
    });
}

/// The segment index below which segments can be deleted, if any: a few
/// seconds behind the playback position of a recorded stream. A live stream
/// has none, as its sliding playlist (see `LIVE_REWIND_SECS`) already deletes
/// what it no longer lists, and clients may report no position at all.
fn cleanup_cutoff(
    is_live: bool,
    playback_secs: u32,
    segment_length: u32,
) -> Option<u32> {
    if is_live || playback_secs <= SEGMENT_KEEP_SECS {
        return None;
    }
    let cutoff = (playback_secs - SEGMENT_KEEP_SECS) / segment_length.max(1);
    (cutoff > 0).then_some(cutoff)
}

/// Parses the numeric index out of a segment filename — `segment_00042.ts`,
/// `segment_00042.m4s`, etc. Extension-agnostic on purpose: HEVC-copy
/// sessions write fMP4 `.m4s` segments instead of `.ts`, and every caller
/// here only cares about the index, not the container.
fn segment_index(name: &str) -> Option<u32> {
    name.rsplit('_')
        .next()?
        .split('.')
        .next()?
        .parse()
        .ok()
}

/// Delete segment files whose index is less than `cutoff_idx`.
fn delete_old_segments(dir: &PathBuf, cutoff_idx: u32) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(idx) = segment_index(&name.to_string_lossy()) else {
            continue;
        };
        if idx < cutoff_idx {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// Highest segment index currently on disk, or `None` if there are no
/// segments yet. Used instead of a file count so the buffer-ahead
/// calculation in `spawn_buffer_monitor` stays correct after
/// `delete_old_segments` starts pruning old segments (file count would
/// then undercount how far ffmpeg has actually gotten).
fn highest_segment_index(dir: &PathBuf) -> Option<u32> {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .filter(|e| {
                    HlsSegmentFile::parse(
                        &e.file_name()
                            .to_string_lossy(),
                    )
                    .is_some()
                })
                .count() as u32
        })
        .max()
}

/// The HLS segment index a seek offset lands on — this session's
/// `-start_number` / `#EXT-X-MEDIA-SEQUENCE` base. Segment files are named
/// from this index, not from 0, so anything comparing segment indexes across
/// a seek (the buffer monitor, the playlist) must account for it.
fn segment_start_index(start_time_ticks: Option<i64>, segment_length: u32) -> u32 {
    start_time_ticks
        .map(|t| (t as f64 / 10_000_000.0 / segment_length as f64).floor() as u32)
        .unwrap_or(0)
}

fn max_segment_index(dir: &PathBuf) -> Option<u32> {
    std::fs::read_dir(dir)
        .ok()?
        .flatten()
        .filter_map(|e| {
            HlsSegmentFile::parse(
                &e.file_name()
                    .to_string_lossy(),
            )
            .map(|segment| segment.index())
        })
        .max()
}

/// Cumulative ticks up to the start of segment `before_idx`, summed from the
/// EXTINF durations of ffmpeg's own playlist. Non-uniform segmentation (a
/// short first segment) makes `index * segment_length` wrong by seconds, so
/// the playlist is the authority; falls back to the uniform estimate when
/// nothing usable is listed.
fn cumulative_segment_ticks(
    playlist: &str,
    before_idx: u32,
    segment_length: u32,
) -> i64 {
    let mut total_secs = 0f64;
    let mut pending_duration: Option<f64> = None;
    let mut counted = false;
    for line in playlist.lines() {
        if let Some(raw) = line.strip_prefix("#EXTINF:") {
            pending_duration = raw
                .trim_end_matches(',')
                .parse::<f64>()
                .ok();
            continue;
        }
        if line.starts_with('#')
            || line
                .trim()
                .is_empty()
        {
            continue;
        }
        let Some(segment) = HlsSegmentFile::parse(line.trim()) else {
            pending_duration = None;
            continue;
        };
        if segment.index() < before_idx {
            if let Some(duration) = pending_duration.take() {
                total_secs += duration;
                counted = true;
            }
        }
    }
    if counted {
        (total_secs * 10_000_000.0).round() as i64
    } else {
        before_idx as i64 * segment_length as i64 * 10_000_000
    }
}

/// Parameters for starting a new HLS transcode job.
#[derive(Debug, Clone)]
pub struct TranscodeParams {
    pub audio_sample_rate: Option<u32>,
    pub input_url: String,
    /// The probe found the input to be HLS, whatever its URL says.
    pub input_is_hls: bool,
    pub output_dir: PathBuf,
    pub video_codec: CodecTarget,
    pub audio_codec: CodecTarget,
    pub segment_length: u32, // seconds (default 6)
    pub start_time_ticks: Option<i64>,
    /// Sequence number assigned to the first output segment. A new playback
    /// generation always starts at zero even when its source seek is non-zero;
    /// segment-driven recovery may preserve the requested local sequence.
    pub hls_start_number: u32,
    /// Short first segment for faster first frame. Encoded video forces
    /// keyframes at `first + n*segment_length` so only the opener is short;
    /// copied video keeps the source GOP, so its whole stream runs at this
    /// shorter cadence. None keeps every segment at `segment_length`.
    pub first_segment_length_secs: Option<u32>,
    pub max_width: Option<u32>,
    pub max_height: Option<u32>,
    pub video_bitrate: Option<u32>,
    pub audio_bitrate: Option<u32>,
    pub audio_channels: Option<u32>,
    pub audio_stream_index: Option<i32>,
    pub subtitle_stream_index: Option<i32>,
    pub burn_subtitle: bool,
    /// Native dimensions of the subtitle bitmap (PGS canvas size), used to
    /// scale the subtitle to match the output video resolution.
    pub subtitle_width: Option<u32>,
    pub subtitle_height: Option<u32>,
    pub encoding_preset: Option<EncodingPreset>,
    /// Codec of the source video stream (e.g. "hevc", "h264"), used to apply
    /// codec-specific output flags such as `-tag:v hvc1` for HEVC in HLS.
    pub source_video_codec: Option<String>,
    /// Codec of the source audio stream (e.g. "aac", "ac3"), used to apply
    /// codec-specific bitstream filters such as `aac_adtstoasc` when copying.
    pub source_audio_codec: Option<String>,
    /// The selected VOD source already has persisted ProbeDB/ffprobe stream
    /// metadata. Start with a smaller ffmpeg analysis window; any non-encoder
    /// startup failure retries once with the conservative full budget.
    pub trusted_probe_data: bool,
    /// Effective frame rate of the selected source video stream. NVENC needs an
    /// explicit frame-based GOP in addition to timestamp-forced keyframes so
    /// the HLS muxer can finalize segments while a remote VOD is still open.
    pub source_frame_rate: Option<f32>,
    pub hardware_acceleration_type: HardwareAccelerationType,
    /// VAAPI render device path.
    pub vaapi_device: String,
    /// VAAPI driver name (e.g. "iHD" for Intel). Empty string means auto-detect.
    pub vaapi_driver: String,
    /// HDR type of the source video, used to decide whether tone-mapping or
    /// SDR colour-space override is needed.
    pub source_video_range_type: Option<VideoRangeType>,
    /// Software HDR→SDR tonemapping via tonemapx filter (CPU).
    pub enable_tonemapping: bool,
    /// Hardware HDR→SDR tonemapping via tonemap_vaapi (Intel VAAPI/QSV only).
    pub enable_vpp_tonemapping: bool,
    /// Algorithm for tonemapx: hable, reinhard, mobius, bt2390, bt2446a, none.
    pub tonemapping_algorithm: String,
    /// Desaturation coefficient for tonemapx.
    pub tonemapping_desat: f32,
    /// Peak luminance for tonemapx (nits). 0 = auto.
    pub tonemapping_peak: f32,
    /// When false, HEVC encoding requests fall back to H.264.
    pub allow_hevc_encoding: bool,
    /// When false, AV1 encoding requests fall back to H.264.
    pub allow_av1_encoding: bool,
    /// CRF quality for software H.264 (libx264).
    pub h264_crf: u32,
    /// True for live TV / RTSP streams — disables seeking and enables auto-restart on exit.
    pub is_live: bool,
    /// Apply `loudnorm=I=-14:TP=-1:LRA=11` when transcoding audio. Has no effect
    /// when audio_codec is "copy". See EncodingOptions::normalize_audio_loudness.
    pub normalize_audio_loudness: bool,
}

impl Default for TranscodeParams {
    fn default() -> Self {
        Self {
            audio_sample_rate: None,
            input_url: String::new(),
            input_is_hls: false,
            output_dir: PathBuf::new(),
            video_codec: CodecTarget::Copy,
            audio_codec: CodecTarget::Transcode("aac".into()),
            segment_length: 6,
            start_time_ticks: None,
            hls_start_number: 0,
            first_segment_length_secs: None,
            max_width: None,
            max_height: None,
            video_bitrate: None,
            audio_bitrate: None,
            audio_channels: None,
            audio_stream_index: None,
            subtitle_stream_index: None,
            burn_subtitle: false,
            subtitle_width: None,
            subtitle_height: None,
            encoding_preset: None,
            source_video_codec: None,
            source_audio_codec: None,
            trusted_probe_data: false,
            source_frame_rate: None,
            hardware_acceleration_type: HardwareAccelerationType::None,
            vaapi_device: "/dev/dri/renderD128".to_string(),
            vaapi_driver: String::new(),
            source_video_range_type: None,
            enable_tonemapping: false,
            enable_vpp_tonemapping: false,
            tonemapping_algorithm: "hable".to_string(),
            tonemapping_desat: 0.0,
            tonemapping_peak: 0.0,
            allow_hevc_encoding: false,
            allow_av1_encoding: false,
            h264_crf: 23,
            is_live: false,
            normalize_audio_loudness: false,
        }
    }
}

/// Sample-entry tag for a stream-copied HEVC track. The real decision belongs
/// to `DeviceProfileExt::hevc_copy_tag`, which weighs the client's declared
/// constraints against the source's own fourcc at PlaybackInfo time and hands
/// the answer down on the transcode URL. This only narrows that answer back to
/// the two legal values, falling back to `hvc1` for requests that carry no tag
/// at all — a direct hit on the stream endpoint, or a session predating the
/// parameter.
fn hevc_copy_tag(tag: Option<&str>) -> &str {
    match tag {
        Some(t) if t.eq_ignore_ascii_case("hev1") => "hev1",
        _ => "hvc1",
    }
}

/// Return the expected output video dimensions based on transcode params.
fn output_dimensions(params: &TranscodeParams) -> (Option<u32>, Option<u32>) {
    (params.max_width, params.max_height)
}

/// Calculate an NVENC GOP matching the requested HLS segment duration.
///
/// Remote probes do not always provide a usable frame rate. Fall back to 30
/// fps in that case; timestamp-based `-force_key_frames` remains the authority
/// for the exact wall-clock boundary.
fn nvenc_hls_gop_size(frame_rate: Option<f32>, segment_length: u32) -> u32 {
    const FALLBACK_FRAME_RATE: f32 = 30.0;
    const MAX_REASONABLE_FRAME_RATE: f32 = 240.0;

    let frame_rate = frame_rate
        .filter(|rate| {
            rate.is_finite() && *rate >= 1.0 && *rate <= MAX_REASONABLE_FRAME_RATE
        })
        .unwrap_or(FALLBACK_FRAME_RATE);
    let segment_length = segment_length.max(1);

    (frame_rate * segment_length as f32)
        .round()
        .max(1.0) as u32
}

/// Return the ffmpeg input args that enable hardware-accelerated decoding.
/// These are placed **before** the `-i` flag.
fn hw_input_args(
    accel: HardwareAccelerationType,
    vaapi_device: &str,
    vaapi_driver: &str,
) -> Vec<String> {
    // Build the vaapi init_hw_device string, appending ",driver=X" when known.
    // For QSV we always fall back to "iHD" because QSV is Intel-only.
    let effective_driver = |fallback: &'static str| -> String {
        if vaapi_driver.is_empty() {
            fallback.to_string()
        } else {
            vaapi_driver.to_string()
        }
    };
    let vaapi_init = |alias: &str, driver: &str| {
        let driver_opt = if driver.is_empty() {
            String::new()
        } else {
            format!(",driver={driver}")
        };
        format!("vaapi={alias}:{vaapi_device}{driver_opt}")
    };

    match accel {
        // Follow upstream's CUDA decode path and retain the CUDA surface for
        // the local scale_cuda/tonemap_cuda filter chain and NVENC encoder.
        HardwareAccelerationType::Nvenc => vec![
            "-hwaccel".into(),
            "cuda".into(),
            "-hwaccel_output_format".into(),
            "cuda".into(),
        ],
        HardwareAccelerationType::Vaapi => {
            // Initialise the VAAPI device via init_hw_device so that the
            // driver= option takes effect (fixes iHD resolution on Intel).
            // Frames are decoded in software; hwupload in the filter chain
            // uploads the scaled frame to the VAAPI device for encoding.
            let driver = effective_driver("");
            vec![
                "-init_hw_device".into(),
                vaapi_init("va", &driver),
                "-filter_hw_device".into(),
                "va".into(),
            ]
        }
        HardwareAccelerationType::Qsv => {
            // QSV is Intel-only, so always use iHD as the VAAPI driver.
            // On Linux, QSV is derived from a VAAPI device.  We initialise the
            // VAAPI device first (with an explicit driver so iHD is found on
            // Intel), derive a QSV device from it, then use VAAPI for hardware-
            // assisted decoding.  Frames stay in GPU memory; scale_vaapi +
            // hwmap map them to a QSV surface for the QSV encoder.
            let driver = effective_driver("iHD");
            vec![
                "-init_hw_device".into(),
                vaapi_init("va", &driver),
                "-init_hw_device".into(),
                "qsv=qs@va".into(),
                "-filter_hw_device".into(),
                "qs".into(),
                "-hwaccel".into(),
                "vaapi".into(),
                "-hwaccel_output_format".into(),
                "vaapi".into(),
            ]
        }
        HardwareAccelerationType::VideoToolbox => {
            vec!["-hwaccel".into(), "videotoolbox".into()]
        }
        HardwareAccelerationType::Amf => vec!["-hwaccel".into(), "d3d11va".into()],
        HardwareAccelerationType::Rkmpp => vec!["-hwaccel".into(), "rkmpp".into()],
        // v4l2m2m and None: software decode
        _ => vec![],
    }
}

/// Map a software encoder name to the equivalent hardware encoder name.
/// Returns the original name unchanged if the codec should not be re-mapped
/// (e.g. "copy", "libvpx-vp9") or if `accel` is None.
fn hw_encoder_name(base: &str, accel: HardwareAccelerationType) -> String {
    let suffix = match accel {
        HardwareAccelerationType::Nvenc => "_nvenc",
        HardwareAccelerationType::Vaapi => "_vaapi",
        HardwareAccelerationType::Qsv => "_qsv",
        HardwareAccelerationType::Amf => "_amf",
        HardwareAccelerationType::VideoToolbox => "_videotoolbox",
        HardwareAccelerationType::V4l2m2m => "_v4l2m2m",
        HardwareAccelerationType::Rkmpp => "_rkmpp",
        _ => return base.to_string(),
    };
    match base {
        "libx264" => format!("h264{suffix}"),
        "libx265" => format!("hevc{suffix}"),
        other => other.to_string(),
    }
}

/// Append any filter steps required by the hardware encoder after the
/// scale/video filter chain (e.g. hwupload for VAAPI).
fn hw_filter_suffix(accel: HardwareAccelerationType) -> Option<String> {
    match accel {
        // VAAPI encoder requires frames in VAAPI memory; upload them after scaling.
        HardwareAccelerationType::Vaapi => Some("format=nv12,hwupload".to_string()),
        // QSV: frames are in VAAPI memory after decode; map them to a QSV surface
        // for the QSV encoder.  scale_vaapi (the scale step) already converted the
        // pixel format, so we only need the device remap here.
        HardwareAccelerationType::Qsv => {
            Some("hwmap=derive_device=qsv,format=qsv".to_string())
        }
        _ => None,
    }
}

/// Build a scale filter string for FFmpeg, if needed.
fn build_scale_filter(params: &TranscodeParams) -> Option<String> {
    match (params.max_width, params.max_height) {
        (Some(w), Some(h)) => Some(format!(
            "scale='min({},iw)':'min({},ih)':force_original_aspect_ratio=decrease",
            w, h
        )),
        (Some(w), None) => Some(format!("scale='min({},iw)':-2", w)),
        (None, Some(h)) => Some(format!("scale=-2:'min({},ih)'", h)),
        _ => None,
    }
}

fn build_cuda_video_filter(params: &TranscodeParams, hdr: bool) -> String {
    let scale = match (params.max_width, params.max_height) {
        (Some(w), Some(h)) => format!(
            "scale_cuda=w='min({w},iw)':h='min({h},ih)':format=yuv420p:force_original_aspect_ratio=decrease"
        ),
        (Some(w), None) => format!("scale_cuda=w='min({w},iw)':h=-2:format=yuv420p"),
        (None, Some(h)) => format!("scale_cuda=w=-2:h='min({h},ih)':format=yuv420p"),
        _ => "scale_cuda=format=yuv420p".to_string(),
    };
    if hdr {
        format!("tonemap_cuda=format=yuv420p,{scale}")
    } else {
        scale
    }
}

/// Build a VAAPI hardware scale filter for QSV transcoding.
///
/// Both QSV and plain VAAPI decode via `-hwaccel vaapi`, so frames live in
/// VAAPI GPU memory either way — we must use `scale_vaapi` instead of the CPU
/// `scale` filter. Always returns `Some` — at minimum a format-conversion
/// pass keeps the pool sized/formatted consistently for whatever the
/// accelerator's `hw_filter_suffix` does next (a further hop into QSV memory,
/// or nothing at all for a native VAAPI encoder).
/// `extra_hw_frames=24` follows Jellyfin's recommendation for VAAPI VPP pools.
///
/// GPU tone mappers need the 10-bit P010 surface: fed NV12, `tonemap_vaapi`
/// reads the truncated 8-bit PQ samples as full-range HDR and outputs a solid
/// cyan frame. Scale to P010 on those paths and let the tone map emit NV12,
/// as Jellyfin does.
fn build_vaapi_scale_filter(
    treatment: HdrTreatment,
    max_width: Option<u32>,
    max_height: Option<u32>,
) -> String {
    let fmt = match treatment {
        HdrTreatment::VppTonemap | HdrTreatment::OclTonemap => "p010",
        _ => "nv12",
    };
    match (max_width, max_height) {
        (Some(w), Some(h)) => format!(
            "scale_vaapi=w='min({w},iw)':h='min({h},ih)':format={fmt}:extra_hw_frames=24:force_original_aspect_ratio=decrease"
        ),
        (Some(w), None) => {
            format!("scale_vaapi=w='min({w},iw)':h=-2:format={fmt}:extra_hw_frames=24")
        }
        (None, Some(h)) => {
            format!("scale_vaapi=w=-2:h='min({h},ih)':format={fmt}:extra_hw_frames=24")
        }
        _ => format!("scale_vaapi=format={fmt}:extra_hw_frames=24"),
    }
}

/// Main-video chain for QSV when frames stay on the GPU from decode to encode:
/// `scale_vaapi` on the VAAPI-decoded surface, then the accelerator's suffix
/// (VPP tone map, BT.709 relabel, or plain `hwmap` into QSV memory). Used for
/// both the `-vf` path and the `overlay_qsv` main branch — QSV-only, since
/// `overlay_qsv` has no VAAPI equivalent (see `supports_gpu_resident_overlay`).
fn build_vaapi_main_video(
    accel: &dyn Accelerator,
    treatment: HdrTreatment,
    tonemap: &TonemapOptions,
    max_width: Option<u32>,
    max_height: Option<u32>,
) -> String {
    let scale = build_vaapi_scale_filter(treatment, max_width, max_height);
    match accel.hw_filter_suffix(treatment, tonemap) {
        Some(suffix) => format!("{scale},{suffix}"),
        None => scale,
    }
}

/// True when the pipeline keeps frames in GPU memory end to end on QSV or
/// plain VAAPI — both decode via `-hwaccel vaapi`. Only an explicit software
/// tone map pulls frames onto the CPU; every other HDR treatment stays
/// resident for scale/tone-map purposes. This is *not* the right check for
/// subtitle burn-in GPU residency — `overlay_qsv` has no VAAPI equivalent, so
/// that decision uses `Accelerator::supports_gpu_resident_overlay` instead,
/// which stays QSV-only.
fn hw_gpu_resident(accel: &dyn Accelerator, treatment: HdrTreatment) -> bool {
    matches!(
        accel.as_type(),
        HardwareAccelerationType::Qsv | HardwareAccelerationType::Vaapi
    ) && treatment != HdrTreatment::SwTonemap
}

/// Build the main video processing chain for a CPU-based subtitle overlay.
///
/// Applies optional scaling and, for HDR sources, the appropriate colour treatment:
/// - `do_sw_tonemap` → tonemapx (outputs yuv420p SDR)
/// - HDR without tonemap → setparams clears BT.2020/PQ metadata + format=yuv420p
/// - SDR → plain scale (or empty string if no scale needed)
fn build_cpu_main_video_filters(
    scale: Option<String>,
    hdr: bool,
    do_sw_tonemap: bool,
    algo: &str,
    desat: f32,
    peak: f32,
) -> String {
    let scale_part = scale.unwrap_or_default();
    if !hdr {
        return scale_part;
    }
    let hdr_part = if do_sw_tonemap {
        format!(
            "tonemapx=tonemap={algo}:desat={desat:.1}:peak={peak:.1}:t=bt709:m=bt709:p=bt709:format=yuv420p"
        )
    } else {
        "setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709,format=yuv420p"
            .to_string()
    };
    if scale_part.is_empty() {
        hdr_part
    } else {
        format!("{scale_part},{hdr_part}")
    }
}

/// Compose a filter_complex string for a CPU-based (non-QSV) subtitle overlay.
///
/// Places `sub_preproc` on the subtitle stream, composites it over `main_video`
/// via `overlay`, then optionally passes through `hw_suffix` (e.g.
/// `format=nv12,hwupload` for VAAPI) before the final `[v]` output.
fn build_cpu_overlay_complex(
    sub_idx: i32,
    sub_preproc: &str,
    main_video: &str,
    hw_suffix: Option<&str>,
) -> String {
    let overlay = "overlay=eof_action=pass:repeatlast=0";
    if main_video.is_empty() {
        match hw_suffix {
            Some(suf) => format!(
                "[0:{sub_idx}]{sub_preproc}[sub];[0:v:0][sub]{overlay}[vraw];[vraw]{suf}[v]"
            ),
            None => {
                format!("[0:{sub_idx}]{sub_preproc}[sub];[0:v:0][sub]{overlay}[v]")
            }
        }
    } else {
        match hw_suffix {
            Some(suf) => format!(
                "[0:{sub_idx}]{sub_preproc}[sub];[0:v:0]{main_video}[main];[main][sub]{overlay}[vraw];[vraw]{suf}[v]"
            ),
            None => format!(
                "[0:{sub_idx}]{sub_preproc}[sub];[0:v:0]{main_video}[main];[main][sub]{overlay}[v]"
            ),
        }
    }
}

fn is_hdr(range_type: Option<&VideoRangeType>) -> bool {
    matches!(
        range_type,
        Some(VideoRangeType::Hdr10)
            | Some(VideoRangeType::Hdr10Plus)
            | Some(VideoRangeType::Hlg)
            | Some(VideoRangeType::Dovi)
            | Some(VideoRangeType::DoviWithHdr10)
            | Some(VideoRangeType::DoviWithHlg)
            | Some(VideoRangeType::DoviWithEl)
            | Some(VideoRangeType::DoviWithHdr10Plus)
            | Some(VideoRangeType::DoviWithElHdr10Plus)
    )
}

/// QSV device-init args without hardware-decode flags.
/// Used when the source is HDR: we keep the VAAPI+QSV device setup so the
/// QSV encoder is available, but decode in software so CPU filters like
/// `setparams` can run before the encoder.
fn qsv_init_only_args(vaapi_device: &str, vaapi_driver: &str) -> Vec<String> {
    let driver = if vaapi_driver.is_empty() {
        "iHD".to_string()
    } else {
        vaapi_driver.to_string()
    };
    let driver_opt = if driver.is_empty() {
        String::new()
    } else {
        format!(",driver={driver}")
    };
    vec![
        "-init_hw_device".into(),
        format!("vaapi=va:{vaapi_device}{driver_opt}"),
        "-init_hw_device".into(),
        "qsv=qs@va".into(),
        "-filter_hw_device".into(),
        "qs".into(),
    ]
}

fn append_http_input_options(args: &mut Vec<String>, input: &str) {
    let is_http = url::Url::parse(input)
        .ok()
        .is_some_and(|url| matches!(url.scheme(), "http" | "https"));
    if !is_http {
        return;
    }
    args.extend([
        "-reconnect".into(),
        "1".into(),
        "-reconnect_at_eof".into(),
        "1".into(),
        "-reconnect_streamed".into(),
        "1".into(),
        "-reconnect_delay_max".into(),
        "5".into(),
        "-reconnect_on_http_error".into(),
        "429,500,502,503,504".into(),
        "-timeout".into(),
        "30000000".into(),
        "-rw_timeout".into(),
        "30000000".into(),
    ]);
}

/// Build the ffmpeg CLI args for an HLS transcode.
fn build_audio_hls_args(params: &TranscodeParams) -> Vec<String> {
    let mut args = vec!["-nostdin".into(), "-v".into(), "error".into()];
    append_http_input_options(&mut args, &params.input_url);
    if let Some(ticks) = params
        .start_time_ticks
        .filter(|t| *t > 0)
    {
        args.extend(["-ss".into(), format!("{:.7}", ticks as f64 / 10_000_000.0)]);
    }
    args.extend([
        "-i".into(),
        params
            .input_url
            .clone(),
        "-map".into(),
        params
            .audio_stream_index
            .map(|i| format!("0:{i}"))
            .unwrap_or_else(|| "0:a:0".into()),
        "-vn".into(),
        "-sn".into(),
        "-c:a".into(),
        "aac".into(),
        "-b:a".into(),
        params
            .audio_bitrate
            .unwrap_or(192000)
            .clamp(16000, 512000)
            .to_string(),
        "-ac".into(),
        params
            .audio_channels
            .unwrap_or(2)
            .clamp(1, 2)
            .to_string(),
        "-ar".into(),
        params
            .audio_sample_rate
            .unwrap_or(44100)
            .to_string(),
        "-f".into(),
        "hls".into(),
        "-hls_time".into(),
        params
            .segment_length
            .clamp(1, 10)
            .to_string(),
        "-start_number".into(),
        params
            .hls_start_number
            .to_string(),
        "-hls_segment_filename".into(),
        params
            .output_dir
            .join("segment_%05d.ts")
            .to_string_lossy()
            .into_owned(),
        "-hls_playlist_type".into(),
        "event".into(),
        "-hls_list_size".into(),
        "0".into(),
        params
            .output_dir
            .join("main.m3u8")
            .to_string_lossy()
            .into_owned(),
    ]);
    args
}

pub(crate) fn build_hls_args(params: &TranscodeParams) -> Vec<String> {
    if params.video_codec == "none" {
        return build_audio_hls_args(params);
    }
    let accel = params.hardware_acceleration_type;
    let is_hw = !matches!(accel, HardwareAccelerationType::None);
    let hdr = is_hdr(
        params
            .source_video_range_type
            .as_ref(),
    );

    // Tone-map decisions (only apply to HDR + transcode, never to copy).
    let do_vpp_tonemap = hdr
        && params.enable_vpp_tonemapping
        && matches!(
            accel,
            HardwareAccelerationType::Vaapi | HardwareAccelerationType::Qsv
        );
    // VideoToolbox has no HW tone mapping — always use CPU tonemapx for HDR.
    let do_sw_tonemap = hdr
        && (params.enable_tonemapping
            || matches!(accel, HardwareAccelerationType::VideoToolbox))
        && !do_vpp_tonemap;

    let ffmpeg_video_codec = {
        let base = match params
            .video_codec
            .as_str()
        {
            "copy" => "copy",
            _ => "libx264",
        };
        // Subtitle burn-in requires re-encoding; can't copy video.
        let base = if params.burn_subtitle
            && params
                .subtitle_stream_index
                .is_some()
            && base == "copy"
        {
            "libx264"
        } else {
            base
        };
        if base != "copy" && is_hw {
            hw_encoder_name(base, accel)
        } else {
            base.to_string()
        }
    };
    let ffmpeg_audio_codec = match params
        .audio_codec
        .as_str()
    {
        "copy" => "copy",
        _ => "aac",
    };

    let mut args: Vec<String> = vec![
        "-v".into(),
        "error".into(),
        "-analyzeduration".into(),
        if params.trusted_probe_data {
            "200000"
        } else {
            "1000000"
        }
        .into(),
        "-probesize".into(),
        if params.trusted_probe_data {
            "200000"
        } else {
            "1000000"
        }
        .into(),
    ];
    append_http_input_options(&mut args, &params.input_url);

    let burn_subtitle_filter = params.burn_subtitle
        && params
            .subtitle_stream_index
            .is_some();

    // Hardware acceleration input flags (before -ss and -i).
    // For QSV+HDR without VPP tonemapping: SW-decode so CPU filters can run.
    // For QSV+HDR with VPP tonemapping: keep VAAPI hw-decode (tonemap_vaapi needs GPU frames).
    // QSV+burn_subtitle (non-HDR) keeps VAAPI hw-decode — overlay_qsv handles compositing on-GPU.
    // VideoToolbox+HDR: SW-decode so tonemapx can run on CPU (VT encoder accepts yuv420p).
    if matches!(accel, HardwareAccelerationType::Qsv) && hdr && !do_vpp_tonemap {
        args.extend(qsv_init_only_args(
            &params.vaapi_device,
            &params.vaapi_driver,
        ));
    } else if matches!(accel, HardwareAccelerationType::VideoToolbox) && hdr {
        // No hw input args — SW decode so tonemapx filter has CPU frames to work with.
    } else {
        args.extend(hw_input_args(
            accel,
            &params.vaapi_device,
            &params.vaapi_driver,
        ));
    }

    // Input seek (fast, before -i) — not applicable to live streams.
    // Without -noaccurate_seek, ffmpeg decodes from the nearest keyframe
    // up to the exact target time (only a few seconds), giving correct
    // subtitle sync at the cost of ~1-3s additional startup latency.
    if !params.is_live {
        if let Some(ticks) = params.start_time_ticks {
            let secs = ticks as f64 / 10_000_000.0;
            args.extend(["-ss".into(), format!("{:.6}", secs)]);
        }
    }

    // RTSP reliability: force TCP transport and set a 5 s connection timeout
    if params.is_live
        && params
            .input_url
            .starts_with("rtsp://")
    {
        args.extend([
            "-rtsp_transport".into(),
            "tcp".into(),
            "-timeout".into(),
            "5000000".into(),
        ]);
    }

    // Apply a socket I/O timeout for remote HTTP(S) sources so ffmpeg does not
    // hang indefinitely on a connection that accepts TCP but never sends data.
    // The stream proxy reqwest client already adds its own timeout; this guard
    // covers direct (non-proxied) URLs and the ffmpeg-level read path.
    if params
        .input_url
        .starts_with("http")
    {
        args.extend([
            "-timeout".into(),
            "15000000".into(), // 15s socket timeout in microseconds
        ]);
    }

    // A resumed session must begin a fresh output timeline. Preserving source
    // timestamps after an input-side seek would make an acknowledged
    // StartTimeTicks session expose an absolute media timeline instead of the
    // local-zero timeline used by transcoded sessions.
    if ffmpeg_video_codec == "copy"
        && params
            .start_time_ticks
            .is_none()
    {
        args.push("-copyts".into());
    }
    args.extend([
        "-i".into(),
        params
            .input_url
            .clone(),
        "-avoid_negative_ts".into(),
        "disabled".into(),
        "-max_muxing_queue_size".into(),
        "2048".into(),
    ]);

    // HW filter suffix appended after scale.
    // QSV+VPP: tonemap_vaapi in VAAPI memory then hwmap to QSV surface.
    // QSV+HDR (SW decode, no VPP): frames in CPU memory — format=nv12 for the QSV encoder.
    // QSV+burn_subtitle: hw_suffix is not used — overlay_qsv path builds its own filter chain.
    // Otherwise: standard hw_filter_suffix (e.g. format=nv12,hwupload for VAAPI).
    let cuda_native = ffmpeg_video_codec != "copy"
        && !params.burn_subtitle
        && matches!(accel, HardwareAccelerationType::Nvenc);
    let hw_suffix = if cuda_native {
        Some(build_cuda_video_filter(params, hdr))
    } else if do_vpp_tonemap && matches!(accel, HardwareAccelerationType::Qsv) {
        let vpp =
            "tonemap_vaapi=format=nv12:p=bt709:t=bt709:m=bt709:extra_hw_frames=32";
        Some(format!("{vpp},hwmap=derive_device=qsv,format=qsv"))
    } else if matches!(accel, HardwareAccelerationType::Qsv) && hdr && !do_vpp_tonemap {
        Some("format=nv12".to_string())
    } else {
        hw_filter_suffix(accel)
    };

    // Stream mapping
    if burn_subtitle_filter {
        if let Some(sub_idx) = params.subtitle_stream_index {
            // Image subtitle (PGS/DVD): bitmap overlay via filter_complex.
            // Scale subtitle bitmap to output dimensions (matching Jellyfin's approach).
            // When output size is known, scale to that; otherwise pass through as-is.
            let (out_w, out_h) = output_dimensions(params);
            let sub_scale = match (out_w, out_h) {
                (Some(w), Some(h)) => format!("scale={w}:{h}:fast_bilinear"),
                (Some(w), None) => format!("scale={w}:-1:fast_bilinear"),
                (None, Some(h)) => format!("scale=-1:{h}:fast_bilinear"),
                _ => String::new(),
            };

            // PGS bitmaps are BGRA; bare `scale` converts to a pixel format
            // compatible with overlay before any resize step (mirrors Jellyfin).
            let sub_preproc = if sub_scale.is_empty() {
                "scale".to_string()
            } else {
                format!("scale,{sub_scale}")
            };

            let filter = if is_hw
                && matches!(accel, HardwareAccelerationType::Qsv)
                && !hdr
                && !do_vpp_tonemap
            {
                // QSV path: keep VAAPI hw decode throughout. Sub is prepared on CPU
                // (format=bgra) then uploaded to the QSV device. overlay_qsv composites
                // both surfaces on-GPU — no CPU round-trip for video frames. Any tone
                // map or BT.709 relabel happens on the main branch before the overlay,
                // so tonemap_vaapi never sees CPU overlay output.
                // Mirrors Jellyfin's GetIntelQsvVaapiVidFiltersPrefered graphical-sub path.
                // QSV-only: `overlay_qsv` has no VAAPI equivalent (see
                // `supports_gpu_resident_overlay`), so plain VAAPI never
                // reaches this branch — `HdrTreatment::for_source` already
                // forces `SwTonemap` for it whenever a subtitle is burned in.
                let sub_upload =
                    "format=bgra,hwupload=derive_device=qsv:extra_hw_frames=64";
                let overlay_size = match (out_w, out_h) {
                    (Some(w), Some(h)) => format!(":w={w}:h={h}"),
                    _ => String::new(),
                };
                let overlay_qsv =
                    format!("overlay_qsv=eof_action=pass:repeatlast=0{overlay_size}");
                let main_video = build_vaapi_main_video(
                    accel,
                    treatment,
                    &tonemap,
                    params.max_width,
                    params.max_height,
                );
                format!(
                    "[0:{sub_idx}]{sub_preproc},{sub_upload}[sub];\
                     [0:v:0]{main_video}[vmain];\
                     [vmain][sub]{overlay_qsv}[v]"
                )
            } else {
                let main_video = build_cpu_main_video_filters(
                    build_scale_filter(params),
                    hdr,
                    do_sw_tonemap,
                    &params.tonemapping_algorithm,
                    params.tonemapping_desat,
                    params.tonemapping_peak,
                );
                build_cpu_overlay_complex(
                    sub_idx,
                    &sub_preproc,
                    &main_video,
                    hw_suffix.as_deref(),
                )
            };
            args.extend(["-filter_complex".into(), filter]);
            args.extend(["-map".into(), "[v]".into()]);
            if let Some(audio_idx) = params.audio_stream_index {
                args.extend(["-map".into(), format!("0:{}", audio_idx)]);
            } else {
                args.extend(["-map".into(), "0:a?".into()]);
            }
        }
    } else {
        // QSV uses VAAPI hw scale when: normal (non-HDR) path, or VPP tonemap path
        // (frames already in VAAPI memory from hw decode). SW tonemap + HDR always
        // uses CPU scale regardless of hw type.
        let scale_filter = if ffmpeg_video_codec != "copy" {
            if cuda_native {
                None
            } else if matches!(accel, HardwareAccelerationType::Qsv)
                && (!hdr || do_vpp_tonemap)
            {
                Some(build_qsv_scale_filter(params.max_width, params.max_height))
            } else {
                build_scale_filter(params)
            }
        } else {
            None
        };
        let vf = match (&scale_filter, &hw_suffix) {
            (Some(s), Some(suf)) => Some(format!("{s},{suf}")),
            (Some(s), None) => Some(s.clone()),
            (None, Some(suf)) if !video_encoder.is_copy() => Some(suf.clone()),
            _ => None,
        };
        let vf = if hdr && ffmpeg_video_codec != "copy" {
            if cuda_native {
                vf
            } else if do_vpp_tonemap && matches!(accel, HardwareAccelerationType::Vaapi)
            {
                // VAAPI VPP: frames are in VAAPI memory after hwupload; append tonemap_vaapi.
                let vpp = "tonemap_vaapi=format=nv12:p=bt709:t=bt709:m=bt709:extra_hw_frames=32";
                let base = vf.unwrap_or_default();
                Some(if base.is_empty() {
                    format!("format=nv12,hwupload,{vpp}")
                } else {
                    format!("{base},{vpp}")
                })
            } else if do_vpp_tonemap {
                // QSV VPP: tonemap_vaapi already embedded in hw_suffix above.
                vf
            } else if do_sw_tonemap {
                // Software tonemapx: CPU filter, output SDR. Rebuild filter chain
                // from scale + tonemapx (bypassing hw_suffix which carries hwupload
                // or format conversions that conflict with tonemapx).
                let algo = &params.tonemapping_algorithm;
                let desat = params.tonemapping_desat;
                let peak = params.tonemapping_peak;
                let out_fmt = if matches!(
                    accel,
                    HardwareAccelerationType::None | HardwareAccelerationType::V4l2m2m
                ) {
                    "yuv420p"
                } else {
                    "nv12"
                };
                let tonemapx = format!(
                    "tonemapx=tonemap={algo}:desat={desat:.1}:peak={peak:.1}:t=bt709:m=bt709:p=bt709:format={out_fmt}"
                );
                let upload = if matches!(accel, HardwareAccelerationType::Vaapi) {
                    ",hwupload"
                } else {
                    ""
                };
                Some(match scale_filter.as_deref() {
                    Some(s) => format!("{s},{tonemapx}{upload}"),
                    None => format!("{tonemapx}{upload}"),
                })
            } else if hw_gpu_resident(accel, treatment) {
                // GPU-resident tone map/relabel (VPP, OpenCL, or BT.709
                // clamp) is already fully embedded in hw_suffix above.
                vf
            } else {
                // No tone mapping: rewrite colour metadata so clients treat output as SDR.
                let setparams =
                    "setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709";
                Some(match vf {
                    Some(f) => format!("{setparams},{f}"),
                    None => setparams.to_string(),
                })
            }
        } else {
            vf
        };
        if let Some(ref filter) = vf {
            args.extend(["-vf".into(), filter.clone()]);
        }
        if let Some(audio_idx) = params.audio_stream_index {
            args.extend([
                "-map".into(),
                "0:v:0".into(),
                "-map".into(),
                format!("0:{}", audio_idx),
            ]);
        }
    }

    // Video codec
    let quality = EncodeQuality {
        preset: params
            .encoding_preset
            .unwrap_or_default()
            .to_string(),
        h264_crf: params.h264_crf,
        video_bitrate: params.video_bitrate,
    };
    args.extend(video_encode_args(&video_encoder, &quality, true));
    if video_encoder.is_copy() {
        if is_hevc_copy {
            args.extend([
                "-tag:v".into(),
                hevc_copy_tag(
                    params
                        .hevc_copy_tag
                        .as_deref(),
                )
                .into(),
            ]);
            // Strip embedded Dolby Vision RPU NALs only when the source is actually DoVi;
            // dovi_rpu only supports hevc/av1 and will crash ffmpeg on any other codec.
            let is_dovi = params
                .source_video_range_type
                .as_ref()
                .is_some_and(VideoRangeType::is_dolby_vision);
            if is_dovi {
                args.extend(["-bsf:v".into(), "dovi_rpu=strip=1".into()]);
            }
        }
    } else if is_hw {
        if ffmpeg_video_codec == "h264_nvenc" {
            // h264_nvenc is 8-bit only. The CUDA-native filter chain above owns
            // conversion to an 8-bit surface. Do not also pass `-pix_fmt` here:
            // for CUDA hardware frames FFmpeg inserts a software `auto_scale`
            // between scale_cuda/tonemap_cuda and NVENC, and that filter cannot
            // cross the hardware-frame boundary. Non-CUDA hardware paths already
            // select their accepted surface format in their filter suffix.
            let gop_size =
                nvenc_hls_gop_size(params.source_frame_rate, params.segment_length);
            args.extend([
                "-profile:v".into(),
                "high".into(),
                "-preset".into(),
                nvenc_preset(
                    params
                        .encoding_preset
                        .unwrap_or_default(),
                )
                .into(),
                // Low-latency tuning matches libx264's `-tune zerolatency`, which
                // matters for HLS segments served while still transcoding.
                "-tune".into(),
                "ll".into(),
                // Quality-targeted VBR, mirroring the CRF used for software.
                "-rc".into(),
                "vbr".into(),
                "-cq".into(),
                params
                    .h264_crf
                    .to_string(),
                // FFmpeg 8's h264_nvenc path does not reliably honour
                // expression-only forced keyframes. Without an explicit GOP,
                // a remote VOD can become one file-sized HLS segment that is
                // not published until EOF.
                "-g".into(),
                gop_size.to_string(),
                "-keyint_min".into(),
                gop_size.to_string(),
                "-forced-idr".into(),
                "1".into(),
            ]);
            // Treat the client's bitrate as a ceiling, not a CBR target.
            if let Some(bitrate) = params.video_bitrate {
                args.extend([
                    "-maxrate".into(),
                    bitrate.to_string(),
                    "-bufsize".into(),
                    (bitrate * 2).to_string(),
                ]);
            }
        } else if let Some(bitrate) = params.video_bitrate {
            // Other HW encoders use plain bitrate control.
            args.extend(["-b:v".into(), bitrate.to_string()]);
        }
    } else if ffmpeg_video_codec == "libx264" {
        let preset = params
            .encoding_preset
            .unwrap_or_default()
            .to_string();
        args.extend([
            "-profile:v".into(),
            "high".into(),
            "-pix_fmt".into(),
            "yuv420p".into(),
            "-crf".into(),
            params
                .h264_crf
                .to_string(),
            "-preset".into(),
            preset,
            "-tune".into(),
            "zerolatency".into(),
        ]);
        // Use client's max bitrate as a ceiling, not a CBR target.
        if let Some(bitrate) = params.video_bitrate {
            args.extend([
                "-maxrate".into(),
                bitrate.to_string(),
                "-bufsize".into(),
                (bitrate * 2).to_string(),
            ]);
        }
    } else if ffmpeg_video_codec == "libx265" {
        let preset = params
            .encoding_preset
            .unwrap_or_default()
            .to_string();
        args.extend([
            "-pix_fmt".into(),
            "yuv420p".into(),
            "-crf".into(),
            params
                .h265_crf
                .to_string(),
            "-preset".into(),
            preset,
        ]);
        if let Some(bitrate) = params.video_bitrate {
            args.extend([
                "-maxrate".into(),
                bitrate.to_string(),
                "-bufsize".into(),
                (bitrate * 2).to_string(),
            ]);
        }
    } else if let Some(bitrate) = params.video_bitrate {
        args.extend(["-b:v".into(), bitrate.to_string()]);
    }

    // First-frame acceleration: a short first segment lets the client start
    // after ~2s of output instead of a full segment. Encoded video forces
    // keyframes at `first + n*segment_length` so only the opener is short;
    // copied video keeps the source GOP, so every segment runs at the short
    // cadence (more, smaller segments — the price of copy-mode startup
    // without re-encoding).
    let first_segment_secs = params
        .first_segment_length_secs
        .filter(|&f| f > 0 && f < params.segment_length);
    let hls_time_secs = first_segment_secs.unwrap_or(params.segment_length);

    // HLS can only close a segment on a video keyframe. Hardware encoders may
    // otherwise choose a very long GOP, leaving one ever-growing .ts file and
    // no playlist until the muxer overflows. Force a boundary at the requested
    // segment cadence for every encoded-video path; copied video keeps the
    // source GOP unchanged.
    if ffmpeg_video_codec != "copy" {
        let keyframe_expr = match first_segment_secs {
            Some(first) => {
                format!("expr:gte(t,{first}+n_forced*{})", params.segment_length)
            }
            None => format!("expr:gte(t,n_forced*{})", params.segment_length),
        };
        args.extend(["-force_key_frames".into(), keyframe_expr]);
    }

    // Audio codec
    args.extend(["-c:a".into(), ffmpeg_audio_codec.into()]);
    if ffmpeg_audio_codec == "copy" {
        // AAC streams from IPTV sources often use ADTS framing, which is not
        // valid inside MP4/fMP4 containers. Apply the reframing filter when copying.
        if params
            .source_audio_codec
            .as_deref()
            .and_then(|s| {
                s.parse::<AudioCodec>()
                    .ok()
            })
            .as_ref()
            .map(AudioCodec::needs_adts_reframe)
            .unwrap_or(false)
        {
            args.extend(["-bsf:a".into(), "aac_adtstoasc".into()]);
        }
    } else {
        let audio_bitrate = params
            .audio_bitrate
            .unwrap_or(128_000);
        args.extend(["-b:a".into(), audio_bitrate.to_string()]);
        if let Some(ch) = params.audio_channels {
            args.extend(["-ac".into(), ch.to_string()]);
        }
        if params.normalize_audio_loudness {
            args.extend(["-af".into(), "loudnorm=I=-14:TP=-1:LRA=11".into()]);
        }
    }

    // HLS output
    let playlist = params
        .output_dir
        .join("main.m3u8");
    let seg_ext = if is_hevc_copy { "m4s" } else { "ts" };
    let segment = params
        .output_dir
        .join(format!("segment_%05d.{}", seg_ext));

    args.extend([
        "-f".into(),
        "hls".into(),
        "-hls_time".into(),
        hls_time_secs.to_string(),
        "-start_number".into(),
        params
            .hls_start_number
            .to_string(),
        "-hls_segment_filename".into(),
        segment
            .to_string_lossy()
            .into_owned(),
        "-hls_playlist_type".into(),
        "event".into(),
        "-hls_list_size".into(),
        "0".into(),
        // Publish completed files atomically. Without temp_file, a client can
        // fetch a playlist or segment while FFmpeg is still writing it,
        // turning a transient write into a decoder stall/retry.
        "-hls_flags".into(),
        "temp_file".into(),
    ]);

    if params.is_live {
        // A sliding window of LIVE_REWIND_SECS: the playlist only lists the
        // segments still kept, and ffmpeg deletes the ones that fall out of
        // it, so a client never asks for a segment that is gone.
        args.extend([
            "-hls_list_size".into(),
            (LIVE_REWIND_SECS
                / params
                    .segment_length
                    .max(1))
            .to_string(),
            "-hls_flags".into(),
            "delete_segments".into(),
        ]);
    } else {
        // Keep all segments for the playback session: EVENT playlists grow
        // for the duration of it and let clients start from its beginning.
        args.extend([
            "-hls_playlist_type".into(),
            "event".into(),
            "-hls_list_size".into(),
            "0".into(),
        ]);
    }

    if is_hevc_copy {
        // Apple HLS spec: HEVC must be delivered in fMP4/CMAF segments, not MPEG-TS.
        // Use just the filename for init; ffmpeg places it alongside the segments.
        args.extend([
            "-hls_segment_type".into(),
            "fmp4".into(),
            "-hls_fmp4_init_filename".into(),
            "init.mp4".into(),
        ]);
    }

    args.push(
        playlist
            .to_string_lossy()
            .into_owned(),
    );

    args
}

/// Build environment variable overrides needed for the ffmpeg process.
///
/// Mirrors Jellyfin's rule: only set LIBVA_DRIVER_NAME for "i965" because
/// i965 has *lower* priority than iHD in libva's lookup order — without the
/// env var, libva would pick iHD first and ignore i965.  For iHD the
/// `driver=iHD` option inside `-init_hw_device` is sufficient and no env
/// override is needed.
fn ffmpeg_env_overrides(
    accel: HardwareAccelerationType,
    vaapi_driver: &str,
) -> Vec<(String, String)> {
    match accel {
        HardwareAccelerationType::Vaapi | HardwareAccelerationType::Qsv => {
            if vaapi_driver == "i965" {
                // Force i965 via env so libva doesn't prefer iHD over it.
                vec![("LIBVA_DRIVER_NAME".to_string(), "i965".to_string())]
            } else {
                // iHD (and unknown): driver= in init_hw_device is enough.
                vec![]
            }
        }
        _ => vec![],
    }
}

/// Spawn an ffmpeg process, drain its stderr to DEBUG logs, and wait for it
/// to finish (or be killed via `kill_rx`).  Returns the exit result and the
/// accumulated stderr text for error reporting.
async fn run_ffmpeg(
    args: Vec<String>,
    env_overrides: Vec<(String, String)>,
    kill_rx: tokio::sync::oneshot::Receiver<()>,
    monitor_stop_tx: tokio::sync::oneshot::Sender<()>,
    ffmpeg_pid_out: Arc<AtomicU32>,
    output_dir: std::path::PathBuf,
    output_tx: Arc<tokio::sync::watch::Sender<u64>>,
) -> (
    Option<std::result::Result<std::process::ExitStatus, std::io::Error>>,
    String,
) {
    let mut cmd = tokio::process::Command::new(ffmpeg_bin());
    cmd.args(&args)
        .stderr(Stdio::piped());
    for (k, v) in env_overrides {
        cmd.env(k, v);
    }
    let child = cmd.spawn();

    let mut child = match child {
        Ok(c) => c,
        Err(e) => {
            let _ = monitor_stop_tx.send(());
            return (Some(Err(e)), String::new());
        }
    };

    let pid = child
        .id()
        .unwrap_or(0);
    ffmpeg_pid_out.store(pid, Ordering::Relaxed);
    if pid > 0 {
        let _ = tokio::fs::write(output_dir.join(".pid"), pid.to_string()).await;
    }
    info!(
        ffmpeg_pid = pid,
        output_dir = %output_dir.display(),
        "HLS ffmpeg process started"
    );
    let notifier_dir = output_dir.clone();
    let output_notifier = tokio::spawn(async move {
        let mut version = *output_tx.borrow();
        let mut previous_signature = hls_output_signature(&notifier_dir);
        loop {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let signature = hls_output_signature(&notifier_dir);
            if signature == previous_signature {
                continue;
            }
            previous_signature = signature;
            version = version.wrapping_add(1);
            let _ = output_tx.send(version);
        }
    });
    let stderr = child
        .stderr
        .take();

    let (stderr_tx, stderr_rx) = tokio::sync::oneshot::channel::<String>();
    if let Some(stderr) = stderr {
        tokio::spawn(async move {
            use tokio::io::AsyncBufReadExt;
            let mut lines = tokio::io::BufReader::new(stderr).lines();
            let mut buf = String::new();
            while let Ok(Some(line)) = lines
                .next_line()
                .await
            {
                if !line.is_empty() {
                    let line = crate::playback::probe::redact_urls_in(&line);
                    debug!("ffmpeg: {}", line);
                    buf.push_str(&line);
                    buf.push('\n');
                }
            }
            let _ = stderr_tx.send(buf);
        });
    } else {
        let _ = stderr_tx.send(String::new());
    }

    let pid = ffmpeg_pid_out.load(Ordering::Relaxed);
    let result = tokio::select! {
        r = child.wait() => Some(r),
        _ = kill_rx => {
            // Resume if the buffer monitor paused ffmpeg so kill() can land.
            #[cfg(unix)]
            send_signal(pid, libc::SIGCONT);
            let _ = child.kill().await;
            let _ = child.wait().await;
            None
        }
    };

    let _ = monitor_stop_tx.send(());
    output_notifier.abort();
    let stderr_out = stderr_rx
        .await
        .unwrap_or_default();
    (result, stderr_out)
}

fn hls_output_signature(output_dir: &std::path::Path) -> (u64, u64) {
    std::fs::read_dir(output_dir)
        .map(|entries| {
            entries
                .flatten()
                .filter_map(|entry| {
                    entry
                        .metadata()
                        .ok()
                })
                .fold((0_u64, 0_u64), |(count, bytes), metadata| {
                    (count + 1, bytes.saturating_add(metadata.len()))
                })
        })
        .unwrap_or_default()
}

/// Start an HLS transcode job by spawning ffmpeg.
/// If hardware-accelerated encoding fails, automatically retries once with
/// software encoding so a broken HW driver doesn't permanently block playback.
pub async fn start_transcode(
    session: Arc<RwLock<TranscodeSession>>,
    params: TranscodeParams,
) -> Result<()> {
    {
        let mut s = session
            .write()
            .await;
        // Stopped before it started: don't recreate the removed output dir.
        if s.stopped {
            return Ok(());
        }
        s.state = TranscodeState::Running;
        let _ = s
            .state_tx
            .send(TranscodeState::Running);
    }

    tokio::fs::create_dir_all(&params.output_dir)
        .await
        .map_err(|e| anyhow!("Failed to create output dir: {}", e))?;

    let session_clone = session.clone();
    tokio::spawn(async move {
        let mut params = params;
        let mut sw_fallback = false;
        let mut hw_intact_retry = false;
        let mut live_restarts = 0u32;
        const MAX_LIVE_RESTARTS: u32 = 10;
        let mut input_restarts = 0u32;
        const MAX_INPUT_RESTARTS: u32 = 3;
        // The session's clock origin stays the ticks of the initial request.
        // Input-failure restarts advance params.start_time_ticks for ffmpeg
        // but must never move the acknowledged origin or the claim check.
        let original_start_ticks = params.start_time_ticks;

        // Respect a process-wide hardware lockout from earlier failures so this
        // session doesn't pay for a spawn we already know is doomed.
        if hw_accel_locked_out()
            && !matches!(
                params.hardware_acceleration_type,
                HardwareAccelerationType::None
            )
        {
            debug!(
                accel = ?params.hardware_acceleration_type,
                "Hardware acceleration locked out after repeated failures — starting in software"
            );
            params.hardware_acceleration_type = HardwareAccelerationType::None;
            sw_fallback = true;
        }

        loop {
            let args = build_hls_args(&params);
            debug!(
                "ffmpeg args: {}",
                crate::playback::probe::redact_urls_in(&args.join(" "))
            );

            let (kill_tx, kill_rx) = tokio::sync::oneshot::channel::<()>();
            let (monitor_stop_tx, monitor_stop_rx) =
                tokio::sync::oneshot::channel::<()>();

            let ffmpeg_pid = Arc::new(AtomicU32::new(0));
            let (output_dir, output_tx) = {
                let mut s = session_clone
                    .write()
                    .await;
                s.start_time_secs = original_start_ticks
                    .map(|t| (t / 10_000_000) as u32)
                    .unwrap_or(0);
                // The clock origin is the initial request's ticks, even when
                // an input-failure restart advances params.start_time_ticks:
                // claim checks and start acknowledgements must keep naming the
                // original request. Any start measured for a previous
                // generation is invalidated.
                s.requested_start_ticks = original_start_ticks
                    .unwrap_or(0)
                    .max(0);
                s.actual_start_ticks = None;
                s.kill_tx = Some(kill_tx);
                spawn_buffer_monitor(
                    s.output_dir
                        .clone(),
                    s.segment_length,
                    segment_start_index(params.start_time_ticks, s.segment_length),
                    s.playback_offset_secs
                        .clone(),
                    s.prewarm
                        .clone(),
                    ffmpeg_pid.clone(),
                    monitor_stop_rx,
                    s.id.clone(),
                    params.is_live,
                );
                (
                    s.output_dir
                        .clone(),
                    s.output_tx
                        .clone(),
                )
            };

            let env_overrides = ffmpeg_env_overrides(
                params.hardware_acceleration_type,
                &params.vaapi_driver,
            );
            let (result, stderr_out) = run_ffmpeg(
                args,
                env_overrides,
                kill_rx,
                monitor_stop_tx,
                ffmpeg_pid,
                output_dir,
                output_tx,
            )
            .await;

            let using_hw = !matches!(
                params.hardware_acceleration_type,
                HardwareAccelerationType::None
            );

            let ffmpeg_failed = matches!(&result, Some(Ok(s)) if !s.success());
            let input_source_failure = is_input_source_failure(&stderr_out);

            // Only blame the encoder when ffmpeg's stderr actually implicates it.
            // A missing output directory or unreadable input can fail a session
            // while HW accel happens to be on; downgrading for those costs ~3x the
            // CPU for the rest of the session and hides the real fault.
            if ffmpeg_failed
                && using_hw
                && !sw_fallback
                && is_hw_encoder_failure(&stderr_out)
            {
                warn!(
                    accel = ?params.hardware_acceleration_type,
                    stderr = stderr_out.trim(),
                    "HW-accelerated transcode failed — retrying with software encoding"
                );
                note_hw_failure(params.hardware_acceleration_type);
                // Clean partial output so the retry starts fresh.
                let _ = std::fs::remove_dir_all(&params.output_dir);
                let _ = std::fs::create_dir_all(&params.output_dir);
                params.hardware_acceleration_type = HardwareAccelerationType::None;
                sw_fallback = true;
                continue;
            }

            // Upstream input failure (flaky remote source): restart ffmpeg at
            // the last produced segment with the session, output dir, and
            // segment numbering intact. The client rides out a short stall
            // with its buffer preserved instead of cold-starting a new
            // session. Bounded per session; deliberately stopped sessions and
            // encoder-side faults take their own paths.
            let session_stopped = session_clone
                .read()
                .await
                .stopped;
            // Some Jellyfin-compatible clients do not send runtime_ticks on
            // the HLS request.  In that case a remote read error can still
            // produce a successful ffmpeg exit, but the playlist is only a
            // partial VOD.  Any produced segment is enough to distinguish
            // this from a startup failure; the bounded retry count prevents
            // looping forever if the source is genuinely exhausted.
            let incomplete_input_failure =
                input_source_failure && max_segment_index(&params.output_dir).is_some();
            if (ffmpeg_failed || incomplete_input_failure)
                && !params.is_live
                && input_restarts < MAX_INPUT_RESTARTS
                && input_source_failure
                && max_segment_index(&params.output_dir).is_some()
                && !session_stopped
            {
                input_restarts += 1;
                let resume_idx = max_segment_index(&params.output_dir).unwrap_or(0);
                let resume_offset_ticks = std::fs::read_to_string(
                    params
                        .output_dir
                        .join("main.m3u8"),
                )
                .ok()
                .map(|playlist| {
                    cumulative_segment_ticks(
                        &playlist,
                        resume_idx,
                        params.segment_length,
                    )
                })
                .unwrap_or_else(|| {
                    resume_idx as i64 * params.segment_length as i64 * 10_000_000
                });
                let resume_ticks = original_start_ticks
                    .unwrap_or(0)
                    .max(0)
                    + resume_offset_ticks;
                let backoff_secs = 1u64 << (input_restarts - 1);
                let session_id = session_clone
                    .read()
                    .await
                    .id
                    .clone();
                warn!(
                    session_id = %session_id,
                    attempt = input_restarts,
                    resume_idx,
                    stderr = stderr_out.trim(),
                    "Input source read failed — restarting transcode at the last segment"
                );
                tokio::time::sleep(std::time::Duration::from_secs(backoff_secs)).await;
                if session_clone
                    .read()
                    .await
                    .stopped
                {
                    debug!(
                        session_id = %session_id,
                        "Session stopped during input-failure backoff — not restarting"
                    );
                    break;
                }
                params.start_time_ticks = Some(resume_ticks);
                params.hls_start_number = resume_idx;
                continue;
            }

            // Failure unrelated to the encoder: retry once keeping HW accel,
            // recreating the output dir in case it was the cause.
            if ffmpeg_failed
                && using_hw
                && !hw_intact_retry
                && !is_input_source_failure(&stderr_out)
            {
                warn!(
                    accel = ?params.hardware_acceleration_type,
                    stderr = stderr_out.trim(),
                    "Transcode failed for a non-encoder reason — retrying with hardware encoding intact"
                );
                let _ = std::fs::remove_dir_all(&params.output_dir);
                let _ = std::fs::create_dir_all(&params.output_dir);
                hw_intact_retry = true;
                continue;
            }

            if !ffmpeg_failed && using_hw {
                note_hw_success();
            }

            let mut s = session_clone
                .write()
                .await;
            s.kill_tx = None;

            // Live streams: auto-restart on unexpected exit; only stop when killed.
            if params.is_live {
                match result {
                    None => {
                        debug!(session_id = %s.id, "live stream killed by session stop");
                        s.wait_done
                            .notify_one();
                        break;
                    }
                    Some(r) => {
                        let (status_str, stderr_str) = match &r {
                            Ok(st) => (
                                format!("{st}"),
                                stderr_out
                                    .trim()
                                    .to_string(),
                            ),
                            Err(e) => ("error".to_string(), e.to_string()),
                        };
                        if live_restarts < MAX_LIVE_RESTARTS {
                            live_restarts += 1;
                            warn!(
                                session_id = %s.id,
                                status = %status_str,
                                restart = live_restarts,
                                stderr = %stderr_str,
                                "live stream ffmpeg exited unexpectedly, restarting"
                            );
                            drop(s);
                            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                            continue;
                        } else {
                            let err_msg = format!(
                                "live stream ffmpeg exited after {MAX_LIVE_RESTARTS} restarts \
                                 (status {status_str}): {stderr_str}"
                            );
                            error!(session_id = %s.id, error = %err_msg, "Live stream failed");
                            s.state = TranscodeState::Error(err_msg.clone());
                            let _ = s
                                .state_tx
                                .send(TranscodeState::Error(err_msg));
                            s.wait_done
                                .notify_one();
                            break;
                        }
                    }
                }
            }

            match result {
                Some(Ok(status)) if status.success() => {
                    s.state = TranscodeState::Complete;
                    let _ = s
                        .state_tx
                        .send(TranscodeState::Complete);
                    info!(session_id = %s.id, sw_fallback, "Transcode completed successfully");
                }
                Some(Ok(status)) => {
                    let err_msg = format!(
                        "ffmpeg exited with status {}: {}",
                        status,
                        stderr_out.trim()
                    );
                    error!(session_id = %s.id, error = %err_msg, "Transcode failed");
                    s.state = TranscodeState::Error(err_msg.clone());
                    let _ = s
                        .state_tx
                        .send(TranscodeState::Error(err_msg));
                }
                Some(Err(e)) => {
                    let err_msg = format!("Failed to wait for ffmpeg: {}", e);
                    error!(session_id = %s.id, error = %err_msg, "Transcode error");
                    s.state = TranscodeState::Error(err_msg.clone());
                    let _ = s
                        .state_tx
                        .send(TranscodeState::Error(err_msg));
                }
                None => {
                    debug!(
                        session_id = %s.id,
                        session_age_ms = s.created_at.elapsed().as_millis(),
                        playlist_exists = s.variant_playlist_path().exists(),
                        stderr = %stderr_out.trim(),
                        "ffmpeg killed by session stop"
                    );
                }
            }

            s.wait_done
                .notify_one();
            break;
        }
    });

    Ok(())
}

/// Parameters for a progressive (non-HLS) transcode that streams to stdout.
#[derive(Debug, Clone)]
pub struct ProgressiveTranscodeParams {
    pub audio_sample_rate: Option<u32>,
    pub input_url: String,
    pub container: String, // "mp4", "ts", "mkv", "webm"
    /// Emit only the selected/default audio stream. Used by Jellyfin's
    /// `/Audio/{id}/Universal` download endpoint.
    pub audio_only: bool,
    pub video_codec: String, // "copy", "libx264", "libx265", "libvpx-vp9"
    pub audio_codec: String, // "copy", "aac", "libopus"
    pub start_time_ticks: Option<i64>,
    pub max_width: Option<u32>,
    pub max_height: Option<u32>,
    pub video_bitrate: Option<u32>,
    pub audio_bitrate: Option<u32>,
    pub audio_channels: Option<u32>,
    pub audio_stream_index: Option<i32>,
    pub subtitle_stream_index: Option<i32>,
    pub burn_subtitle: bool,
    pub subtitle_width: Option<u32>,
    pub subtitle_height: Option<u32>,
    pub encoding_preset: Option<EncodingPreset>,
    pub source_video_codec: Option<String>,
    pub source_audio_codec: Option<String>,
    pub hardware_acceleration_type: HardwareAccelerationType,
    pub vaapi_device: String,
    /// VAAPI driver name (e.g. "iHD" for Intel). Empty string means auto-detect.
    pub vaapi_driver: String,
    pub source_video_range_type: Option<VideoRangeType>,
    pub enable_tonemapping: bool,
    pub enable_vpp_tonemapping: bool,
    pub tonemapping_algorithm: String,
    pub tonemapping_desat: f32,
    pub tonemapping_peak: f32,
    pub allow_hevc_encoding: bool,
    pub allow_av1_encoding: bool,
    pub h264_crf: u32,
    /// Apply `loudnorm=I=-14:TP=-1:LRA=11` when transcoding audio. Has no effect
    /// when audio_codec is "copy". See EncodingOptions::normalize_audio_loudness.
    pub normalize_audio_loudness: bool,
}

/// Build the ffmpeg CLI args for a progressive transcode piped to stdout.
/// Container ffmpeg writes a progressive stream in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ProgressiveFormat {
    Mpegts,
    Webm,
    Matroska,
    Mp4,
}

impl ProgressiveFormat {
    /// The requested container, except that copied video into MP4 would need
    /// bitstream filters, so it is promoted to Matroska instead.
    pub(crate) fn for_request(container: &str, copy_video: bool) -> Self {
        let requested = match container {
            "ts" | "mpegts" => Self::Mpegts,
            "webm" => Self::Webm,
            "mkv" | "matroska" => Self::Matroska,
            _ => Self::Mp4,
        };
        if copy_video && requested == Self::Mp4 {
            Self::Matroska
        } else {
            requested
        }
    }

    fn ffmpeg_name(self) -> &'static str {
        match self {
            Self::Mpegts => "mpegts",
            Self::Webm => "webm",
            Self::Matroska => "matroska",
            Self::Mp4 => "mp4",
        }
    }

    /// Whether source audio can be stream-copied into this container. MPEG-TS
    /// and MP4 follow the HLS segment rules; WebM only carries Opus and
    /// Vorbis. Unknown codecs are assumed copyable.
    pub(crate) fn can_copy_audio(self, source_audio_codec: Option<&str>) -> bool {
        match self {
            Self::Matroska => true,
            Self::Mp4 => SegmentContainer::Fmp4.can_copy_audio(source_audio_codec),
            Self::Mpegts => SegmentContainer::Ts.can_copy_audio(source_audio_codec),
            Self::Webm => match source_audio_codec.and_then(|s| {
                s.parse::<AudioCodec>()
                    .ok()
            }) {
                Some(AudioCodec::Opus | AudioCodec::Vorbis | AudioCodec::Other(_))
                | None => true,
                Some(_) => false,
            },
        }
    }

    /// Codec to encode audio to when the source can't be copied.
    pub(crate) fn fallback_audio_codec(self) -> &'static str {
        match self {
            Self::Webm => "opus",
            _ => "aac",
        }
    }
}

pub(crate) fn build_progressive_args(
    params: &ProgressiveTranscodeParams,
) -> Vec<String> {
    let accel = params.hardware_acceleration_type;
    let is_hw = !matches!(accel, HardwareAccelerationType::None);
    let hdr = is_hdr(
        params
            .source_video_range_type
            .as_ref(),
    );

    let do_vpp_tonemap = hdr
        && params.enable_vpp_tonemapping
        && matches!(
            accel,
            HardwareAccelerationType::Vaapi | HardwareAccelerationType::Qsv
        );
    // VideoToolbox has no HW tone mapping — always use CPU tonemapx for HDR.
    let do_sw_tonemap = hdr
        && (params.enable_tonemapping
            || matches!(accel, HardwareAccelerationType::VideoToolbox))
        && !do_vpp_tonemap;

    let ffmpeg_video_codec = {
        let base = match params
            .video_codec
            .as_str()
        {
            "copy" => "copy",
            _ => "libx264",
        };
        let base = if params.burn_subtitle
            && params
                .subtitle_stream_index
                .is_some()
            && base == "copy"
        {
            "libx264"
        } else {
            base
        };
        if base != "copy" && is_hw {
            hw_encoder_name(base, accel)
        } else {
            base.to_string()
        }
    };
    let ffmpeg_audio_codec = match params
        .audio_codec
        .as_str()
    {
        "copy" => "copy",
        "aac" => "aac",
        "libopus" | "opus" => "libopus",
        "mp3" => "libmp3lame",
        other => other,
    };

    // When stream-copying into MP4 we need bitstream filters; promote to MKV instead.
    let format = {
        let requested = match params
            .container
            .as_str()
        {
            "ts" | "mpegts" => "mpegts",
            "webm" => "webm",
            "mkv" | "matroska" => "matroska",
            "ogg" | "opus" => "ogg",
            "mp3" => "mp3",
            "m4a" => "ipod",
            "aac" => "adts",
            "flac" => "flac",
            "wav" => "wav",
            _ => "mp4",
        };
        if !params.audio_only && ffmpeg_video_codec == "copy" && requested == "mp4" {
            "matroska"
        } else {
            requested
        }
    };

    let mut args: Vec<String> = vec![
        "-v".into(),
        "error".into(),
        "-analyzeduration".into(),
        "5000000".into(),
        "-probesize".into(),
        "5000000".into(),
    ];
    append_http_input_options(&mut args, &params.input_url);

    let burn_subtitle_filter = params.burn_subtitle
        && params
            .subtitle_stream_index
            .is_some();

    // Hardware acceleration input flags (before -ss and -i).
    // QSV+HDR without VPP: SW-decode so CPU filters can run.
    // QSV+burn_subtitle (non-HDR): keeps VAAPI hw-decode — overlay_qsv handles on-GPU.
    // VideoToolbox+HDR: SW-decode so tonemapx can run on CPU (VT encoder accepts yuv420p).
    if params.audio_only {
        // Audio downloads never need a hardware video device.
    } else if matches!(accel, HardwareAccelerationType::Qsv) && hdr && !do_vpp_tonemap {
        args.extend(qsv_init_only_args(
            &params.vaapi_device,
            &params.vaapi_driver,
        ));
    } else if matches!(accel, HardwareAccelerationType::VideoToolbox) && hdr {
        // No hw input args — SW decode so tonemapx filter has CPU frames to work with.
    } else {
        args.extend(hw_input_args(
            accel,
            &params.vaapi_device,
            &params.vaapi_driver,
        ));
    }

    // Input seek (fast, before -i)
    if let Some(ticks) = params.start_time_ticks {
        let secs = ticks as f64 / 10_000_000.0;
        args.extend(["-ss".into(), format!("{:.6}", secs)]);
    }

    args.extend([
        "-i".into(),
        params
            .input_url
            .clone(),
    ]);

    let hw_suffix = if do_vpp_tonemap && matches!(accel, HardwareAccelerationType::Qsv)
    {
        let vpp =
            "tonemap_vaapi=format=nv12:p=bt709:t=bt709:m=bt709:extra_hw_frames=32";
        Some(format!("{vpp},hwmap=derive_device=qsv,format=qsv"))
    } else if matches!(accel, HardwareAccelerationType::Qsv) && hdr && !do_vpp_tonemap {
        Some("format=nv12".to_string())
    } else {
        hw_filter_suffix(accel)
    };

    // Stream mapping
    let scale_filter = if ffmpeg_video_codec != "copy" {
        if matches!(accel, HardwareAccelerationType::Qsv) && (!hdr || do_vpp_tonemap) {
            Some(build_qsv_scale_filter(params.max_width, params.max_height))
        } else {
            let tp = TranscodeParams {
                audio_sample_rate: None,
                max_width: params.max_width,
                max_height: params.max_height,
                ..Default::default()
            };
            build_scale_filter(&tp)
        }
    } else {
        None
    };

    if params.audio_only {
        args.extend(["-map".into(), "0:a:0".into(), "-vn".into()]);
    } else if params.burn_subtitle {
        if let Some(sub_idx) = params.subtitle_stream_index {
            // Image subtitle (PGS/DVD): bitmap overlay via filter_complex.
            let (out_w, out_h) = (params.max_width, params.max_height);
            let sub_scale = match (out_w, out_h) {
                (Some(w), Some(h)) => format!("scale={w}:{h}:fast_bilinear"),
                (Some(w), None) => format!("scale={w}:-1:fast_bilinear"),
                (None, Some(h)) => format!("scale=-1:{h}:fast_bilinear"),
                _ => String::new(),
            };
            let sub_preproc = if sub_scale.is_empty() {
                "scale".to_string()
            } else {
                format!("scale,{sub_scale}")
            };

            let filter = if is_hw
                && matches!(accel, HardwareAccelerationType::Qsv)
                && !hdr
                && !do_vpp_tonemap
            {
                // QSV path: overlay_qsv keeps video in GPU memory throughout;
                // tone map / relabel runs on the main branch before the overlay.
                // QSV-only: see the equivalent comment in build_hls_args.
                let sub_upload =
                    "format=bgra,hwupload=derive_device=qsv:extra_hw_frames=64";
                let overlay_size = match (out_w, out_h) {
                    (Some(w), Some(h)) => format!(":w={w}:h={h}"),
                    _ => String::new(),
                };
                let overlay_qsv =
                    format!("overlay_qsv=eof_action=pass:repeatlast=0{overlay_size}");
                let main_video =
                    build_vaapi_main_video(accel, treatment, &tonemap, out_w, out_h);
                format!(
                    "[0:{sub_idx}]{sub_preproc},{sub_upload}[sub];\
                     [0:v:0]{main_video}[vmain];\
                     [vmain][sub]{overlay_qsv}[v]"
                )
            } else {
                let main_video = build_cpu_main_video_filters(
                    scale_filter.clone(),
                    hdr,
                    do_sw_tonemap,
                    &params.tonemapping_algorithm,
                    params.tonemapping_desat,
                    params.tonemapping_peak,
                );
                build_cpu_overlay_complex(
                    sub_idx,
                    &sub_preproc,
                    &main_video,
                    hw_suffix.as_deref(),
                )
            };
            args.extend(["-filter_complex".into(), filter]);
            args.extend(["-map".into(), "[v]".into()]);
            if let Some(audio_idx) = params.audio_stream_index {
                args.extend(["-map".into(), format!("0:{}", audio_idx)]);
            } else {
                args.extend(["-map".into(), "0:a?".into()]);
            }
        }
    } else {
        let vf = match (&scale_filter, &hw_suffix) {
            (Some(s), Some(suf)) => Some(format!("{s},{suf}")),
            (Some(s), None) => Some(s.clone()),
            (None, Some(suf)) if !video_encoder.is_copy() => Some(suf.clone()),
            _ => None,
        };
        let vf = if hdr && ffmpeg_video_codec != "copy" {
            if do_vpp_tonemap && matches!(accel, HardwareAccelerationType::Vaapi) {
                let vpp = "tonemap_vaapi=format=nv12:p=bt709:t=bt709:m=bt709:extra_hw_frames=32";
                let base = vf.unwrap_or_default();
                Some(if base.is_empty() {
                    format!("format=nv12,hwupload,{vpp}")
                } else {
                    format!("{base},{vpp}")
                })
            } else if do_vpp_tonemap {
                vf
            } else if do_sw_tonemap {
                let algo = &params.tonemapping_algorithm;
                let desat = params.tonemapping_desat;
                let peak = params.tonemapping_peak;
                let out_fmt = if matches!(
                    accel,
                    HardwareAccelerationType::None | HardwareAccelerationType::V4l2m2m
                ) {
                    "yuv420p"
                } else {
                    "nv12"
                };
                let tonemapx = format!(
                    "tonemapx=tonemap={algo}:desat={desat:.1}:peak={peak:.1}:t=bt709:m=bt709:p=bt709:format={out_fmt}"
                );
                let upload = if matches!(accel, HardwareAccelerationType::Vaapi) {
                    ",hwupload"
                } else {
                    ""
                };
                Some(match scale_filter.as_deref() {
                    Some(s) => format!("{s},{tonemapx}{upload}"),
                    None => format!("{tonemapx}{upload}"),
                })
            } else if hw_gpu_resident(accel, treatment) {
                vf
            } else {
                let setparams =
                    "setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709";
                Some(match vf {
                    Some(f) => format!("{setparams},{f}"),
                    None => setparams.to_string(),
                })
            }
        } else {
            vf
        };
        if let Some(ref filter) = vf {
            args.extend(["-vf".into(), filter.clone()]);
        }
        if params
            .audio_stream_index
            .is_some()
            || params
                .subtitle_stream_index
                .is_some()
        {
            args.extend(["-map".into(), "0:v:0".into()]);
            if let Some(audio_idx) = params.audio_stream_index {
                args.extend(["-map".into(), format!("0:{}", audio_idx)]);
            } else {
                args.extend(["-map".into(), "0:a?".into()]);
            }
            if let Some(sub_idx) = params.subtitle_stream_index {
                if sub_idx >= 0 {
                    args.extend(["-map".into(), format!("0:{}?", sub_idx)]);
                }
            }
        }
    }

    // Video
    if params.audio_only {
        // `-vn` above intentionally suppresses all video output options.
    } else if ffmpeg_video_codec == "copy" {
        args.extend(["-c:v".into(), ffmpeg_video_codec.clone()]);
        // Apply hvc1 codec tag for HEVC Apple compatibility
        if params
            .source_video_codec
            .as_deref()
            .and_then(|s| {
                s.parse::<VideoCodec>()
                    .ok()
            })
            .as_ref()
            .map(VideoCodec::is_hevc)
            .unwrap_or(false)
        {
            args.extend(["-tag:v".into(), "hvc1".into()]);
        }
    } else if is_hw {
        args.extend(["-c:v".into(), ffmpeg_video_codec.clone()]);
        if let Some(bitrate) = params.video_bitrate {
            args.extend(["-b:v".into(), bitrate.to_string()]);
        }
    } else if ffmpeg_video_codec == "libx264" {
        args.extend(["-c:v".into(), ffmpeg_video_codec.clone()]);
        let preset = params
            .encoding_preset
            .unwrap_or_default()
            .to_string();
        args.extend([
            "-profile:v".into(),
            "high".into(),
            "-pix_fmt".into(),
            "yuv420p".into(),
            "-crf".into(),
            params
                .h264_crf
                .to_string(),
            "-preset".into(),
            preset,
        ]);
        if let Some(bitrate) = params.video_bitrate {
            args.extend([
                "-tag:v".into(),
                hevc_copy_tag(
                    params
                        .hevc_copy_tag
                        .as_deref(),
                )
                .into(),
            ]);
        }
    } else if ffmpeg_video_codec == "libx265" {
        args.extend(["-c:v".into(), ffmpeg_video_codec.clone()]);
        let preset = params
            .encoding_preset
            .unwrap_or_default()
            .to_string();
        args.extend([
            "-pix_fmt".into(),
            "yuv420p".into(),
            "-crf".into(),
            params
                .h265_crf
                .to_string(),
            "-preset".into(),
            preset,
        ]);
        if let Some(bitrate) = params.video_bitrate {
            args.extend([
                "-maxrate".into(),
                bitrate.to_string(),
                "-bufsize".into(),
                (bitrate * 2).to_string(),
            ]);
        }
    } else {
        args.extend(["-c:v".into(), ffmpeg_video_codec.clone()]);
        if let Some(bitrate) = params.video_bitrate {
            args.extend(["-b:v".into(), bitrate.to_string()]);
        }
    }

    // Audio
    args.extend(["-c:a".into(), ffmpeg_audio_codec.into()]);
    if ffmpeg_audio_codec == "copy" {
        if params
            .source_audio_codec
            .as_deref()
            .and_then(|s| {
                s.parse::<AudioCodec>()
                    .ok()
            })
            .as_ref()
            .map(AudioCodec::needs_adts_reframe)
            .unwrap_or(false)
        {
            args.extend(["-bsf:a".into(), "aac_adtstoasc".into()]);
        }
    } else {
        if let Some(bitrate) = params.audio_bitrate {
            args.extend(["-b:a".into(), bitrate.to_string()]);
        }
        if let Some(rate) = params.audio_sample_rate {
            args.extend(["-ar".into(), rate.to_string()]);
        }
        if let Some(ch) = params.audio_channels {
            args.extend(["-ac".into(), ch.to_string()]);
        }
        if params.normalize_audio_loudness {
            args.extend(["-af".into(), "loudnorm=I=-14:TP=-1:LRA=11".into()]);
        }
    }

    // Format-specific flags
    args.extend(["-strict".into(), "unofficial".into()]);
    if matches!(format, "mp4" | "ipod") {
        args.extend([
            "-movflags".into(),
            "frag_keyframe+empty_moov+default_base_moof".into(),
        ]);
    }

    args.extend(["-f".into(), format.into(), "pipe:1".into()]);

    args
}

fn redact_ffmpeg_input_args(args: &[String]) -> Vec<String> {
    let mut redacted = args.to_vec();
    for index in 1..redacted.len() {
        if redacted[index - 1] == "-i" {
            redacted[index] = "<input-redacted>".to_string();
        }
    }
    redacted
}

/// Start a progressive transcode that returns a readable byte stream.
pub fn start_progressive_transcode(
    params: ProgressiveTranscodeParams,
) -> Result<
    impl futures::Stream<Item = std::result::Result<bytes::Bytes, std::io::Error>>,
> {
    let args = build_progressive_args(&params);
    debug!(
        "ffmpeg progressive args: {:?}",
        redact_ffmpeg_input_args(&args)
    );

    let env_overrides =
        ffmpeg_env_overrides(params.hardware_acceleration_type, &params.vaapi_driver);
    let mut cmd = tokio::process::Command::new(ffmpeg_bin());
    cmd.args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in env_overrides {
        cmd.env(k, v);
    }
    let mut child = cmd
        .spawn()
        .map_err(|e| anyhow!("Failed to spawn ffmpeg: {}", e))?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("Failed to capture ffmpeg stdout"))?;

    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| anyhow!("Failed to capture ffmpeg stderr"))?;

    // Log stderr line-by-line at DEBUG and reap child when done.
    tokio::spawn(async move {
        use tokio::io::AsyncBufReadExt;
        let mut lines = tokio::io::BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines
            .next_line()
            .await
        {
            if !line.is_empty() {
                debug!("ffmpeg: {}", crate::playback::probe::redact_urls_in(&line));
            }
        }
        match child
            .wait()
            .await
        {
            Ok(status) if !status.success() => {
                if status.code() == Some(224) {
                    debug!(
                        "progressive ffmpeg exited after client disconnect: {}",
                        status
                    )
                } else {
                    error!("progressive ffmpeg exited: {}", status)
                }
            }
            Ok(status) => debug!("progressive ffmpeg exited: {}", status),
            Err(e) => error!("progressive ffmpeg wait error: {}", e),
        }
    });

    info!(
        "Starting progressive transcode (container={}, vcodec={}, acodec={})",
        params.container, params.video_codec, params.audio_codec
    );

    Ok(tokio_util::io::ReaderStream::new(stdout))
}

/// Generate the variant (child) HLS playlist server-side as a VOD playlist.
///
/// Lists ALL segments from time 0 to the end of the media so HLS.js can seek
/// to any position immediately. Each segment URL includes `runtimeTicks` and
/// `actualSegmentLengthTicks` query params so the segment handler knows the
/// cumulative position when it needs to restart FFmpeg.
pub fn generate_variant_playlist(
    session: &TranscodeSession,
    query_string: &str,
) -> String {
    let runtime_ticks = session.runtime_ticks;
    let segment_length = session.segment_length;
    let play_session_id = &session.id;

    let start_time_secs = session.start_time_secs;
    let use_fmp4 = session.use_fmp4();
    // fMP4 segments require HLS version 7; standard TS segments need version 6.
    let version = if use_fmp4 { 7u32 } else { 6u32 };
    let seg_ext = if use_fmp4 { "m4s" } else { "ts" };

    let extra_qs = if query_string.is_empty() {
        String::new()
    } else {
        format!("&{}", query_string)
    };

    if runtime_ticks <= 0 || segment_length == 0 {
        // Fallback: single long segment (shouldn't happen in practice)
        let mut buf = format!(
            "#EXTM3U\n\
             #EXT-X-PLAYLIST-TYPE:VOD\n\
             #EXT-X-VERSION:{version}\n\
             #EXT-X-TARGETDURATION:{seg}\n\
             #EXT-X-MEDIA-SEQUENCE:0\n",
            version = version,
            seg = segment_length,
        );
        if use_fmp4 {
            buf.push_str(&format!(
                "#EXT-X-MAP:URI=\"init.mp4?PlaySessionId={}\"\n",
                play_session_id
            ));
        }
        buf.push_str(&format!(
            "#EXTINF:{seg}.000000, nodesc\n\
             segment_00000.{ext}?PlaySessionId={psid}{qs}\n\
             #EXT-X-ENDLIST\n",
            seg = segment_length,
            ext = seg_ext,
            psid = play_session_id,
            qs = extra_qs,
        ));
        return buf;
    }

    let seg_length_ticks = (segment_length as i64)
        .to_ticks(TickUnit::Seconds)
        .unwrap_or(0);
    let whole_segments = runtime_ticks / seg_length_ticks;
    let remaining_ticks = runtime_ticks % seg_length_ticks;
    let total_segments = whole_segments + if remaining_ticks > 0 { 1 } else { 0 };

    let target_duration = segment_length + 1; // +1 to cover keyframe-boundary drift (HLS spec: must be >= any segment duration)

    let mut buf = String::with_capacity(total_segments as usize * 120);
    buf.push_str("#EXTM3U\n");
    buf.push_str("#EXT-X-PLAYLIST-TYPE:VOD\n");
    buf.push_str(&format!("#EXT-X-VERSION:{}\n", version));
    buf.push_str(&format!("#EXT-X-TARGETDURATION:{}\n", target_duration));
    buf.push_str("#EXT-X-MEDIA-SEQUENCE:0\n");
    if start_time_secs > 0 {
        buf.push_str(&format!(
            "#EXT-X-START:TIME-OFFSET={:.6},PRECISE=YES\n",
            start_time_secs as f64
        ));
    }
    if use_fmp4 {
        buf.push_str(&format!(
            "#EXT-X-MAP:URI=\"init.mp4?PlaySessionId={}\"\n",
            play_session_id
        ));
    }

    let mut cumulative_ticks: i64 = 0;
    for i in 0..total_segments {
        let length_ticks = if i < whole_segments {
            seg_length_ticks
        } else {
            remaining_ticks
        };
        let length_secs = length_ticks as f64 / 10_000_000.0;

        buf.push_str(&format!("#EXTINF:{:.6}, nodesc\n", length_secs));
        buf.push_str(&format!(
            "segment_{:05}.{}?PlaySessionId={}&runtimeTicks={}&actualSegmentLengthTicks={}{}\n",
            i,
            seg_ext,
            play_session_id,
            cumulative_ticks,
            length_ticks,
            extra_qs,
        ));

        cumulative_ticks += length_ticks;
    }

    buf.push_str("#EXT-X-ENDLIST\n");
    buf
}

/// Generate the HEVC codec string for HLS CODECS attribute.
/// Matches Jellyfin's `HlsCodecStringHelpers.GetH265String()`.
fn hevc_hls_codec_string(
    tag: &str,
    profile: Option<&str>,
    level: Option<f64>,
) -> String {
    let profile_part = match profile {
        Some(p)
            if p.eq_ignore_ascii_case("main 10")
                || p.eq_ignore_ascii_case("main10") =>
        {
            "2.4"
        }
        _ => "1.4",
    };
    let level_val = level.unwrap_or(150.0) as i32;
    format!("{}.{}.L{}.B0", tag, profile_part, level_val)
}

/// Generate a master HLS playlist that references the variant playlist.
pub fn generate_master_playlist(session: &TranscodeSession) -> String {
    if session.video_codec == "none" {
        return format!(
            "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-STREAM-INF:BANDWIDTH=560000,CODECS=\"mp4a.40.2\"\nmain.m3u8?PlaySessionId={}\n",
            session.id
        );
    }

    use remux_sdks::remux::VideoRangeType;

    let play_session_id = &session.id;

    let video_codec_str: String = match &session.video_codec {
        CodecTarget::Copy => {
            if session
                .source_video_codec
                .as_deref()
                .and_then(|s| {
                    s.parse::<VideoCodec>()
                        .ok()
                })
                .as_ref()
                .map(VideoCodec::is_hevc)
                .unwrap_or(false)
            {
                // Must name the fourcc build_hls_args actually wrote, or
                // clients that validate CODECS against the segments (Safari
                // via MSE) reject the stream.
                hevc_hls_codec_string(
                    hevc_copy_tag(
                        session
                            .hevc_copy_tag
                            .as_deref(),
                    ),
                    session
                        .source_video_profile
                        .as_deref(),
                    session.source_video_level,
                )
            } else {
                "avc1.640028".to_string()
            }
        }
        CodecTarget::Transcode(codec) => match codec.as_str() {
            // Encoding produces MPEG-TS segments, which carry no sample entry
            // at all; hvc1 is the conventional RFC 6381 identifier there.
            "hevc" | "libx265" => hevc_hls_codec_string(
                "hvc1",
                session
                    .source_video_profile
                    .as_deref(),
                session.source_video_level,
            ),
            _ => "avc1.640028".to_string(),
        },
    };
    let audio_codec_str = if session
        .audio_codec
        .is_copy()
        && session
            .segment_container()
            .can_copy_audio(
                session
                    .source_audio_codec
                    .as_deref(),
            ) {
        // Use the actual source codec when copying so the CODECS attribute
        // matches the bitstream. Browsers that see "mp4a.40.2" but receive
        // eac3 will fail to initialize the audio decoder. Otherwise
        // build_hls_args encodes AAC.
        match session
            .source_audio_codec
            .as_deref()
            .and_then(|s| {
                s.parse::<AudioCodec>()
                    .ok()
            }) {
            Some(AudioCodec::Eac3) => "ec-3",
            Some(AudioCodec::Ac3) => "ac-3",
            _ => "mp4a.40.2",
        }
    } else {
        "mp4a.40.2"
    };
    // A probed source without a video stream (a music track): the playlist
    // must not advertise a video codec, resolution or frame rate.
    let audio_only = session
        .source_video_codec
        .is_none()
        && session
            .source_video_width
            .is_none()
        && session
            .source_audio_codec
            .is_some();
    if audio_only {
        return format!(
            "#EXTM3U\n\
             #EXT-X-VERSION:6\n\
             #EXT-X-INDEPENDENT-SEGMENTS\n\
             #EXT-X-STREAM-INF:BANDWIDTH=320000,AVERAGE-BANDWIDTH=320000,CODECS=\"{audio_codec_str}\"\n\
             main.m3u8?PlaySessionId={play_session_id}\n"
        );
    }
    let codecs = format!("{},{}", video_codec_str, audio_codec_str);

    // VIDEO-RANGE: only meaningful for copy-mode (passthrough) video. Transcoded output is SDR.
    let video_range_attr = if session
        .video_codec
        .is_copy()
    {
        match session.source_video_range_type {
            Some(VideoRangeType::Hdr10)
            | Some(VideoRangeType::Hdr10Plus)
            | Some(VideoRangeType::DoviWithHdr10)
            | Some(VideoRangeType::DoviWithEl)
            | Some(VideoRangeType::DoviWithHdr10Plus)
            | Some(VideoRangeType::DoviWithElHdr10Plus)
            | Some(VideoRangeType::Dovi) => ",VIDEO-RANGE=PQ",
            Some(VideoRangeType::Hlg) | Some(VideoRangeType::DoviWithHlg) => {
                ",VIDEO-RANGE=HLG"
            }
            _ => ",VIDEO-RANGE=SDR",
        }
    } else {
        ",VIDEO-RANGE=SDR"
    };

    let resolution_attr =
        match (session.source_video_width, session.source_video_height) {
            (Some(w), Some(h)) => format!(",RESOLUTION={}x{}", w, h),
            _ => String::new(),
        };

    let frame_rate_attr = match session.source_frame_rate {
        Some(fps) if fps > 0.0 => format!(",FRAME-RATE={:.3}", fps),
        _ => String::new(),
    };

    debug!(
        source_video_codec = ?session.source_video_codec,
        source_video_profile = ?session.source_video_profile,
        source_video_level = ?session.source_video_level,
        source_video_range_type = ?session.source_video_range_type,
        source_video_width = session.source_video_width,
        source_video_height = session.source_video_height,
        source_frame_rate = session.source_frame_rate,
        video_codec = %session.video_codec,
        codecs = codecs.as_str(),
        "generating master HLS playlist"
    );

    format!(
        "#EXTM3U\n\
         #EXT-X-VERSION:6\n\
         #EXT-X-INDEPENDENT-SEGMENTS\n\
         #EXT-X-STREAM-INF:BANDWIDTH=2000000,AVERAGE-BANDWIDTH=2000000,CODECS=\"{codecs}\"{video_range}{resolution}{frame_rate}\n\
         main.m3u8?PlaySessionId={play_session_id}\n",
        codecs = codecs,
        video_range = video_range_attr,
        resolution = resolution_attr,
        frame_rate = frame_rate_attr,
        play_session_id = play_session_id,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use remux_sdks::remux::TranscodeReasons;
    use std::path::PathBuf;
    use uuid::Uuid;

    // ── helpers ──────────────────────────────────────────────────────────────

    fn args_contains(args: &[String], flag: &str) -> bool {
        args.iter()
            .any(|a| a == flag)
    }

    fn arg_after<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
        args.windows(2)
            .find(|w| w[0] == flag)
            .map(|w| w[1].as_str())
    }

    #[test]
    fn speculative_prewarm_has_a_bounded_buffer() {
        let now = Instant::now();
        let mut state = AdaptiveBufferState::default();
        assert_eq!(state.target_for("warm", 0, true, 6, now), 12);
    }

    #[test]
    fn adaptive_buffer_prioritizes_two_cold_starts() {
        let now = Instant::now();
        let mut state = AdaptiveBufferState::default();
        assert_eq!(state.target_for("first", 0, false, 6, now), 180);
        assert_eq!(
            state.target_for("second", 0, false, 6, now + Duration::from_millis(1)),
            180
        );
        assert_eq!(
            state.target_for("third", 0, false, 6, now + Duration::from_millis(2)),
            6
        );
    }

    #[test]
    fn new_startup_preempts_idle_completion_fill() {
        let now = Instant::now();
        let mut state = AdaptiveBufferState::default();
        assert_eq!(
            state.target_for("ready", GUARANTEED_BUFFER_SECS, false, 6, now),
            IDLE_FILL_BUFFER_SECS
        );
        assert_eq!(
            state.target_for("cold", 0, false, 6, now + Duration::from_millis(1)),
            GUARANTEED_BUFFER_SECS
        );
        assert_eq!(
            state.target_for(
                "ready",
                GUARANTEED_BUFFER_SECS,
                false,
                6,
                now + Duration::from_millis(2)
            ),
            GUARANTEED_BUFFER_SECS
        );
    }

    // ── select_hw_accel tests ─────────────────────────────────────────────────

    fn no_devices(_: &str) -> bool {
        false
    }
    fn all_devices(_: &str) -> bool {
        true
    }

    /// Render an `ffmpeg -encoders` listing containing exactly `encoders`.
    fn encoders_listing(encoders: &[&str]) -> String {
        std::iter::once("Encoders:".to_string())
            .chain(
                encoders
                    .iter()
                    .map(|e| format!(" V....D {e} test encoder")),
            )
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// The tests below predate encode-capability gating and are written against
    /// `ffmpeg -hwaccels` output. Translate to an encoder listing under the old
    /// assumption that every decode hwaccel implies its matching encoder, so they
    /// keep asserting the device/vendor precedence rules they were written for.
    fn select_hw_accel(
        hwaccels_output: &str,
        device_exists: impl Fn(&str) -> bool,
        drm_vendor: impl Fn() -> Option<String>,
    ) -> HardwareAccelerationType {
        let encoders: Vec<&str> = hwaccels_output
            .lines()
            .filter_map(|l| match l.trim() {
                "cuda" => Some("h264_nvenc"),
                "qsv" => Some("h264_qsv"),
                "vaapi" => Some("h264_vaapi"),
                "videotoolbox" => Some("h264_videotoolbox"),
                "v4l2m2m" => Some("h264_v4l2m2m"),
                "rkmpp" => Some("h264_rkmpp"),
                _ => None,
            })
            .collect();
        super::select_hw_accel(&encoders_listing(&encoders), device_exists, drm_vendor)
    }

    #[test]
    fn a_recorded_stream_keeps_a_little_behind_the_playback_position() {
        // 6 s segments: 130 s played, 30 s kept, so segments below 16 go.
        assert_eq!(super::cleanup_cutoff(false, 130, 6), Some(16));
        assert_eq!(super::cleanup_cutoff(false, 30, 6), None);
        assert_eq!(super::cleanup_cutoff(false, 0, 6), None);
    }

    #[test]
    fn a_live_stream_is_not_cleaned_up_by_position() {
        // Its sliding playlist deletes segments; a client with no progress
        // reports must not matter either way.
        assert_eq!(super::cleanup_cutoff(true, 0, 6), None);
        assert_eq!(super::cleanup_cutoff(true, 3600, 6), None);
    }

    #[test]
    fn live_hls_is_a_thirty_minute_sliding_window_and_vod_an_event_playlist() {
        let args_for = |is_live| {
            super::build_hls_args(&super::TranscodeParams {
                is_live,
                segment_length: 6,
                ..Default::default()
            })
        };
        let live = args_for(true);
        assert_eq!(arg_after(&live, "-hls_list_size"), Some("300"));
        assert_eq!(arg_after(&live, "-hls_flags"), Some("delete_segments"));
        assert_eq!(arg_after(&live, "-hls_playlist_type"), None);

        let vod = args_for(false);
        assert_eq!(arg_after(&vod, "-hls_list_size"), Some("0"));
        assert_eq!(arg_after(&vod, "-hls_playlist_type"), Some("event"));
        assert_eq!(arg_after(&vod, "-hls_flags"), None);
    }

    #[test]
    fn segment_index_parses_ts_and_m4s_and_rejects_non_segment_files() {
        assert_eq!(segment_index("segment_00042.ts"), Some(42));
        assert_eq!(segment_index("segment_00042.m4s"), Some(42));
        assert_eq!(segment_index("segment_00000.m4s"), Some(0));
        assert_eq!(segment_index("init.mp4"), None);
        assert_eq!(segment_index("playlist.m3u8"), None);
    }

    #[test]
    fn highest_segment_index_finds_the_max_across_m4s_segments() {
        // Regression test for #560: HEVC-copy sessions write .m4s segments,
        // and the buffer monitor must see them the same as .ts ones.
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "segment_00000.m4s",
            "segment_00003.m4s",
            "segment_00001.m4s",
        ] {
            std::fs::write(
                dir.path()
                    .join(name),
                b"",
            )
            .unwrap();
        }
        assert_eq!(
            highest_segment_index(
                &dir.path()
                    .to_path_buf()
            ),
            Some(3)
        );
    }

    #[test]
    fn highest_segment_index_finds_the_max_across_ts_segments() {
        let dir = tempfile::tempdir().unwrap();
        for name in ["segment_00000.ts", "segment_00007.ts", "segment_00002.ts"] {
            std::fs::write(
                dir.path()
                    .join(name),
                b"",
            )
            .unwrap();
        }
        assert_eq!(
            highest_segment_index(
                &dir.path()
                    .to_path_buf()
            ),
            Some(7)
        );
    }

    #[test]
    fn highest_segment_index_is_none_for_an_empty_or_missing_dir() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(
            highest_segment_index(
                &dir.path()
                    .to_path_buf()
            ),
            None
        );
        assert_eq!(
            highest_segment_index(&PathBuf::from("/nonexistent/remux-test-dir")),
            None
        );
    }

    #[test]
    fn segment_start_index_matches_the_seek_offset() {
        // 1255s seek, 6s segments: floor(1255/6) = 209 — same formula
        // build_hls_args uses for -start_number.
        assert_eq!(segment_start_index(Some(1255 * 10_000_000), 6), 209);
        assert_eq!(segment_start_index(None, 6), 0);
        assert_eq!(segment_start_index(Some(0), 6), 0);
    }

    #[test]
    fn buffered_secs_from_segments_is_relative_to_the_seek_start_index() {
        // Regression test: a seek to 1255s starts ffmpeg at segment index
        // ~209 (segment names are absolute, offset by the seek position —
        // see segment_start_index), not 0. Only one segment has actually
        // been produced since the seek, so this must read as one
        // segment_length of buffered output, not 210 segments' worth.
        assert_eq!(buffered_secs_from_segments(Some(209), 209, 6), 6);
        assert_eq!(buffered_secs_from_segments(Some(212), 209, 6), 24);
        // No seek: start_index is 0, matches the old file-count behavior.
        assert_eq!(buffered_secs_from_segments(Some(3), 0, 6), 24);
        assert_eq!(buffered_secs_from_segments(None, 0, 6), 0);
        // Defensive: an index somehow below start_index never underflows.
        assert_eq!(buffered_secs_from_segments(Some(100), 209, 6), 6);
    }

    #[test]
    fn delete_old_segments_prunes_m4s_segments_below_cutoff() {
        let dir = tempfile::tempdir().unwrap();
        for name in [
            "segment_00000.m4s",
            "segment_00001.m4s",
            "segment_00002.m4s",
        ] {
            std::fs::write(
                dir.path()
                    .join(name),
                b"",
            )
            .unwrap();
        }
        delete_old_segments(
            &dir.path()
                .to_path_buf(),
            2,
        );
        let remaining: std::collections::HashSet<String> =
            std::fs::read_dir(dir.path())
                .unwrap()
                .flatten()
                .map(|e| {
                    e.file_name()
                        .to_string_lossy()
                        .into_owned()
                })
                .collect();
        assert_eq!(
            remaining,
            ["segment_00002.m4s".to_string()]
                .into_iter()
                .collect()
        );
    }

    #[test]
    fn hw_none_when_no_hwaccels_listed() {
        assert_eq!(
            select_hw_accel("", all_devices, || None),
            HardwareAccelerationType::None
        );
    }

    #[test]
    fn hw_none_when_devices_absent() {
        let hwaccels =
            "Hardware acceleration methods:\ncuda\nvaapi\nqsv\nv4l2m2m\nrkmpp\n";
        assert_eq!(
            select_hw_accel(hwaccels, no_devices, || None),
            HardwareAccelerationType::None
        );
    }

    #[test]
    fn hw_nvenc_requires_cuda_and_device() {
        let hwaccels = "Hardware acceleration methods:\ncuda\n";
        // Device present
        assert_eq!(
            select_hw_accel(hwaccels, |p| p == "/dev/nvidia0", || None),
            HardwareAccelerationType::Nvenc
        );
        // Device absent
        assert_eq!(
            select_hw_accel(hwaccels, no_devices, || None),
            HardwareAccelerationType::None
        );
    }

    #[test]
    fn hw_vaapi_requires_vaapi_and_device() {
        let hwaccels = "Hardware acceleration methods:\nvaapi\n";
        assert_eq!(
            select_hw_accel(hwaccels, |p| p == "/dev/dri/renderD128", || None),
            HardwareAccelerationType::Vaapi
        );
        assert_eq!(
            select_hw_accel(hwaccels, no_devices, || None),
            HardwareAccelerationType::None
        );
    }

    #[test]
    fn hw_qsv_beats_vaapi_when_both_available() {
        let hwaccels = "Hardware acceleration methods:\nvaapi\nqsv\n";
        assert_eq!(
            select_hw_accel(
                hwaccels,
                |p| p == "/dev/dri/renderD128",
                || { Some("0x8086".to_string()) }
            ),
            HardwareAccelerationType::Qsv
        );
    }

    #[test]
    fn hw_qsv_requires_dri_device() {
        let hwaccels = "Hardware acceleration methods:\nqsv\n";
        assert_eq!(
            select_hw_accel(
                hwaccels,
                |p| p == "/dev/dri/renderD128",
                || { Some("0x8086".to_string()) }
            ),
            HardwareAccelerationType::Qsv
        );
        assert_eq!(
            select_hw_accel(hwaccels, no_devices, || Some("0x8086".to_string())),
            HardwareAccelerationType::None
        );
    }

    #[test]
    fn hw_rkmpp_requires_mpp_service_device() {
        let hwaccels = "Hardware acceleration methods:\nrkmpp\n";
        assert_eq!(
            select_hw_accel(hwaccels, |p| p == "/dev/mpp_service", || None),
            HardwareAccelerationType::Rkmpp
        );
        // This was the Asahi Linux bug: rkmpp listed but device absent → None
        assert_eq!(
            select_hw_accel(hwaccels, no_devices, || None),
            HardwareAccelerationType::None
        );
    }

    #[test]
    fn hw_v4l2m2m_requires_video0_device() {
        let hwaccels = "Hardware acceleration methods:\nv4l2m2m\n";
        assert_eq!(
            select_hw_accel(hwaccels, |p| p == "/dev/video0", || None),
            HardwareAccelerationType::V4l2m2m
        );
        assert_eq!(
            select_hw_accel(hwaccels, no_devices, || None),
            HardwareAccelerationType::None
        );
    }

    #[test]
    fn hw_videotoolbox_only_on_macos() {
        let hwaccels = "Hardware acceleration methods:\nvideotoolbox\n";
        let expected = if cfg!(target_os = "macos") {
            HardwareAccelerationType::VideoToolbox
        } else {
            HardwareAccelerationType::None
        };
        assert_eq!(select_hw_accel(hwaccels, all_devices, || None), expected);
    }

    #[test]
    fn hw_priority_nvenc_over_vaapi() {
        // When both are available nvenc wins
        let hwaccels = "Hardware acceleration methods:\ncuda\nvaapi\n";
        assert_eq!(
            select_hw_accel(hwaccels, all_devices, || None),
            HardwareAccelerationType::Nvenc
        );
    }

    #[test]
    fn hw_falls_through_to_rkmpp_when_others_absent() {
        let hwaccels =
            "Hardware acceleration methods:\ncuda\nvaapi\nqsv\nv4l2m2m\nrkmpp\n";
        // Only /dev/mpp_service present
        assert_eq!(
            select_hw_accel(hwaccels, |p| p == "/dev/mpp_service", || None),
            HardwareAccelerationType::Rkmpp
        );
    }

    // ── HW-failure attribution (verbatim stderr captured in production) ───────

    /// Real VAAPI-on-NVIDIA failure: genuinely the encoder, so fall back.
    #[test]
    fn hw_failure_detected_for_missing_vaapi_entrypoint() {
        let stderr = "[h264_vaapi @ 0x55baa0438440] No usable encoding entrypoint found for \
             profile VAProfileH264High (7).\n[vost#0:0/h264_vaapi @ 0x55baa04313c0] Error while \
             opening encoder - maybe incorrect parameters such as bit_rate, rate, width or \
             height.\n[out#0/hls @ 0x55ba9fcccd80] Nothing was written into output file";
        assert!(is_hw_encoder_failure(stderr));
    }

    /// Real VAAPI tonemap failure.
    #[test]
    fn hw_failure_detected_for_unsupported_vaapi_profile() {
        let stderr = "[Parsed_tonemap_vaapi_2 @ 0x7f414c004a00] Failed to create processing \
             pipeline config: 12 (the requested VAProfile is not supported).";
        assert!(is_hw_encoder_failure(stderr));
    }

    /// Real NVENC session that failed because its output directory vanished. The
    /// encoder opened fine — this must NOT be attributed to hardware, which is
    /// what previously downgraded live sessions to libx264.
    #[test]
    fn io_failure_not_attributed_to_hw_encoder() {
        let stderr = "[hls @ 0x562e2c6285c0] Failed to open file \
             'transcode_sessions/106d41f9211549a78cc66230de74726e/segment_00000.ts'\n\
             [vost#0:0/h264_nvenc @ 0x562e2c647040] Error submitting a packet to the muxer: No \
             such file or directory\n[out#0/hls @ 0x562e2c61b000] Error muxing a packet\n\
             [out#0/hls @ 0x562e2c61b000] Task finished with error code: -2 (No such file or \
             directory)\n[hls @ 0x562e2c6285c0] failed to rename file \
             transcode_sessions/106d41f9211549a78cc66230de74726e/main.m3u8.tmp to \
             transcode_sessions/106d41f9211549a78cc66230de74726e/main.m3u8: No such file or \
             directory";
        assert!(
            !is_hw_encoder_failure(stderr),
            "a vanished output dir is not an encoder fault"
        );
    }

    #[test]
    fn network_failure_not_attributed_to_hw_encoder() {
        let stderr = "[in#0 @ 0x55b0] Error opening input: Server returned 404 Not Found\n\
             Error opening input file https://example.invalid/movie.mkv.";
        assert!(!is_hw_encoder_failure(stderr));
    }

    #[test]
    fn hw_failure_detected_for_exhausted_nvenc_sessions() {
        let stderr = "[h264_nvenc @ 0x5566] OpenEncodeSessionEx failed: out of memory (10): \
             (no details)";
        assert!(is_hw_encoder_failure(stderr));
    }

    // ── encode-capability / vendor gating (regression: NVIDIA box chose VAAPI) ──

    /// The production failure: an NVIDIA host whose ffmpeg lists `h264_vaapi` and
    /// whose NVIDIA driver supplies /dev/dri/renderD128. nvidia-vaapi-driver is
    /// decode-only, so VAAPI would fail at encoder-open. Must not be selected.
    #[test]
    fn hw_never_selects_vaapi_on_nvidia_hardware() {
        let encoders = encoders_listing(&["h264_vaapi"]);
        assert_eq!(
            super::select_hw_accel(
                &encoders,
                |p| p == "/dev/dri/renderD128",
                || Some("0x10de".to_string()),
            ),
            HardwareAccelerationType::None,
            "VAAPI is decode-only on NVIDIA and must never be selected"
        );
    }

    /// VAAPI stays selectable on non-NVIDIA hardware with a render node.
    #[test]
    fn hw_selects_vaapi_on_amd() {
        let encoders = encoders_listing(&["h264_vaapi"]);
        assert_eq!(
            super::select_hw_accel(
                &encoders,
                |p| p == "/dev/dri/renderD128",
                || Some("0x1002".to_string()),
            ),
            HardwareAccelerationType::Vaapi
        );
    }

    /// Selection keys off `ffmpeg -encoders`, never the decode-side `-hwaccels`
    /// list: a build advertising `cuda` decode but lacking h264_nvenc is not NVENC.
    #[test]
    fn hw_nvenc_requires_encoder_not_decode_support() {
        let encoders = encoders_listing(&["h264_vaapi"]);
        assert_eq!(
            super::select_hw_accel(&encoders, all_devices, || None),
            HardwareAccelerationType::Vaapi,
            "cuda decode without h264_nvenc must not yield Nvenc"
        );
    }

    #[test]
    fn hw_selects_nvenc_when_encoder_and_device_present() {
        let encoders = encoders_listing(&["h264_nvenc", "h264_vaapi"]);
        assert_eq!(
            super::select_hw_accel(&encoders, all_devices, || Some(
                "0x10de".to_string()
            )),
            HardwareAccelerationType::Nvenc
        );
    }

    /// On NVIDIA, NVENC is the only candidate — VAAPI must be filtered out, so a
    /// failed NVENC smoke test falls through to software rather than to VAAPI.
    #[test]
    fn hw_candidates_on_nvidia_exclude_vaapi() {
        let encoders = encoders_listing(&["h264_nvenc", "h264_vaapi"]);
        assert_eq!(
            hw_accel_candidates(&encoders, all_devices, || Some("0x10de".to_string())),
            vec![HardwareAccelerationType::Nvenc]
        );
    }

    /// An encoder listed by ffmpeg but with no matching device is not viable.
    #[test]
    fn hw_nvenc_requires_device_node() {
        let encoders = encoders_listing(&["h264_nvenc"]);
        assert_eq!(
            super::select_hw_accel(&encoders, no_devices, || None),
            HardwareAccelerationType::None
        );
    }

    fn default_hls(output_dir: PathBuf) -> TranscodeParams {
        TranscodeParams {
            audio_sample_rate: None,
            input_url: "http://localhost/test.mkv".into(),
            output_dir,
            ..Default::default()
        }
    }

    fn default_progressive() -> ProgressiveTranscodeParams {
        ProgressiveTranscodeParams {
            audio_sample_rate: None,
            input_url: "http://localhost/test.mkv".into(),
            input_is_hls: false,
            container: "mp4".into(),
            audio_only: false,
            video_codec: "copy".into(),
            audio_codec: "aac".into(),
            start_time_ticks: None,
            max_width: None,
            max_height: None,
            video_bitrate: None,
            audio_bitrate: None,
            audio_channels: None,
            audio_stream_index: None,
            subtitle_stream_index: None,
            burn_subtitle: false,
            subtitle_width: None,
            subtitle_height: None,
            encoding_preset: None,
            source_video_codec: None,
            source_audio_codec: None,
            hardware_acceleration_type: HardwareAccelerationType::None,
            vaapi_device: "/dev/dri/renderD128".into(),
            vaapi_driver: String::new(),
            source_video_range_type: None,
            enable_tonemapping: false,
            enable_vpp_tonemapping: false,
            tonemapping_algorithm: "hable".into(),
            tonemapping_desat: 0.0,
            tonemapping_peak: 0.0,
            allow_hevc_encoding: false,
            allow_av1_encoding: false,
            h264_crf: 23,
            normalize_audio_loudness: false,
        }
    }

    // ── HLS tests ────────────────────────────────────────────────────────────

    #[test]
    fn requested_bitrate_is_used_when_source_bitrate_is_missing() {
        let bitrate = Some(effective_video_bitrate(None, Some(4_000_000), None));
        assert_eq!(bitrate, Some(4_000_000));

        let hls_args = build_hls_args(&TranscodeParams {
            video_codec: "libx264".into(),
            accelerator: Box::new(qsv()),
            video_bitrate: bitrate,
            ..default_hls(PathBuf::from("/tmp/test_hls_missing_source_bitrate"))
        });
        assert_eq!(arg_after(&hls_args, "-b:v"), Some("4000000"));

        let progressive_args = build_progressive_args(&ProgressiveTranscodeParams {
            video_codec: "libx264".into(),
            accelerator: Box::new(qsv()),
            video_bitrate: bitrate,
            ..default_progressive()
        });
        assert_eq!(arg_after(&progressive_args, "-b:v"), Some("4000000"));
    }

    #[test]
    fn source_bitrate_and_streaming_cap_are_preserved() {
        assert_eq!(
            effective_video_bitrate(Some(8_000_000), Some(4_000_000), Some(3_000_000)),
            3_000_000
        );
        assert_eq!(
            effective_video_bitrate(Some(2_000_000), Some(4_000_000), Some(3_000_000)),
            2_000_000
        );
        assert_eq!(
            effective_video_bitrate(Some(2_000_000), None, None),
            2_000_000
        );
        // A known source above the default keeps its own rate.
        assert_eq!(
            effective_video_bitrate(Some(20_000_000), None, Some(150_000_000)),
            20_000_000
        );
    }

    #[test]
    fn unknown_source_bitrate_assumes_the_default() {
        // A high LAN cap must not become the encode target.
        assert_eq!(
            effective_video_bitrate(None, None, Some(150_000_000)),
            UNKNOWN_SOURCE_VIDEO_BITRATE
        );
        assert_eq!(
            effective_video_bitrate(None, None, None),
            UNKNOWN_SOURCE_VIDEO_BITRATE
        );
        // A lower client cap still wins.
        assert_eq!(
            effective_video_bitrate(None, Some(10_000_000), Some(1_500_000)),
            1_500_000
        );
    }

    #[test]
    fn non_positive_bitrates_are_ignored() {
        assert_eq!(
            effective_video_bitrate(Some(0), Some(-1), Some(0)),
            UNKNOWN_SOURCE_VIDEO_BITRATE
        );
        assert_eq!(
            effective_video_bitrate(Some(2_000_000), Some(-1), None),
            2_000_000
        );
    }

    #[test]
    fn hls_basic_copy() {
        let dir = PathBuf::from("/tmp/test_session");
        let args = build_hls_args(&default_hls(dir.clone()));

        assert_eq!(arg_after(&args, "-c:v"), Some("copy"));
        assert_eq!(arg_after(&args, "-c:a"), Some("aac"));
        assert_eq!(arg_after(&args, "-f"), Some("hls"));
        assert_eq!(arg_after(&args, "-hls_flags"), Some("temp_file"));
        // Default TS segments — no fmp4 flag
        assert!(!args_contains(&args, "-hls_segment_type"));
        // Playlist and segment paths
        assert!(
            args.iter()
                .any(|a| a.ends_with("main.m3u8"))
        );
        assert!(
            args.iter()
                .any(|a| a.contains("segment_") && a.ends_with(".ts"))
        );
    }

    #[test]
    fn hls_hevc_copy_uses_fmp4() {
        let dir = PathBuf::from("/tmp/test_hevc");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "copy".into(),
            source_video_codec: Some("hevc".into()),
            ..default_hls(dir)
        });

        assert_eq!(arg_after(&args, "-hls_segment_type"), Some("fmp4"));
        assert_eq!(
            arg_after(&args, "-hls_fmp4_init_filename"),
            Some("init.mp4")
        );
        assert_eq!(arg_after(&args, "-tag:v"), Some("hvc1"));
        // No DoVi range type → dovi_rpu must NOT be injected (would crash on non-HEVC/AV1)
        assert!(
            !args
                .windows(2)
                .any(|w| w[0] == "-bsf:v" && w[1].contains("dovi_rpu"))
        );
        // Segments use .m4s extension
        assert!(
            args.iter()
                .any(|a| a.contains("segment_") && a.ends_with(".m4s"))
        );
    }

    #[test]
    fn hls_hevc_dovi_copy_strips_rpu() {
        let dir = PathBuf::from("/tmp/test_hevc_dovi");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "copy".into(),
            source_video_codec: Some("hevc".into()),
            source_video_range_type: Some(VideoRangeType::DoviWithHdr10),
            ..default_hls(dir)
        });
        assert_eq!(arg_after(&args, "-tag:v"), Some("hvc1"));
        assert!(
            args.windows(2)
                .any(|w| w[0] == "-bsf:v" && w[1].contains("dovi_rpu")),
            "dovi_rpu bsf must be present for DoVi HEVC copy"
        );
    }

    #[test]
    fn hls_aac_copy_adds_adtstoasc() {
        let dir = PathBuf::from("/tmp/test_aac_copy");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            audio_codec: "copy".into(),
            source_audio_codec: Some("aac".into()),
            ..default_hls(dir)
        });
        assert!(
            args.windows(2)
                .any(|w| w[0] == "-bsf:a" && w[1] == "aac_adtstoasc"),
            "aac_adtstoasc bsf must be present when copying AAC audio"
        );
    }

    #[test]
    fn hls_aac_transcode_no_adtstoasc() {
        let dir = PathBuf::from("/tmp/test_aac_transcode");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            audio_codec: "aac".into(),
            source_audio_codec: Some("aac".into()),
            ..default_hls(dir)
        });
        assert!(
            !args
                .windows(2)
                .any(|w| w[0] == "-bsf:a"),
            "aac_adtstoasc must NOT be added when re-encoding audio"
        );
    }

    #[test]
    fn hls_non_aac_copy_no_adtstoasc() {
        let dir = PathBuf::from("/tmp/test_ac3_copy");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            audio_codec: "copy".into(),
            source_audio_codec: Some("ac3".into()),
            ..default_hls(dir)
        });
        assert!(
            !args
                .windows(2)
                .any(|w| w[0] == "-bsf:a"),
            "aac_adtstoasc must NOT be added for non-AAC audio"
        );
    }

    #[test]
    fn hls_hevc_copy_hvc1_tag_alias() {
        // "hvc1" codec string should also trigger fMP4 path
        let dir = PathBuf::from("/tmp/test_hvc1");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "copy".into(),
            source_video_codec: Some("hvc1".into()),
            ..default_hls(dir)
        });
        assert_eq!(arg_after(&args, "-hls_segment_type"), Some("fmp4"));
        assert_eq!(arg_after(&args, "-tag:v"), Some("hvc1"));
    }

    #[test]
    fn hls_libx264_transcode_flags() {
        let dir = PathBuf::from("/tmp/test_x264");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            ..default_hls(dir)
        });

        assert_eq!(arg_after(&args, "-c:v"), Some("libx264"));
        assert_eq!(arg_after(&args, "-crf"), Some("23"));
        assert_eq!(arg_after(&args, "-preset"), Some("ultrafast"));
        assert_eq!(arg_after(&args, "-profile:v"), Some("high"));
        assert_eq!(arg_after(&args, "-tune"), Some("zerolatency"));
        assert_eq!(arg_after(&args, "-pix_fmt"), Some("yuv420p"));
    }

    #[test]
    fn hls_libx264_custom_preset_and_bitrate() {
        let dir = PathBuf::from("/tmp/test_x264_br");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            encoding_preset: Some(EncodingPreset::Veryfast),
            video_bitrate: Some(4_000_000),
            ..default_hls(dir)
        });

        assert_eq!(arg_after(&args, "-preset"), Some("veryfast"));
        assert_eq!(arg_after(&args, "-maxrate"), Some("4000000"));
        assert_eq!(arg_after(&args, "-bufsize"), Some("8000000"));
    }

    #[test]
    fn hls_seek_offset_placed_before_input() {
        let dir = PathBuf::from("/tmp/test_seek");
        let ticks: i64 = 30i64
            .to_ticks(TickUnit::Seconds)
            .unwrap();
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            start_time_ticks: Some(ticks),
            ..default_hls(dir)
        });

        let ss_pos = args
            .iter()
            .position(|a| a == "-ss")
            .expect("-ss missing");
        let i_pos = args
            .iter()
            .position(|a| a == "-i")
            .expect("-i missing");
        assert!(ss_pos < i_pos, "-ss must come before -i");
        assert_eq!(args[ss_pos + 1], "30.000000");

        // Source time and HLS sequence time are intentionally independent.
        // The player maps this fresh local-zero stream back onto item time.
        assert_eq!(arg_after(&args, "-start_number"), Some("0"));
    }

    #[test]
    fn hls_no_seek_start_number_zero() {
        let dir = PathBuf::from("/tmp/test_noseek");
        let args = build_hls_args(&default_hls(dir));
        assert_eq!(arg_after(&args, "-start_number"), Some("0"));
        assert!(!args_contains(&args, "-ss"));
    }

    fn hevc_session(video_codec: &str, tag: Option<&str>) -> TranscodeSession {
        TranscodeSession {
            id: "play-session".into(),
            user_id: Uuid::nil(),
            item_id: Uuid::nil(),
            media_source_id: Uuid::nil(),
            output_dir: PathBuf::from("/tmp/test_master"),
            input_url: "http://example.invalid/video".into(),
            state: TranscodeState::Running,
            state_tx: Arc::new(tokio::sync::watch::channel(TranscodeState::Running).0),
            created_at: std::time::Instant::now(),
            video_codec: video_codec.into(),
            audio_codec: "aac".into(),
            audio_stream_index: None,
            audio_channels: None,
            source_audio_index: None,
            hevc_in_ts: false,
            input_is_hls: false,
            subtitle_stream_index: None,
            burn_subtitle: false,
            segment_length: 6,
            transcode_reasons: TranscodeReasons::default(),
            kill_tx: None,
            wait_done: Arc::new(tokio::sync::Notify::new()),
            stopped: false,
            last_segment_index: Arc::new(AtomicU32::new(0)),
            start_time_secs: 0,
            playback_offset_secs: Arc::new(AtomicU32::new(0)),
            runtime_ticks: 120i64
                .to_ticks(TickUnit::Seconds)
                .unwrap(),
            is_live: false,
            source_video_codec: Some("hevc".into()),
            source_audio_codec: Some("aac".into()),
            hevc_copy_tag: tag.map(str::to_string),
            source_video_profile: Some("Main 10".into()),
            source_video_level: Some(120.0),
            source_video_range_type: None,
            source_video_width: None,
            source_video_height: None,
            source_frame_rate: None,
            video_bitrate: None,
            hardware_acceleration_type: None,
        }
    }

    #[test]
    fn hls_hevc_copy_uses_the_tag_the_client_asked_for() {
        let args = build_hls_args(&TranscodeParams {
            video_codec: "copy".into(),
            source_video_codec: Some("hevc".into()),
            hevc_copy_tag: Some("hev1".into()),
            ..default_hls(PathBuf::from("/tmp/test_hev1"))
        });
        assert_eq!(arg_after(&args, "-tag:v"), Some("hev1"));
    }

    #[test]
    fn hls_hevc_copy_defaults_to_hvc1_when_client_said_nothing() {
        // Unknown -> today's behaviour, so nothing that plays now regresses.
        for tag in [None, Some("hvc1")] {
            let args = build_hls_args(&TranscodeParams {
                video_codec: "copy".into(),
                source_video_codec: Some("hevc".into()),
                hevc_copy_tag: tag.map(str::to_string),
                ..default_hls(PathBuf::from("/tmp/test_hvc1_default"))
            });
            assert_eq!(arg_after(&args, "-tag:v"), Some("hvc1"), "tag={tag:?}");
        }
    }

    #[test]
    fn progressive_hevc_copy_uses_the_tag_the_client_asked_for() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            source_video_codec: Some("hevc".into()),
            hevc_copy_tag: Some("hev1".into()),
            ..default_progressive()
        });
        assert_eq!(arg_after(&args, "-tag:v"), Some("hev1"));
    }

    #[test]
    fn master_playlist_codecs_matches_the_sample_entry_written_on_copy() {
        // CODECS has to name the fourcc build_hls_args wrote, or Safari
        // validates the manifest against the segments and refuses.
        let playlist = generate_master_playlist(&hevc_session("copy", Some("hev1")));
        assert!(
            playlist.contains("hev1.2.4.L120.B0"),
            "expected hev1 CODECS: {playlist}"
        );
        assert!(!playlist.contains("hvc1."), "playlist: {playlist}");
    }

    #[test]
    fn master_playlist_codecs_stays_hvc1_when_client_said_nothing() {
        for tag in [None, Some("hvc1")] {
            let playlist = generate_master_playlist(&hevc_session("copy", tag));
            assert!(
                playlist.contains("hvc1.2.4.L120.B0"),
                "expected hvc1 CODECS for {tag:?}: {playlist}"
            );
        }
    }

    #[test]
    fn hls_audio_copy_follows_the_segment_container() {
        // (source video, source audio, expected -c:a, expected fMP4)
        let cases = [
            ("hevc", "flac", "copy", true),
            ("HEVC", "flac", "copy", true),
            ("H.265", "flac", "copy", true),
            ("hevc", "truehd", "aac", true),
            ("hevc", "pcm_s16le", "aac", true),
            ("h264", "flac", "aac", false),
            ("h264", "truehd", "aac", false),
            ("h264", "ac3", "copy", false),
        ];
        for (video, audio, expected_audio, fmp4) in cases {
            let args = build_hls_args(&TranscodeParams {
                video_codec: "copy".into(),
                audio_codec: "copy".into(),
                source_video_codec: Some(video.into()),
                source_audio_codec: Some(audio.into()),
                ..default_hls(PathBuf::from("/tmp/test_audio_copy"))
            });
            assert_eq!(
                arg_after(&args, "-c:a"),
                Some(expected_audio),
                "{video} + {audio}"
            );
            assert_eq!(
                arg_after(&args, "-hls_segment_type") == Some("fmp4"),
                fmp4,
                "{video} + {audio}"
            );

            let mut session = hevc_session("copy", None);
            session.source_video_codec = Some(video.into());
            session.audio_codec = "copy".into();
            session.source_audio_codec = Some(audio.into());
            assert_eq!(session.use_fmp4(), fmp4, "{video} + {audio}");
        }
    }

    #[test]
    fn progressive_format_promotes_copied_mp4_to_matroska() {
        assert_eq!(
            ProgressiveFormat::for_request("mp4", true),
            ProgressiveFormat::Matroska
        );
        assert_eq!(
            ProgressiveFormat::for_request("mp4", false),
            ProgressiveFormat::Mp4
        );
        assert_eq!(
            ProgressiveFormat::for_request("ts", true),
            ProgressiveFormat::Mpegts
        );
    }

    #[test]
    fn progressive_audio_copy_follows_the_container() {
        use ProgressiveFormat::*;
        // (container, source audio, can copy)
        let cases = [
            (Matroska, "flac", true),
            (Matroska, "truehd", true),
            (Mp4, "flac", true),
            (Mp4, "truehd", false),
            (Mpegts, "flac", false),
            (Mpegts, "ac3", true),
            (Webm, "opus", true),
            (Webm, "aac", false),
            (Webm, "flac", false),
        ];
        for (format, audio, expected) in cases {
            assert_eq!(
                format.can_copy_audio(Some(audio)),
                expected,
                "{format:?} + {audio}"
            );
        }
        assert_eq!(Webm.fallback_audio_codec(), "opus");
        assert_eq!(Mpegts.fallback_audio_codec(), "aac");
    }

    #[test]
    fn master_playlist_names_copied_flac_and_transcoded_truehd() {
        let mut session = hevc_session("copy", None);
        session.audio_codec = "copy".into();
        session.source_audio_codec = Some("flac".into());
        let playlist = generate_master_playlist(&session);
        assert!(playlist.contains(",fLaC\""), "playlist: {playlist}");

        session.source_audio_codec = Some("truehd".into());
        let playlist = generate_master_playlist(&session);
        assert!(playlist.contains(",mp4a.40.2\""), "playlist: {playlist}");
    }

    #[test]
    fn master_playlist_for_a_track_advertises_audio_only() {
        let mut session = hevc_session("copy", None);
        session.source_video_codec = None;
        session.source_video_width = None;
        session.source_video_height = None;
        session.source_frame_rate = None;
        session.audio_codec = "aac".into();
        session.source_audio_codec = Some("opus".into());
        let playlist = generate_master_playlist(&session);
        assert!(
            playlist.contains("CODECS=\"mp4a.40.2\""),
            "playlist: {playlist}"
        );
        for video_attr in ["avc1", "hvc1", "RESOLUTION", "FRAME-RATE", "VIDEO-RANGE"] {
            assert!(!playlist.contains(video_attr), "playlist: {playlist}");
        }
    }

    #[test]
    fn master_playlist_codecs_stays_hvc1_when_encoding_hevc() {
        // The encode path emits MPEG-TS, which has no sample entry at all, so
        // the source-side tag must not leak into CODECS.
        let playlist = generate_master_playlist(&hevc_session("hevc", Some("hev1")));
        assert!(
            playlist.contains("hvc1.2.4.L120.B0"),
            "expected hvc1 CODECS: {playlist}"
        );
        assert!(!playlist.contains("hev1."), "playlist: {playlist}");
    }

    #[test]
    fn short_first_segment_shapes_args_per_video_path() {
        // Encoded video: hls_time drops to the first-segment length and
        // keyframes are forced at first + n*segment_length, so only the
        // opener is short.
        let dir = PathBuf::from("/tmp/test_firstseg_enc");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            first_segment_length_secs: Some(2),
            ..default_hls(dir)
        });
        assert_eq!(arg_after(&args, "-hls_time"), Some("2"));
        assert_eq!(
            arg_after(&args, "-force_key_frames"),
            Some("expr:gte(t,2+n_forced*6)")
        );
        // Copied video keeps the source GOP: forced keyframes are impossible,
        // so the whole stream runs at the short cadence.
        let dir = PathBuf::from("/tmp/test_firstseg_copy");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "copy".into(),
            first_segment_length_secs: Some(2),
            ..default_hls(dir)
        });
        assert_eq!(arg_after(&args, "-hls_time"), Some("2"));
        assert_eq!(arg_after(&args, "-force_key_frames"), None);
        // Disabled: uniform segments, unchanged behaviour.
        let dir = PathBuf::from("/tmp/test_firstseg_off");
        let args = build_hls_args(&default_hls(dir));
        assert_eq!(arg_after(&args, "-hls_time"), Some("6"));
    }

    #[test]
    fn cumulative_ticks_sum_playlist_durations() {
        let playlist = "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-MEDIA-SEQUENCE:0\n\
            #EXTINF:2.002,\nsegment_00000.ts\n#EXTINF:6.006,\nsegment_00001.ts\n\
            #EXTINF:6.006,\nsegment_00002.ts\n#EXTINF:4.500,\nsegment_00003.ts\n";
        // Non-uniform (short first segment): index*length would say 18s.
        assert_eq!(super::cumulative_segment_ticks(playlist, 3, 6), 140_140_000);
        assert_eq!(super::cumulative_segment_ticks(playlist, 1, 6), 20_020_000);
        // Beyond the listed segments, everything listed counts.
        assert_eq!(super::cumulative_segment_ticks(playlist, 9, 6), 185_140_000);
        // Empty/missing playlist falls back to the uniform estimate.
        assert_eq!(super::cumulative_segment_ticks("", 3, 6), 180_000_000);
    }

    #[test]
    fn input_failure_signatures_match_source_reads_only() {
        // The observed flaky-source failure.
        assert!(super::is_input_source_failure(
            "[in#0/matroska,webm @ 0x55de1330dbc0] Error during demuxing: Input/output error"
        ));
        assert!(super::is_input_source_failure(
            "Error opening input file https://example.invalid/x.mkv: Server returned 5xx"
        ));
        assert!(super::is_input_source_failure(
            "[tls @ 0x1] Connection reset by peer"
        ));
        // Output-side I/O (full disk) must not restart into a loop.
        assert!(!super::is_input_source_failure(
            "[out#0/mpegts @ 0x1] Error writing frame: Input/output error"
        ));
        // Encoder faults take the HW fallback path instead.
        assert!(!super::is_input_source_failure(
            "[h264_nvenc @ 0x1] OpenEncodeSessionEx failed: out of memory"
        ));
        // Client kills carry no input signature.
        assert!(!super::is_input_source_failure(""));
    }

    #[test]
    fn trusted_probe_data_reduces_ffmpeg_analysis_budget() {
        let dir = PathBuf::from("/tmp/test_trusted_probe");
        let trusted = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            trusted_probe_data: true,
            ..default_hls(dir.clone())
        });
        let conservative = build_hls_args(&default_hls(dir));

        // Trusted probe data reduces ffmpeg analysis to 200ms/200KB
        assert_eq!(arg_after(&trusted, "-analyzeduration"), Some("200000"));
        assert_eq!(arg_after(&trusted, "-probesize"), Some("200000"));
        // Without trusted probe data, use full 1s/1MB analysis
        assert_eq!(
            arg_after(&conservative, "-analyzeduration"),
            Some("1000000")
        );
        assert_eq!(arg_after(&conservative, "-probesize"), Some("1000000"));
    }

    #[test]
    fn hls_recovery_can_preserve_requested_local_sequence() {
        let dir = PathBuf::from("/tmp/test_recovery_sequence");
        let ticks: i64 = 132i64
            .to_ticks(TickUnit::Seconds)
            .unwrap();
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            start_time_ticks: Some(ticks),
            hls_start_number: 22,
            ..default_hls(dir)
        });

        assert_eq!(arg_after(&args, "-ss"), Some("132.000000"));
        assert_eq!(arg_after(&args, "-start_number"), Some("22"));
    }

    #[test]
    fn resumed_vod_playlist_advertises_start_offset_and_full_seek_map() {
        let session = TranscodeSession {
            audio_sample_rate: None,
            id: "play-session".into(),
            user_id: Uuid::nil(),
            item_id: Uuid::nil(),
            media_source_id: Uuid::nil(),
            output_dir: PathBuf::from("/tmp/test_playlist"),
            input_url: "http://example.invalid/video".into(),
            state: TranscodeState::Running,
            state_tx: Arc::new(tokio::sync::watch::channel(TranscodeState::Running).0),
            output_tx: Arc::new(tokio::sync::watch::channel(0).0),
            created_at: std::time::Instant::now(),
            video_codec: "copy".into(),
            audio_codec: "aac".into(),
            audio_stream_index: None,
            audio_channels: None,
            source_audio_index: None,
            hevc_in_ts: false,
            input_is_hls: false,
            subtitle_stream_index: None,
            burn_subtitle: false,
            segment_length: 6,
            transcode_reasons: TranscodeReasons::default(),
            kill_tx: None,
            wait_done: Arc::new(tokio::sync::Notify::new()),
            stopped: false,
            last_segment_index: Arc::new(AtomicU32::new(0)),
            start_time_secs: 30,
            requested_start_ticks: 300_000_000,
            actual_start_ticks: None,
            stopped: false,
            fallback_urls: vec![],
            playback_offset_secs: Arc::new(AtomicU32::new(0)),
            prewarm: Arc::new(AtomicBool::new(false)),
            runtime_ticks: 120i64
                .to_ticks(TickUnit::Seconds)
                .unwrap(),
            runtime_is_probed: true,
            is_live: false,
            source_video_codec: Some("h264".into()),
            source_audio_codec: Some("aac".into()),
            hevc_copy_tag: None,
            source_video_profile: None,
            source_video_level: None,
            source_video_range_type: None,
            source_video_width: None,
            source_video_height: None,
            source_frame_rate: None,
            video_bitrate: None,
            hardware_acceleration_type: None,
        };

        let playlist = generate_variant_playlist(&session, "");

        assert!(playlist.contains("#EXT-X-START:TIME-OFFSET=30.000000,PRECISE=YES"));
        assert!(playlist.contains("segment_00000.ts?PlaySessionId=play-session&runtimeTicks=0&actualSegmentLengthTicks=60000000"));
        assert!(playlist.contains("segment_00005.ts?PlaySessionId=play-session&runtimeTicks=300000000&actualSegmentLengthTicks=60000000"));
    }

    #[test]
    fn hls_scale_filter_both_dimensions() {
        let dir = PathBuf::from("/tmp/test_scale");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            max_width: Some(1920),
            max_height: Some(1080),
            ..default_hls(dir)
        });

        let vf = arg_after(&args, "-vf").expect("-vf missing");
        assert!(vf.contains("min(1920,iw)"), "vf: {vf}");
        assert!(vf.contains("min(1080,ih)"), "vf: {vf}");
        assert!(
            vf.contains("force_original_aspect_ratio=decrease"),
            "vf: {vf}"
        );
    }

    #[test]
    fn hls_scale_filter_width_only() {
        let dir = PathBuf::from("/tmp/test_scale_w");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            max_width: Some(1280),
            ..default_hls(dir)
        });
        let vf = arg_after(&args, "-vf").expect("-vf missing");
        assert!(vf.contains("min(1280,iw)"), "vf: {vf}");
        assert!(vf.contains(":-2"), "vf: {vf}");
    }

    #[test]
    fn hls_video_filter_keeps_selected_audio_track() {
        let args = build_hls_args(&TranscodeParams {
            video_codec: "libx264".into(),
            max_width: Some(1280),
            audio_stream_index: Some(1),
            ..default_hls(PathBuf::from("/tmp/test_vf_audio"))
        });

        assert!(args_contains(&args, "-vf"));
        assert_eq!(mapped_streams(&args), ["0:v:0", "0:1"]);
    }

    #[test]
    fn hls_audio_bitrate_and_channels() {
        let dir = PathBuf::from("/tmp/test_audio");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            audio_bitrate: Some(192_000),
            audio_channels: Some(2),
            ..default_hls(dir)
        });

        assert_eq!(arg_after(&args, "-b:a"), Some("192000"));
        assert_eq!(arg_after(&args, "-ac"), Some("2"));
    }

    #[test]
    fn hls_audio_copy_no_bitrate_flags() {
        let dir = PathBuf::from("/tmp/test_acopy");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            audio_codec: "copy".into(),
            ..default_hls(dir)
        });
        assert_eq!(arg_after(&args, "-c:a"), Some("copy"));
        assert!(
            !args_contains(&args, "-b:a"),
            "must not set -b:a when copying audio"
        );
        assert!(
            !args_contains(&args, "-ac"),
            "must not set -ac when copying audio"
        );
    }

    #[test]
    fn hls_subtitle_burn_uses_selected_encoder_and_filter_complex() {
        let dir = PathBuf::from("/tmp/test_sub");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "copy".into(),
            burn_subtitle: true,
            subtitle_stream_index: Some(2),
            ..default_hls(dir)
        });

        assert_eq!(arg_after(&args, "-c:v"), Some("libx264"));
        // filter_complex with overlay
        let fc = arg_after(&args, "-filter_complex").expect("-filter_complex missing");
        assert!(fc.contains("overlay"), "filter_complex: {fc}");
        assert!(
            fc.contains("[0:2]"),
            "filter_complex should reference sub stream: {fc}"
        );
        // map [v] output label
        assert!(
            args.windows(2)
                .any(|w| w[0] == "-map" && w[1] == "[v]")
        );
    }

    #[test]
    fn hls_subtitle_burn_cannot_override_video_copy() {
        let args = build_hls_args(&TranscodeParams {
            video_codec: "copy".into(),
            burn_subtitle: true,
            subtitle_stream_index: Some(2),
            ..default_hls(PathBuf::from("/tmp/test_sub_copy"))
        });

        assert_eq!(arg_after(&args, "-c:v"), Some("copy"));
        assert!(!args_contains(&args, "-filter_complex"));
    }

    #[test]
    fn hls_subtitle_burn_with_scale_in_filter_complex() {
        let dir = PathBuf::from("/tmp/test_sub_scale");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            burn_subtitle: true,
            subtitle_stream_index: Some(3),
            max_width: Some(1280),
            max_height: Some(720),
            ..default_hls(dir)
        });

        let fc = arg_after(&args, "-filter_complex").expect("-filter_complex missing");
        assert!(
            fc.contains("scale=1280:720:fast_bilinear"),
            "sub scale: {fc}"
        );
        assert!(fc.contains("min(1280,iw)"), "video scale: {fc}");
        assert!(fc.contains("overlay"), "overlay: {fc}");
    }

    /// Exactly one 8-bit output constraint, after the input and before the muxer.
    fn assert_h264_nvenc_yuv420p(args: &[String]) {
        assert_eq!(arg_after(args, "-c:v"), Some("h264_nvenc"));
        assert_eq!(
            args.iter()
                .filter(|a| *a == "-pix_fmt")
                .count(),
            1,
            "expected exactly one -pix_fmt: {args:?}"
        );
        assert_eq!(arg_after(args, "-pix_fmt"), Some("yuv420p"));
        let i_pos = args
            .iter()
            .position(|a| a == "-i")
            .expect("-i missing");
        let pix_pos = args
            .iter()
            .position(|a| a == "-pix_fmt")
            .expect("-pix_fmt missing");
        let out_pos = args
            .iter()
            .position(|a| a == "-f")
            .expect("-f missing");
        assert!(
            i_pos + 1 < pix_pos && pix_pos < out_pos,
            "-pix_fmt must follow the input and precede the output: {args:?}"
        );
    }

    #[test]
    fn hls_nvenc_hardware_accel() {
        let dir = PathBuf::from("/tmp/test_nvenc");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            hardware_acceleration_type: HardwareAccelerationType::Nvenc,
            source_frame_rate: Some(23.976_025),
            ..default_hls(dir)
        });

        assert_eq!(arg_after(&args, "-hwaccel"), Some("cuda"));
        assert_eq!(arg_after(&args, "-hwaccel_output_format"), Some("cuda"));
        assert!(
            arg_after(&args, "-vf")
                .is_some_and(|filter| filter == "scale_cuda=format=yuv420p"),
            "NVDEC frames must remain on the GPU through format conversion"
        );
        assert_eq!(arg_after(&args, "-c:v"), Some("h264_nvenc"));
        // CUDA filters own the 8-bit surface conversion. A separate output
        // pixel-format request inserts an incompatible software auto_scale.
        assert_eq!(
            arg_after(&args, "-pix_fmt"),
            None,
            "NVENC must consume the CUDA filter's hardware surface directly"
        );
        assert_eq!(arg_after(&args, "-profile:v"), Some("high"));
        assert_eq!(arg_after(&args, "-preset"), Some("p1"));
        assert_eq!(arg_after(&args, "-g"), Some("144"));
        assert_eq!(arg_after(&args, "-keyint_min"), Some("144"));
        assert_eq!(arg_after(&args, "-forced-idr"), Some("1"));
        assert_eq!(
            arg_after(&args, "-force_key_frames"),
            Some("expr:gte(t,n_forced*6)")
        );
        assert!(
            !args
                .iter()
                .any(|arg| arg == "-copyts"),
            "transcoded HLS must start on a fresh output timeline"
        );
    }

    #[test]
    fn hls_nvenc_uses_safe_gop_when_remote_frame_rate_is_missing_or_invalid() {
        for frame_rate in [None, Some(0.0), Some(f32::NAN), Some(241.0)] {
            let args = build_hls_args(&TranscodeParams {
                audio_sample_rate: None,
                video_codec: "libx264".into(),
                hardware_acceleration_type: HardwareAccelerationType::Nvenc,
                source_frame_rate: frame_rate,
                ..default_hls(PathBuf::from("/tmp/test_nvenc_fallback_gop"))
            });

            assert_eq!(arg_after(&args, "-g"), Some("180"));
            assert_eq!(arg_after(&args, "-keyint_min"), Some("180"));
            assert_eq!(arg_after(&args, "-forced-idr"), Some("1"));
        }
    }

    #[test]
    fn hls_non_nvenc_paths_do_not_receive_nvenc_only_gop_flags() {
        for video_codec in ["copy", "libx264"] {
            let args = build_hls_args(&TranscodeParams {
                audio_sample_rate: None,
                video_codec: video_codec.into(),
                source_frame_rate: Some(60.0),
                ..default_hls(PathBuf::from("/tmp/test_non_nvenc_gop"))
            });

            assert_eq!(arg_after(&args, "-g"), None);
            assert_eq!(arg_after(&args, "-keyint_min"), None);
            assert_eq!(arg_after(&args, "-forced-idr"), None);
        }
    }

    #[test]
    fn hls_nvenc_hdr_uses_gpu_native_tonemap() {
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            hardware_acceleration_type: HardwareAccelerationType::Nvenc,
            source_video_range_type: Some(VideoRangeType::Hdr10),
            ..default_hls(PathBuf::from("/tmp/test_nvenc_hdr"))
        });

        assert_eq!(
            arg_after(&args, "-vf"),
            Some("tonemap_cuda=format=yuv420p,scale_cuda=format=yuv420p")
        );
    }

    #[test]
    fn hls_resumed_transcode_uses_accurate_seek() {
        let dir = PathBuf::from("/tmp/test_resumed_transcode_seek");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            start_time_ticks: Some(10_340_000_000),
            ..default_hls(dir)
        });

        assert!(
            !args
                .iter()
                .any(|arg| arg == "-noaccurate_seek")
        );
        assert!(
            !args
                .iter()
                .any(|arg| arg == "-copyts")
        );
        assert_eq!(
            arg_after(&args, "-force_key_frames"),
            Some("expr:gte(t,n_forced*6)")
        );
    }

    #[test]
    fn hls_transcode_forces_segment_keyframes_but_stream_copy_does_not() {
        let encoded = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            segment_length: 4,
            ..default_hls(PathBuf::from("/tmp/test_encoded_keyframes"))
        });
        let copied = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "copy".into(),
            segment_length: 4,
            ..default_hls(PathBuf::from("/tmp/test_copied_keyframes"))
        });

        assert_eq!(
            arg_after(&encoded, "-force_key_frames"),
            Some("expr:gte(t,n_forced*4)")
        );
        assert_eq!(arg_after(&copied, "-force_key_frames"), None);
    }

    #[test]
    fn hls_stream_copy_retains_source_timestamps() {
        let dir = PathBuf::from("/tmp/test_stream_copy_timestamps");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "copy".into(),
            ..default_hls(dir)
        });

        assert!(
            args.iter()
                .any(|arg| arg == "-copyts"),
            "stream-copy HLS must retain source timestamps"
        );
    }

    #[test]
    fn hls_resumed_stream_copy_starts_a_fresh_output_timeline() {
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "copy".into(),
            start_time_ticks: Some(10_340_000_000),
            ..default_hls(PathBuf::from("/tmp/test_resumed_copy_timestamps"))
        });

        assert!(
            args.windows(2)
                .any(|pair| pair[0] == "-ss" && pair[1] == "1034.000000")
        );
        assert!(
            !args
                .iter()
                .any(|arg| arg == "-copyts"),
            "resumed stream-copy HLS must reset its output timeline"
        );
    }

    #[test]
    fn hls_vaapi_hardware_accel() {
        let dir = PathBuf::from("/tmp/test_vaapi");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            hardware_acceleration_type: HardwareAccelerationType::Vaapi,
            vaapi_device: "/dev/dri/renderD128".into(),
            vaapi_driver: "iHD".into(),
            ..default_hls(dir)
        });

        // init_hw_device with driver= instead of legacy -vaapi_device
        assert!(
            args.windows(2)
                .any(|w| w[0] == "-init_hw_device"
                    && w[1].contains("vaapi=va:")
                    && w[1].contains("/dev/dri/renderD128")
                    && w[1].contains("driver=iHD")),
            "expected init_hw_device vaapi with iHD driver, got: {args:?}"
        );
        assert!(
            args.windows(2)
                .any(|w| w[0] == "-filter_hw_device" && w[1] == "va"),
            "expected -filter_hw_device va"
        );
        // legacy -vaapi_device must NOT appear
        assert!(
            !args
                .windows(2)
                .any(|w| w[0] == "-vaapi_device")
        );
        // Encoder remapped
        assert_eq!(arg_after(&args, "-c:v"), Some("h264_vaapi"));
    }

    #[test]
    fn hls_vaapi_vpp_tonemap_with_subtitle_falls_back_to_sw_tonemap() {
        // VAAPI has no GPU-resident overlay filter (unlike QSV's overlay_qsv):
        // the CPU `overlay` filter that composites the subtitle outputs plain
        // yuv420p frames, which tonemap_vaapi can't consume (issue #378).
        // Burning a subtitle in on VAAPI must still fall back to software
        // tone mapping instead of silently clamping HDR to SDR metadata with
        // no actual tone map.
        let dir = PathBuf::from("/tmp/test_vaapi_vpp_sub");
        let args = build_hls_args(&TranscodeParams {
            video_codec: "libx264".into(),
            accelerator: Box::new(hw_accel::Vaapi {
                device: "/dev/dri/renderD128".into(),
                driver: "iHD".into(),
                opencl: false,
            }),
            source_video_range_type: Some(VideoRangeType::Hdr10),
            enable_vpp_tonemapping: true,
            tonemapping_algorithm: "hable".into(),
            burn_subtitle: true,
            subtitle_stream_index: Some(2),
            ..default_hls(dir)
        });

        let fc = arg_after(&args, "-filter_complex").expect("-filter_complex missing");
        assert!(
            fc.contains("tonemapx"),
            "must fall back to SW tonemapx when VPP+subtitle on VAAPI: {fc}"
        );
        assert!(
            !fc.contains("tonemap_vaapi"),
            "tonemap_vaapi is incompatible with the CPU overlay's yuv420p output: {fc}"
        );
        assert!(
            fc.contains("overlay"),
            "must still burn the subtitle in: {fc}"
        );
    }

    /// `HdrTreatment::for_source` only routes *tone-mapping* treatments away
    /// from GPU residency for a CPU-overlay burn-in (`SwTonemap`) — an SDR
    /// source burning a subtitle in gets plain `Sdr` treatment, which has
    /// nothing to do with tone mapping. Regression test: `Vaapi::input_args`
    /// requesting real hardware decode must not leak into this path, since
    /// the CPU `overlay` filter that composites the subtitle reads `0:v:0`
    /// directly with no `hwdownload` and cannot consume VAAPI-resident frames.
    #[test]
    fn hls_vaapi_sdr_subtitle_burn_stays_on_cpu() {
        let dir = PathBuf::from("/tmp/test_vaapi_sdr_sub");
        let args = build_hls_args(&TranscodeParams {
            video_codec: "libx264".into(),
            accelerator: Box::new(vaapi()),
            source_video_range_type: Some(VideoRangeType::Sdr),
            burn_subtitle: true,
            subtitle_stream_index: Some(2),
            ..default_hls(dir)
        });

        assert_vaapi_sw_decode(&args);
        let fc = arg_after(&args, "-filter_complex").expect("-filter_complex missing");
        assert!(
            fc.contains("]overlay="),
            "CPU overlay compositing the subtitle: {fc}"
        );
    }

    /// Same bug, HDR variant: no tone-mapping toggle enabled means `Clamp`
    /// treatment, which — like `Sdr` — is not `SwTonemap` and so was still
    /// requesting VAAPI-resident hardware decode feeding the CPU overlay.
    #[test]
    fn hls_vaapi_hdr_clamp_subtitle_burn_stays_on_cpu() {
        let dir = PathBuf::from("/tmp/test_vaapi_clamp_sub");
        let args = build_hls_args(&TranscodeParams {
            video_codec: "libx264".into(),
            accelerator: Box::new(vaapi()),
            source_video_range_type: Some(VideoRangeType::Hdr10),
            burn_subtitle: true,
            subtitle_stream_index: Some(2),
            ..default_hls(dir)
        });

        assert_vaapi_sw_decode(&args);
        let fc = arg_after(&args, "-filter_complex").expect("-filter_complex missing");
        assert!(
            fc.contains("]overlay="),
            "CPU overlay compositing the subtitle: {fc}"
        );
    }

    #[test]
    fn hls_codec_list_defaults_to_h264() {
        let dir = PathBuf::from("/tmp/test_codec_list");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "av1,hevc,vp9,h264".into(),
            ..default_hls(dir)
        });
        assert_eq!(arg_after(&args, "-c:v"), Some("libx264"));
    }

    #[test]
    fn hls_vaapi_no_driver_omits_driver_option() {
        let dir = PathBuf::from("/tmp/test_vaapi_amd");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            hardware_acceleration_type: HardwareAccelerationType::Vaapi,
            vaapi_device: "/dev/dri/renderD128".into(),
            vaapi_driver: String::new(), // AMD / unknown: no driver=
            ..default_hls(dir)
        });

        let init_dev = args
            .windows(2)
            .find(|w| w[0] == "-init_hw_device")
            .expect("init_hw_device missing");
        assert!(
            !init_dev[1].contains("driver="),
            "unexpected driver= in {}",
            init_dev[1]
        );
        assert!(init_dev[1].contains("vaapi=va:"));
    }

    #[test]
    fn hls_qsv_hardware_accel() {
        let dir = PathBuf::from("/tmp/test_qsv");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            video_codec: "libx264".into(),
            hardware_acceleration_type: HardwareAccelerationType::Qsv,
            vaapi_device: "/dev/dri/renderD128".into(),
            vaapi_driver: "iHD".into(),
            ..default_hls(dir)
        });

        // VAAPI device init with iHD driver
        assert!(
            args.windows(2)
                .any(|w| w[0] == "-init_hw_device"
                    && w[1].starts_with("vaapi=va:")
                    && w[1].contains("driver=iHD")),
            "expected VAAPI init with iHD: {args:?}"
        );
        // QSV device derived from VAAPI
        assert!(
            args.windows(2)
                .any(|w| w[0] == "-init_hw_device" && w[1] == "qsv=qs@va"),
            "expected qsv=qs@va init"
        );
        // filter_hw_device points at QSV
        assert!(
            args.windows(2)
                .any(|w| w[0] == "-filter_hw_device" && w[1] == "qs"),
            "expected -filter_hw_device qs"
        );
        // VAAPI hwaccel (not qsv) for decode
        assert!(
            args.windows(2)
                .any(|w| w[0] == "-hwaccel" && w[1] == "vaapi"),
            "expected -hwaccel vaapi"
        );
        assert!(
            args.windows(2)
                .any(|w| w[0] == "-hwaccel_output_format" && w[1] == "vaapi"),
            "expected -hwaccel_output_format vaapi"
        );
        // Encoder remapped to QSV
        assert_eq!(arg_after(&args, "-c:v"), Some("h264_qsv"));
        // scale_vaapi in -vf
        let vf = arg_after(&args, "-vf").expect("-vf missing for QSV");
        assert!(
            vf.contains("scale_vaapi"),
            "expected scale_vaapi in vf: {vf}"
        );
        assert!(
            vf.contains("hwmap=derive_device=qsv"),
            "expected hwmap in vf: {vf}"
        );
        assert!(vf.contains("format=qsv"), "expected format=qsv in vf: {vf}");
        assert!(!args_contains(&args, "-pix_fmt"));
    }

    // ── progressive tests ────────────────────────────────────────────────────

    #[test]
    fn progressive_basic_copy() {
        let args = build_progressive_args(&default_progressive());

        assert_eq!(arg_after(&args, "-c:v"), Some("copy"));
        assert_eq!(arg_after(&args, "-c:a"), Some("aac"));
        // Copy into mp4 is promoted to matroska to avoid bsf issues
        assert_eq!(arg_after(&args, "-f"), Some("matroska"));
        assert!(args.last() == Some(&"pipe:1".to_string()));
    }

    #[test]
    fn progressive_mp4_transcode_uses_mp4_format() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            video_codec: "libx264".into(),
            container: "mp4".into(),
            ..default_progressive()
        });
        assert_eq!(arg_after(&args, "-f"), Some("mp4"));
        assert!(args_contains(&args, "-movflags"));
    }

    #[test]
    fn progressive_ts_container() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            container: "ts".into(),
            ..default_progressive()
        });
        assert_eq!(arg_after(&args, "-f"), Some("mpegts"));
    }

    #[test]
    fn progressive_seek_before_input() {
        let ticks: i64 = 60i64
            .to_ticks(TickUnit::Seconds)
            .unwrap();
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            start_time_ticks: Some(ticks),
            ..default_progressive()
        });
        let ss_pos = args
            .iter()
            .position(|a| a == "-ss")
            .expect("-ss missing");
        let i_pos = args
            .iter()
            .position(|a| a == "-i")
            .expect("-i missing");
        assert!(ss_pos < i_pos);
        assert_eq!(args[ss_pos + 1], "60.000000");
    }

    #[test]
    fn progressive_hevc_copy_adds_hvc1_tag() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            source_video_codec: Some("hevc".into()),
            ..default_progressive()
        });
        assert_eq!(arg_after(&args, "-tag:v"), Some("hvc1"));
    }

    #[test]
    fn progressive_nvenc_remaps_encoder() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            video_codec: "libx264".into(),
            container: "mp4".into(),
            hardware_acceleration_type: HardwareAccelerationType::Nvenc,
            ..default_progressive()
        });
        assert_h264_nvenc_yuv420p(&args);
        assert!(!args_contains(&args, "-vf"));
        assert!(!args_contains(&args, "-filter_complex"));
    }

    #[test]
    fn progressive_nvenc_hdr10_without_tonemap_pins_yuv420p() {
        for bitrate in [None, Some(5_000_000)] {
            let args = build_progressive_args(&ProgressiveTranscodeParams {
                video_codec: "libx264".into(),
                container: "mp4".into(),
                accelerator: Box::new(hw_accel::Nvenc),
                source_video_range_type: Some(VideoRangeType::Hdr10),
                enable_tonemapping: false,
                video_bitrate: bitrate,
                ..default_progressive()
            });
            assert_h264_nvenc_yuv420p(&args);
            assert_eq!(
                arg_after(&args, "-vf"),
                Some(
                    "setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709"
                )
            );
            let expected = bitrate.map(|rate| rate.to_string());
            assert_eq!(arg_after(&args, "-b:v"), expected.as_deref());
        }
    }

    #[test]
    fn progressive_nvenc_sw_tonemap_and_subtitle_burn_pin_yuv420p() {
        let tonemap = build_progressive_args(&ProgressiveTranscodeParams {
            video_codec: "libx264".into(),
            container: "mp4".into(),
            accelerator: Box::new(hw_accel::Nvenc),
            source_video_range_type: Some(VideoRangeType::Hdr10),
            enable_tonemapping: true,
            ..default_progressive()
        });
        assert_h264_nvenc_yuv420p(&tonemap);
        assert_eq!(
            arg_after(&tonemap, "-vf"),
            Some(
                "tonemapx=tonemap=hable:desat=0.0:peak=0.0:t=bt709:m=bt709:p=bt709:format=nv12"
            )
        );

        let burned = build_progressive_args(&ProgressiveTranscodeParams {
            video_codec: "libx264".into(),
            container: "mp4".into(),
            accelerator: Box::new(hw_accel::Nvenc),
            source_video_range_type: Some(VideoRangeType::Hdr10),
            enable_tonemapping: true,
            burn_subtitle: true,
            subtitle_stream_index: Some(2),
            ..default_progressive()
        });
        assert_h264_nvenc_yuv420p(&burned);
        let fc =
            arg_after(&burned, "-filter_complex").expect("-filter_complex missing");
        assert!(
            fc.contains(
                "tonemapx=tonemap=hable:desat=0.0:peak=0.0:t=bt709:m=bt709:p=bt709:format=yuv420p"
            ),
            "{fc}"
        );
        assert!(fc.contains("]overlay="), "{fc}");
    }

    #[test]
    fn progressive_nvenc_stream_copy_omits_pix_fmt() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            accelerator: Box::new(hw_accel::Nvenc),
            video_bitrate: Some(4_000_000),
            ..default_progressive()
        });
        assert_eq!(arg_after(&args, "-c:v"), Some("copy"));
        assert!(!args_contains(&args, "-pix_fmt"));
    }

    #[test]
    fn progressive_subtitle_burn_filter_complex() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            video_codec: "libx264".into(),
            burn_subtitle: true,
            subtitle_stream_index: Some(1),
            ..default_progressive()
        });
        assert_eq!(arg_after(&args, "-c:v"), Some("libx264"));
        let fc = arg_after(&args, "-filter_complex").expect("-filter_complex missing");
        assert!(fc.contains("overlay"), "fc: {fc}");
    }

    #[test]
    fn progressive_subtitle_burn_cannot_override_video_copy() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            video_codec: "copy".into(),
            burn_subtitle: true,
            subtitle_stream_index: Some(1),
            ..default_progressive()
        });

        assert_eq!(arg_after(&args, "-c:v"), Some("copy"));
        assert!(!args_contains(&args, "-filter_complex"));
    }

    #[test]
    fn progressive_video_filter_keeps_selected_audio_track() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            video_codec: "libx264".into(),
            max_width: Some(1280),
            audio_stream_index: Some(1),
            ..default_progressive()
        });

        assert!(args_contains(&args, "-vf"));
        assert_eq!(mapped_streams(&args), ["0:v:0", "0:1"]);
    }

    #[test]
    fn progressive_text_subtitle_is_not_mapped_into_output() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            video_codec: "libx264".into(),
            max_width: Some(1280),
            audio_stream_index: Some(1),
            subtitle_stream_index: Some(2),
            ..default_progressive()
        });

        assert_eq!(mapped_streams(&args), ["0:v:0", "0:1"]);
    }

    #[test]
    fn progressive_audio_channels_and_bitrate() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            audio_codec: "aac".into(),
            audio_bitrate: Some(256_000),
            audio_channels: Some(6),
            ..default_progressive()
        });
        assert_eq!(arg_after(&args, "-b:a"), Some("256000"));
        assert_eq!(arg_after(&args, "-ac"), Some("6"));
    }

    #[test]
    fn progressive_audio_only_ogg_opus_has_no_video_output() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            container: "ogg".into(),
            audio_only: true,
            audio_codec: "libopus".into(),
            audio_bitrate: Some(128_000),
            audio_channels: Some(2),
            ..default_progressive()
        });

        assert_eq!(arg_after(&args, "-map"), Some("0:a:0"));
        assert!(args_contains(&args, "-vn"));
        assert!(!args_contains(&args, "-c:v"));
        assert_eq!(arg_after(&args, "-c:a"), Some("libopus"));
        assert_eq!(arg_after(&args, "-b:a"), Some("128000"));
        assert_eq!(arg_after(&args, "-ac"), Some("2"));
        assert_eq!(arg_after(&args, "-f"), Some("ogg"));
    }

    #[test]
    fn progressive_debug_args_redact_signed_input_url() {
        let args = vec![
            "-v".to_string(),
            "error".to_string(),
            "-i".to_string(),
            "https://media.example/file?token=secret".to_string(),
            "pipe:1".to_string(),
        ];

        let redacted = redact_ffmpeg_input_args(&args);
        assert_eq!(redacted[3], "<input-redacted>");
        assert!(
            !redacted
                .join(" ")
                .contains("secret")
        );
        assert_eq!(args[3], "https://media.example/file?token=secret");
    }

    #[test]
    fn progressive_reconnect_flags_present() {
        let args = build_progressive_args(&default_progressive());
        assert!(args_contains(&args, "-reconnect"));
        assert!(args_contains(&args, "-reconnect_streamed"));
        assert!(args_contains(&args, "-reconnect_delay_max"));
        assert!(!args_contains(&args, "-reconnect_at_eof"));
    }

    #[test]
    fn ffmpeg_http_input_args_depend_on_protocol_and_container() {
        for url in [
            "http://127.0.0.1:8080/torrents/1/stream/0",
            "https://cdn.example.com/video.mkv",
        ] {
            assert!(
                !ffmpeg_http_input_args(url).is_empty(),
                "expected reconnect args for {url}"
            );
            assert!(
                !ffmpeg_http_input_args(url).contains(&"-http_persistent"),
                "-http_persistent is an HLS-demuxer-only option, rejected for {url}"
            );
        }
        for url in [
            "/media/tv/show/episode.mkv",
            r"C:\media\tv\show\episode.mkv",
            r"\\server\media\show\episode.mkv",
            "file:///media/tv/show/episode.mkv",
            "rtsp://camera.example.com/live",
        ] {
            assert!(
                ffmpeg_http_input_args(url).is_empty(),
                "expected no reconnect args for {url}"
            );
        }

        let hls = ffmpeg_http_input_args(
            "https://relay.example/api/manifest?url=https%3A%2F%2Forigin.example%2Flive.m3u8",
        );
        assert_eq!(hls, ["-http_persistent", "0"]);

        // A generic relay endpoint is not necessarily HLS. DASH inputs still
        // need the normal reconnect options.
        let dash = ffmpeg_http_input_args(
            "https://relay.example/hls?url=https%3A%2F%2Forigin.example%2Flive.mpd",
        );
        assert!(dash.contains(&"-reconnect"));
    }

    /// Dispatcharr's channel URL redirects to its playlist, so only the probe
    /// says the input is HLS.
    #[test]
    fn an_input_probed_as_hls_gets_the_hls_input_options_whatever_its_url() {
        let input_url =
            "http://100.66.144.82:9191/proxy/ts/stream/abc?output_format=hls";
        let hls = build_hls_args(&TranscodeParams {
            input_url: input_url.into(),
            input_is_hls: true,
            ..default_hls(PathBuf::from("/tmp/test_session"))
        });
        assert_eq!(arg_after(&hls, "-http_persistent"), Some("0"));
        assert_eq!(arg_after(&hls, "-allowed_extensions"), Some("ALL"));
        assert!(!args_contains(&hls, "-reconnect_streamed"));

        let progressive = build_progressive_args(&ProgressiveTranscodeParams {
            input_url: input_url.into(),
            input_is_hls: true,
            ..default_progressive()
        });
        assert_eq!(arg_after(&progressive, "-http_persistent"), Some("0"));
        assert!(!args_contains(&progressive, "-reconnect_streamed"));

        let unprobed = build_hls_args(&TranscodeParams {
            input_url: input_url.into(),
            ..default_hls(PathBuf::from("/tmp/test_session"))
        });
        assert!(args_contains(&unprobed, "-reconnect_streamed"));
    }

    #[test]
    fn progressive_local_input_omits_reconnect_flags() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            input_url: "/media/tv/show/episode.mkv".into(),
            ..default_progressive()
        });
        assert!(!args_contains(&args, "-reconnect"));
        assert!(!args_contains(&args, "-reconnect_at_eof"));
        assert!(!args_contains(&args, "-reconnect_streamed"));
        assert!(!args_contains(&args, "-reconnect_delay_max"));
    }

    #[test]
    fn hls_http_input_gets_reconnect_flags() {
        let args = build_hls_args(&default_hls(PathBuf::from("/tmp/test_session")));
        assert!(args_contains(&args, "-reconnect"));
        assert!(args_contains(&args, "-reconnect_streamed"));
        assert!(args_contains(&args, "-reconnect_delay_max"));
        assert!(!args_contains(&args, "-reconnect_at_eof"));
    }

    #[test]
    fn hls_local_input_omits_reconnect_flags() {
        let args = build_hls_args(&TranscodeParams {
            input_url: "/media/tv/show/episode.mkv".into(),
            ..default_hls(PathBuf::from("/tmp/test_session"))
        });
        assert!(!args_contains(&args, "-reconnect"));
        assert!(!args_contains(&args, "-reconnect_at_eof"));
        assert!(!args_contains(&args, "-reconnect_streamed"));
        assert!(!args_contains(&args, "-reconnect_delay_max"));
    }

    #[test]
    fn progressive_local_input_omits_http_only_options() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            input_url: "/music/Artist/Album/track.flac".into(),
            audio_only: true,
            container: "ogg".into(),
            audio_codec: "libopus".into(),
            ..default_progressive()
        });
        assert!(!args_contains(&args, "-reconnect"));
        assert!(!args_contains(&args, "-timeout"));
        assert!(!args_contains(&args, "-rw_timeout"));
    }

    #[test]
    fn hls_reconnect_flags_present() {
        let args = build_hls_args(&default_hls(PathBuf::from("/tmp/hls-test-out")));
        assert!(args_contains(&args, "-reconnect"));
        assert!(args_contains(&args, "-reconnect_at_eof"));
        assert!(args_contains(&args, "-reconnect_streamed"));
        assert!(args_contains(&args, "-rw_timeout"));
    }

    #[test]
    fn hls_local_input_omits_http_only_options() {
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            input_url: "/media/movie.mkv".into(),
            ..default_hls(PathBuf::from("/tmp/hls-local-input"))
        });
        assert!(!args_contains(&args, "-reconnect"));
        assert!(!args_contains(&args, "-timeout"));
        assert!(!args_contains(&args, "-rw_timeout"));
    }

    // ── Loudness normalisation tests ─────────────────────────────────────────

    #[test]
    fn hls_loudnorm_added_when_transcoding_audio() {
        let dir = PathBuf::from("/tmp/test_session");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            audio_codec: "aac".into(),
            normalize_audio_loudness: true,
            ..default_hls(dir)
        });
        assert!(args_contains(&args, "loudnorm=I=-14:TP=-1:LRA=11"));
    }

    #[test]
    fn hls_loudnorm_absent_when_disabled() {
        let dir = PathBuf::from("/tmp/test_session");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            audio_codec: "aac".into(),
            normalize_audio_loudness: false,
            ..default_hls(dir)
        });
        assert!(!args_contains(&args, "loudnorm=I=-14:TP=-1:LRA=11"));
    }

    #[test]
    fn hls_loudnorm_absent_when_audio_copy() {
        let dir = PathBuf::from("/tmp/test_session");
        let args = build_hls_args(&TranscodeParams {
            audio_sample_rate: None,
            audio_codec: "copy".into(),
            normalize_audio_loudness: true,
            ..default_hls(dir)
        });
        assert!(!args_contains(&args, "loudnorm=I=-14:TP=-1:LRA=11"));
    }

    #[test]
    fn progressive_loudnorm_added_when_transcoding_audio() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            audio_codec: "aac".into(),
            normalize_audio_loudness: true,
            ..default_progressive()
        });
        assert!(args_contains(&args, "loudnorm=I=-14:TP=-1:LRA=11"));
    }

    #[test]
    fn progressive_loudnorm_absent_when_disabled() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            audio_codec: "aac".into(),
            normalize_audio_loudness: false,
            ..default_progressive()
        });
        assert!(!args_contains(&args, "loudnorm=I=-14:TP=-1:LRA=11"));
    }

    #[test]
    fn progressive_loudnorm_absent_when_audio_copy() {
        let args = build_progressive_args(&ProgressiveTranscodeParams {
            audio_codec: "copy".into(),
            normalize_audio_loudness: true,
            ..default_progressive()
        });
        assert!(!args_contains(&args, "loudnorm=I=-14:TP=-1:LRA=11"));
    }

    /// Manual debug tool — prints the real ffmpeg command line(s) for the
    /// issue #520 repro (4K HEVC Main10 HDR10 + PGS subtitle burn on QSV) so
    /// they can be copy-pasted and run by hand against real Arc/QSV hardware,
    /// without needing a live server request or a device profile to hit this
    /// code path. Override via env vars; defaults match the issue report.
    ///
    /// cargo test -p remux-server --lib print_qsv_hdr_subtitle_ffmpeg_cmd -- --ignored --nocapture
    #[test]
    #[ignore = "manual debug tool — prints an ffmpeg command line to run by hand"]
    fn print_qsv_hdr_subtitle_ffmpeg_cmd() {
        let input = std::env::var("FFMPEG_TEST_INPUT")
            .unwrap_or_else(|_| "/path/to/source.mkv".to_string());
        let output_dir = std::env::var("FFMPEG_TEST_OUTPUT_DIR")
            .unwrap_or_else(|_| "/tmp/qsv_hdr_sub_test".to_string());
        let sub_index: i32 = std::env::var("FFMPEG_TEST_SUB_INDEX")
            .ok()
            .and_then(|s| {
                s.parse()
                    .ok()
            })
            .unwrap_or(3);
        let vaapi_device = std::env::var("FFMPEG_TEST_VAAPI_DEVICE")
            .unwrap_or_else(|_| "/dev/dri/renderD128".to_string());
        let vaapi_driver = std::env::var("FFMPEG_TEST_VAAPI_DRIVER")
            .unwrap_or_else(|_| "iHD".to_string());

        let qsv_accel = || {
            Box::new(hw_accel::Qsv {
                vaapi_device: vaapi_device.clone(),
                vaapi_driver: vaapi_driver.clone(),
                opencl: false,
            }) as Box<dyn Accelerator>
        };

        let hls_args = build_hls_args(&TranscodeParams {
            input_url: input.clone(),
            output_dir: PathBuf::from(&output_dir),
            video_codec: "libx264".into(),
            audio_codec: "aac".into(),
            accelerator: qsv_accel(),
            source_video_codec: Some("hevc".into()),
            source_video_range_type: Some(VideoRangeType::Hdr10),
            enable_vpp_tonemapping: true,
            tonemapping_algorithm: "hable".into(),
            tonemapping_desat: 0.0,
            tonemapping_peak: 100.0,
            burn_subtitle: true,
            subtitle_stream_index: Some(sub_index),
            ..default_hls(PathBuf::from(&output_dir))
        });

        let progressive_args = build_progressive_args(&ProgressiveTranscodeParams {
            input_url: input,
            container: "mp4".into(),
            video_codec: "libx264".into(),
            audio_codec: "aac".into(),
            accelerator: qsv_accel(),
            source_video_codec: Some("hevc".into()),
            source_video_range_type: Some(VideoRangeType::Hdr10),
            enable_vpp_tonemapping: true,
            tonemapping_algorithm: "hable".into(),
            tonemapping_desat: 0.0,
            tonemapping_peak: 100.0,
            burn_subtitle: true,
            subtitle_stream_index: Some(sub_index),
            ..default_progressive()
        });

        println!("\n=== HLS (writes segments under {output_dir}) ===");
        println!("mkdir -p {output_dir} && ffmpeg {}", hls_args.join(" "));

        println!("\n=== Progressive (pipes to stdout, redirect to a file) ===");
        println!(
            "ffmpeg {} > /tmp/qsv_hdr_sub_test.mp4",
            progressive_args.join(" ")
        );

        println!(
            "\nOverride with FFMPEG_TEST_INPUT / FFMPEG_TEST_OUTPUT_DIR / \
             FFMPEG_TEST_SUB_INDEX / FFMPEG_TEST_VAAPI_DEVICE / FFMPEG_TEST_VAAPI_DRIVER"
        );
    }
}
