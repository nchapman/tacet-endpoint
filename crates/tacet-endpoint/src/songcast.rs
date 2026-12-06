//! Songcast (`OHM`/`OHU`/`OHZ`) Sender tap and Receiver worker bridging
//! `openhome-songcast` directly onto `tacet-audio`'s Q31 integer pipeline.

use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use openhome_core::{ReceiverState, TrackDetails};
use openhome_songcast::{
    AudioFormat, ReceiverConfig, ReceiverEvent, SongcastReceiver, SongcastSender, SongcastUri,
};
use tacet_audio::{
    DriftResampler, PcmSpec, PcmStreamHandle, PcmTap, Player, TrackInfo, pcm_be_into_q31,
    q31_into_pcm_be,
};
use tokio::sync::mpsc as tokio_mpsc;

/// Maximum silence pre-buffer lead applied on Songcast stream start / resync
/// to align the first audio sample with the sender's scheduled `playout_at`.
const MAX_SONGCAST_PREBUFFER: Duration = Duration::from_millis(250);

enum TapCmd {
    Audio { fmt: AudioFormat, payload: Vec<u8> },
    Halt { fmt: AudioFormat },
    SetTrack { uri: String, metadata: String },
}

/// Pre-gain [`PcmTap`] that rebroadcasts decoded `tacet-audio` Q31 PCM over a
/// [`SongcastSender`] before local volume scaling is applied.
///
/// All `Audio`, `Halt`, and `SetTrack` commands flow through a single ordered
/// channel so `HALT` and track metadata never reorder against audio packets.
pub struct SongcastTap {
    sender: Arc<SongcastSender>,
    cmd_tx: tokio_mpsc::UnboundedSender<TapCmd>,
    enabled: AtomicBool,
    state: Mutex<TapState>,
}

struct TapState {
    last_fmt: Option<AudioFormat>,
}

/// Tracks the audio burst currently being rebroadcast so the sender can announce
/// discontinuities. A new burst (following a `HALT`, or carrying a different sample
/// rate / channel count / bit depth than the previous burst) triggers
/// [`SongcastSender::stream_interrupted`] before its first audio packet, matching
/// `ohPipeline`'s `StreamInterrupted` semantics: frame counter +250 and history
/// cleared so followers resync instead of requesting stale frames.
struct BurstTracker {
    /// Transport signature of the last sent burst; fields beyond rate/channels/depth
    /// (codec name, lossless flag, total samples) are per-track metadata, not discontinuities.
    last_key: Option<(u32, u8, u8)>,
    halted: bool,
}

impl BurstTracker {
    fn new() -> Self {
        Self {
            last_key: None,
            halted: false,
        }
    }

    /// Record a sent HALT packet; the next audio packet starts a new burst.
    fn halt(&mut self) {
        self.halted = true;
    }

    /// Record an outgoing audio packet in `fmt`, returning true when a
    /// `stream_interrupted()` call must precede sending it.
    fn on_audio(&mut self, fmt: &AudioFormat) -> bool {
        let key = (fmt.sample_rate, fmt.channels, fmt.bit_depth);
        let interrupt = self.halted || self.last_key.is_some_and(|last| last != key);
        self.last_key = Some(key);
        self.halted = false;
        interrupt
    }
}

impl SongcastTap {
    pub fn new(sender: Arc<SongcastSender>, runtime: tokio::runtime::Handle) -> Self {
        let (cmd_tx, mut cmd_rx) = tokio_mpsc::unbounded_channel::<TapCmd>();
        let sender_bg = Arc::clone(&sender);
        runtime.spawn(async move {
            let mut burst = BurstTracker::new();
            while let Some(cmd) = cmd_rx.recv().await {
                match cmd {
                    TapCmd::Audio { fmt, payload } => {
                        if burst.on_audio(&fmt) {
                            sender_bg.stream_interrupted();
                        }
                        let _ = sender_bg.send_audio(&fmt, payload, false).await;
                    }
                    TapCmd::Halt { fmt } => {
                        burst.halt();
                        let _ = sender_bg.send_audio(&fmt, Vec::new(), true).await;
                    }
                    TapCmd::SetTrack { uri, metadata } => {
                        let _ = sender_bg.set_track(uri, metadata).await;
                    }
                }
            }
        });
        Self {
            sender,
            cmd_tx,
            enabled: AtomicBool::new(true),
            state: Mutex::new(TapState { last_fmt: None }),
        }
    }

    /// Enable or disable rebroadcasting (e.g. disabled when standby or non-Playlist source is active).
    pub fn set_enabled(&self, enabled: bool) {
        let prev = self.enabled.swap(enabled, Ordering::AcqRel);
        if prev && !enabled {
            self.on_halt();
        }
    }

    /// Broadcast updated track URI and DIDL-Lite metadata to connected Songcast followers.
    pub fn set_track(&self, uri: String, metadata: String) {
        let _ = self.cmd_tx.send(TapCmd::SetTrack { uri, metadata });
    }
}

impl PcmTap for SongcastTap {
    fn is_active(&self) -> bool {
        self.enabled.load(Ordering::Acquire) && self.sender.active_receivers() > 0
    }

    fn on_pcm(&self, spec: PcmSpec, info: &TrackInfo, samples: &[i32]) {
        if !self.is_active() || samples.is_empty() || spec.sample_rate == 0 || spec.channels == 0 {
            return;
        }
        let channels = (spec.channels as u8).max(1);
        // Preserve 24-bit PCM for >16-bit sources (20/24/32-bit, matching ohPipeline's 24-bit cap).
        let bit_depth: u8 = if spec.bits_per_sample > 16 { 24 } else { 16 };
        let dur_secs = info.duration_secs.unwrap_or(0.0).max(0.0);
        let fmt = AudioFormat {
            sample_rate: spec.sample_rate,
            bit_depth,
            channels,
            bit_rate: 0,
            lossless: info.lossless,
            codec: info.codec.clone(),
            volume_offset: 0,
            samples_total: (dur_secs * spec.sample_rate as f64).round() as u64,
        };

        // Chunk into ~5 ms UDP packets capped at <=1360 payload bytes so high-rate / 24-bit
        // streams stay below Ethernet MTU without IP fragmentation.
        let bytes_per_frame = usize::from(channels) * usize::from(bit_depth / 8);
        let mtu_max_frames = (1360 / bytes_per_frame.max(1)).max(1);
        let frames_per_pkt = (spec.sample_rate as usize / 200).max(1).min(mtu_max_frames);
        let samples_per_pkt = frames_per_pkt * usize::from(channels);

        {
            let mut st = self.state.lock().unwrap();
            st.last_fmt = Some(fmt.clone());
        }
        for chunk in samples.chunks(samples_per_pkt) {
            let mut payload = Vec::with_capacity(chunk.len() * usize::from(bit_depth / 8));
            q31_into_pcm_be(chunk, bit_depth, &mut payload);
            if !payload.is_empty() {
                let _ = self.cmd_tx.send(TapCmd::Audio {
                    fmt: fmt.clone(),
                    payload,
                });
            }
        }
    }

    fn on_halt(&self) {
        let last = self.state.lock().unwrap().last_fmt.take();
        if let Some(fmt) = last
            && self.sender.active_receivers() > 0
        {
            let _ = self.cmd_tx.send(TapCmd::Halt { fmt });
        }
    }
}

/// Events emitted from a running Songcast Receiver worker back to the coordinator.
#[derive(Debug, Clone)]
pub enum SongcastEvent {
    State {
        generation: u64,
        state: ReceiverState,
    },
    Track {
        generation: u64,
        uri: String,
        metadata: String,
    },
    Metatext {
        generation: u64,
        metatext: String,
    },
    Details {
        generation: u64,
        details: TrackDetails,
    },
    Time {
        generation: u64,
        seconds: u32,
    },
    Error {
        generation: u64,
        message: String,
    },
}

/// Handle to a running Songcast Receiver OS thread.
pub struct SongcastReceiverWorker {
    cancel: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl SongcastReceiverWorker {
    pub fn spawn(
        generation: u64,
        uri: SongcastUri,
        interface: Ipv4Addr,
        player: Arc<Player>,
        runtime: tokio::runtime::Handle,
        ev_tx: tokio_mpsc::UnboundedSender<SongcastEvent>,
    ) -> Result<Self, String> {
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_bg = Arc::clone(&cancel);
        let handle = thread::Builder::new()
            .name("tacet-songcast-rx".into())
            .spawn(move || {
                receiver_loop(
                    generation, uri, interface, player, runtime, cancel_bg, ev_tx,
                );
            })
            .map_err(|e| format!("spawn songcast receiver worker: {e}"))?;
        Ok(Self {
            cancel,
            handle: Some(handle),
        })
    }

    pub fn stop(mut self) {
        self.cancel.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let deadline = Instant::now() + Duration::from_millis(250);
            while !h.is_finished() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(5));
            }
            if h.is_finished() {
                let _ = h.join();
            } else {
                let _ = thread::Builder::new()
                    .name("tacet-songcast-reaper".into())
                    .spawn(move || {
                        let _ = h.join();
                    });
            }
        }
    }
}

impl Drop for SongcastReceiverWorker {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Release);
    }
}

fn receiver_loop(
    generation: u64,
    uri: SongcastUri,
    interface: Ipv4Addr,
    player: Arc<Player>,
    runtime: tokio::runtime::Handle,
    cancel: Arc<AtomicBool>,
    ev_tx: tokio_mpsc::UnboundedSender<SongcastEvent>,
) {
    let cfg = ReceiverConfig {
        interface,
        ..ReceiverConfig::default()
    };
    let mut receiver = match runtime.block_on(SongcastReceiver::connect(&uri, cfg)) {
        Ok(r) => r,
        Err(err) => {
            if !cancel.load(Ordering::Acquire) {
                let _ = ev_tx.send(SongcastEvent::Error {
                    generation,
                    message: err.to_string(),
                });
            }
            return;
        }
    };

    receive_audio(
        generation,
        &cancel,
        &ev_tx,
        |spec| player.open_pcm(spec).map(|(_, stream)| stream),
        || match receiver.try_recv() {
            Err(tokio_mpsc::error::TryRecvError::Empty) => match runtime.block_on(async {
                tokio::time::timeout(Duration::from_millis(15), receiver.recv()).await
            }) {
                Ok(event) => event.ok_or(tokio_mpsc::error::TryRecvError::Disconnected),
                Err(_) => Err(tokio_mpsc::error::TryRecvError::Empty),
            },
            result => result,
        },
    );
    runtime.spawn(async move {
        receiver.shutdown().await;
    });
}

trait ReceiverOutput {
    fn is_failed(&self) -> bool;
    fn bit_depth(&self) -> u16;
    fn underruns(&self) -> u64;
    fn occupancy(&self) -> (usize, usize);
    fn flush(&self);
    fn write_silence_frames(&mut self, frames: usize) -> Result<(), String>;
    fn write_q31(&mut self, samples: &[i32]) -> Result<(), String>;
}

impl ReceiverOutput for PcmStreamHandle {
    fn is_failed(&self) -> bool {
        self.is_failed()
    }
    fn bit_depth(&self) -> u16 {
        self.active_output().sample_format.bit_depth()
    }
    fn underruns(&self) -> u64 {
        self.underruns()
    }
    fn occupancy(&self) -> (usize, usize) {
        (self.buffered_frames(), self.capacity_frames())
    }
    fn flush(&self) {
        self.flush();
    }
    fn write_silence_frames(&mut self, frames: usize) -> Result<(), String> {
        self.write_silence_frames(frames)
    }
    fn write_q31(&mut self, samples: &[i32]) -> Result<(), String> {
        self.write_q31(samples)
    }
}

fn receive_audio<S: ReceiverOutput>(
    generation: u64,
    cancel: &AtomicBool,
    ev_tx: &tokio_mpsc::UnboundedSender<SongcastEvent>,
    mut open: impl FnMut(PcmSpec) -> Result<S, String>,
    mut poll: impl FnMut() -> Result<ReceiverEvent, tokio_mpsc::error::TryRecvError>,
) {
    let send = |event| {
        if !cancel.load(Ordering::Acquire) {
            let _ = ev_tx.send(event);
        }
    };
    let report_error = |message| {
        send(SongcastEvent::Error {
            generation,
            message,
        })
    };
    send(SongcastEvent::State {
        generation,
        state: ReceiverState::Waiting,
    });
    let mut stream: Option<S> = None;
    let mut last_spec: Option<PcmSpec> = None;
    let mut last_details: Option<TrackDetails> = None;
    let mut playing = false;
    let mut prebuffered = false;
    let mut drift_resampler: Option<DriftResampler> = None;
    let mut pi_integral: f64 = 0.0;
    let mut last_underruns: u64 = 0;
    let mut q31_buf: Vec<i32> = Vec::with_capacity(8192);
    let mut drift_buf: Vec<i32> = Vec::new();
    let mut last_reported_sec: u32 = u32::MAX;

    while !cancel.load(Ordering::Acquire) {
        // An idle receiver or a full ring can go indefinitely without another write.
        if stream.as_ref().is_some_and(ReceiverOutput::is_failed) {
            report_error("audio output device failed or disconnected".into());
            break;
        }
        let ev = match poll() {
            Ok(ev) => ev,
            Err(tokio_mpsc::error::TryRecvError::Empty) => continue,
            Err(tokio_mpsc::error::TryRecvError::Disconnected) => break,
        };
        match ev {
            ReceiverEvent::Audio {
                frame,
                playout_at,
                skew_ppm,
            } => {
                if frame.flags.is_halt() {
                    if let Some(s) = stream.as_ref() {
                        s.flush();
                    }
                    prebuffered = false;
                    if let Some(r) = drift_resampler.as_mut() {
                        r.reset();
                    }
                    if playing {
                        playing = false;
                        send(SongcastEvent::State {
                            generation,
                            state: ReceiverState::Waiting,
                        });
                    }
                    continue;
                }
                if frame.sample_rate == 0 || frame.audio.is_empty() {
                    continue;
                }

                let spec = PcmSpec::new(
                    frame.sample_rate,
                    u16::from(frame.channels.max(1)),
                    u16::from(frame.bit_depth.max(16)),
                );
                let bit_depth_ok = stream
                    .as_ref()
                    .is_some_and(|s| s.bit_depth() >= spec.bits_per_sample);
                if !last_spec.is_some_and(|s| s.hardware_compatible(spec)) || !bit_depth_ok {
                    if cancel.load(Ordering::Acquire) {
                        break;
                    }
                    // Drop old stream BEFORE opening new one to avoid EBUSY on exclusive DACs.
                    stream = None;
                    prebuffered = false;
                    drift_resampler = None;
                    pi_integral = 0.0;
                    match open(spec) {
                        Ok(handle) => {
                            last_underruns = handle.underruns();
                            stream = Some(handle);
                            last_spec = Some(spec);
                        }
                        Err(err) => {
                            report_error(err);
                            break;
                        }
                    }
                }

                let details = TrackDetails {
                    duration: if frame.samples_total > 0 {
                        u32::try_from(frame.samples_total / u64::from(frame.sample_rate))
                            .unwrap_or(u32::MAX)
                    } else {
                        0
                    },
                    bit_rate: frame.bit_rate,
                    bit_depth: u32::from(frame.bit_depth),
                    sample_rate: frame.sample_rate,
                    lossless: frame.flags.is_lossless(),
                    codec_name: if frame.codec.is_empty() {
                        "PCM".into()
                    } else {
                        frame.codec.clone()
                    },
                };
                if last_details.as_ref() != Some(&details) {
                    last_details = Some(details.clone());
                    send(SongcastEvent::Details {
                        generation,
                        details,
                    });
                }

                if !playing {
                    playing = true;
                    send(SongcastEvent::State {
                        generation,
                        state: ReceiverState::Playing,
                    });
                }

                let sec = (frame.sample_start / u64::from(frame.sample_rate)) as u32;
                if sec != last_reported_sec {
                    last_reported_sec = sec;
                    send(SongcastEvent::Time {
                        generation,
                        seconds: sec,
                    });
                }

                // Pre-buffer silence up to `playout_at` on stream start / resync so the
                // first real Songcast sample hits the DAC at the scheduled instant.
                if !prebuffered {
                    prebuffered = true;
                    let lead = playout_at
                        .saturating_duration_since(Instant::now())
                        .min(MAX_SONGCAST_PREBUFFER);
                    if lead >= Duration::from_millis(2)
                        && let Some(s) = stream.as_mut()
                    {
                        let lead_frames = ((lead.as_micros() * u128::from(spec.sample_rate))
                            / 1_000_000) as usize;
                        if let Err(err) = s.write_silence_frames(lead_frames) {
                            report_error(err);
                            break;
                        }
                    }
                }

                pcm_be_into_q31(&frame.audio, frame.bit_depth, &mut q31_buf);
                if !q31_buf.is_empty()
                    && let Some(s) = stream.as_mut()
                {
                    let (buf_frames, capacity) = s.occupancy();
                    let cap_frames = capacity.max(1);
                    let cur_underruns = s.underruns();
                    if cur_underruns > last_underruns {
                        last_underruns = cur_underruns;
                        pi_integral = 0.0;
                    }
                    // Overrun guard: if ringbuffer exceeds 85% capacity, drop this chunk
                    // rather than accumulating unbounded multi-room latency or stalling UDP.
                    if buf_frames * 100 >= cap_frames * 85 {
                        pi_integral = 0.0;
                        continue;
                    }
                    // Closed-loop PI controller on local DAC ringbuffer occupancy + sender
                    // `skew_ppm` feedforward. Target ~100 ms buffered frames (clamped to
                    // 15%..50% of ringbuffer capacity).
                    let target_frames =
                        ((spec.sample_rate as usize) / 10).clamp(cap_frames / 7, cap_frames / 2);
                    let err_secs =
                        (buf_frames as f64 - target_frames as f64) / f64::from(spec.sample_rate);
                    let dt_secs = (q31_buf.len() / usize::from(spec.channels.max(1))) as f64
                        / f64::from(spec.sample_rate);
                    pi_integral = (pi_integral + err_secs * dt_secs).clamp(-0.5, 0.5);
                    let ff_ppm = if skew_ppm.is_finite() { skew_ppm } else { 0.0 };
                    let total_ppm =
                        (ff_ppm + 150.0 * err_secs + 15.0 * pi_integral).clamp(-1000.0, 1000.0);

                    let out_samples: &[i32] = if total_ppm.abs() >= 2.0 {
                        let r = drift_resampler
                            .get_or_insert_with(|| DriftResampler::new(spec.channels));
                        r.set_rate_adjust_ppm(total_ppm);
                        r.process(&q31_buf, &mut drift_buf);
                        &drift_buf
                    } else {
                        if let Some(r) = drift_resampler.as_mut() {
                            r.update_passthrough(&q31_buf);
                        }
                        &q31_buf
                    };

                    if let Err(err) = s.write_q31(out_samples) {
                        report_error(err);
                        break;
                    }
                }
            }
            ReceiverEvent::Track(t) => {
                send(SongcastEvent::Track {
                    generation,
                    uri: t.uri,
                    metadata: t.metadata,
                });
            }
            ReceiverEvent::Metatext(m) => {
                send(SongcastEvent::Metatext {
                    generation,
                    metatext: m.metatext,
                });
            }
            ReceiverEvent::Resynced => {
                if let Some(s) = stream.as_ref() {
                    s.flush();
                }
                prebuffered = false;
                if let Some(r) = drift_resampler.as_mut() {
                    r.reset();
                }
            }
        }
    }

    // Release hardware output stream immediately before async Songcast Leave.
    drop(stream);
    send(SongcastEvent::State {
        generation,
        state: ReceiverState::Stopped,
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use openhome_songcast::{AudioFlags, OhmAudio};
    use std::cell::Cell;
    use tokio_mpsc::error::TryRecvError;

    fn fmt(sample_rate: u32, channels: u8, bit_depth: u8) -> AudioFormat {
        AudioFormat {
            sample_rate,
            bit_depth,
            channels,
            bit_rate: 0,
            lossless: false,
            codec: "PCM".into(),
            volume_offset: 0,
            samples_total: 0,
        }
    }

    #[test]
    fn first_burst_never_interrupts() {
        let mut t = BurstTracker::new();
        assert!(!t.on_audio(&fmt(48_000, 2, 16)));
        assert!(!t.on_audio(&fmt(48_000, 2, 16)));
    }

    #[test]
    fn audio_after_halt_interrupts_only_first_packet() {
        let mut t = BurstTracker::new();
        assert!(!t.on_audio(&fmt(48_000, 2, 16)));
        t.halt();
        assert!(t.on_audio(&fmt(48_000, 2, 16)));
        assert!(!t.on_audio(&fmt(48_000, 2, 16)));
    }

    #[test]
    fn halt_then_changed_format_interrupts() {
        let mut t = BurstTracker::new();
        assert!(!t.on_audio(&fmt(44_100, 2, 16)));
        t.halt();
        assert!(t.on_audio(&fmt(48_000, 2, 24)));
    }

    #[test]
    fn transport_format_change_without_halt_interrupts() {
        let mut t = BurstTracker::new();
        assert!(!t.on_audio(&fmt(48_000, 2, 16)));
        assert!(t.on_audio(&fmt(96_000, 2, 16)), "sample rate change");
        assert!(!t.on_audio(&fmt(96_000, 2, 16)));
        assert!(t.on_audio(&fmt(96_000, 1, 16)), "channel change");
        assert!(t.on_audio(&fmt(96_000, 1, 24)), "bit depth change");
    }

    #[test]
    fn per_track_metadata_only_changes_do_not_interrupt() {
        let a = fmt(48_000, 2, 16);
        let mut b = a.clone();
        b.codec = "flac".into();
        b.lossless = true;
        b.samples_total = 123_456;
        let mut t = BurstTracker::new();
        assert!(!t.on_audio(&a));
        assert!(!t.on_audio(&b));
        t.halt();
        assert!(t.on_audio(&a));
        assert!(!t.on_audio(&a));
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Failure {
        Prebuffer,
        Idle,
        Overrun,
    }

    struct Output<'a> {
        failure: Failure,
        failed: &'a Cell<bool>,
        cancel_on_failure: bool,
        cancel: &'a AtomicBool,
    }

    impl Output<'_> {
        fn failure_detected(&self) {
            if self.cancel_on_failure {
                self.cancel.store(true, Ordering::Release);
            }
        }
    }

    impl ReceiverOutput for Output<'_> {
        fn bit_depth(&self) -> u16 {
            16
        }
        fn underruns(&self) -> u64 {
            0
        }
        fn flush(&self) {
            panic!("unexpected flush");
        }
        fn is_failed(&self) -> bool {
            if self.failed.get() {
                self.failure_detected();
            }
            self.failed.get()
        }
        fn occupancy(&self) -> (usize, usize) {
            if self.failure == Failure::Overrun {
                // Device dies after the health check, just as the worker drops a full-ring packet.
                self.failed.set(true);
                (100, 100)
            } else {
                (0, 100)
            }
        }
        fn write_silence_frames(&mut self, frames: usize) -> Result<(), String> {
            assert!(self.failure == Failure::Prebuffer && frames > 0);
            self.failure_detected();
            Err("silence write failed".into())
        }
        fn write_q31(&mut self, _: &[i32]) -> Result<(), String> {
            assert!(self.failure == Failure::Idle, "unexpected payload write");
            Ok(())
        }
    }

    fn audio(prebuffer: bool) -> ReceiverEvent {
        ReceiverEvent::Audio {
            frame: OhmAudio {
                flags: AudioFlags(0),
                samples: 1,
                frame: 0,
                network_timestamp: 0,
                media_latency: 0,
                media_timestamp: 0,
                sample_start: 0,
                samples_total: 0,
                sample_rate: 48_000,
                bit_rate: 0,
                volume_offset: 0,
                bit_depth: 16,
                channels: 1,
                codec: "PCM".into(),
                audio: vec![0, 1],
            },
            playout_at: Instant::now()
                + if prebuffer {
                    Duration::from_secs(60)
                } else {
                    Duration::ZERO
                },
            skew_ppm: 0.0,
        }
    }

    fn check_failure(failure: Failure, cancel_on_failure: bool) {
        let (tx, mut rx) = tokio_mpsc::unbounded_channel();
        let cancel = AtomicBool::new(false);
        let failed = Cell::new(false);
        let mut packet = Some(audio(failure == Failure::Prebuffer));
        receive_audio(
            42,
            &cancel,
            &tx,
            |_| {
                Ok(Output {
                    failure,
                    failed: &failed,
                    cancel_on_failure,
                    cancel: &cancel,
                })
            },
            || {
                if let Some(packet) = packet.take() {
                    return Ok(packet);
                }
                if failure == Failure::Idle && !failed.replace(true) {
                    return Err(TryRecvError::Empty);
                }
                panic!("worker polled for another packet after output failure");
            },
        );
        let events: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok()).collect();
        let [
            SongcastEvent::State {
                generation: 42,
                state: ReceiverState::Waiting,
            },
            SongcastEvent::Details { generation: 42, .. },
            SongcastEvent::State {
                generation: 42,
                state: ReceiverState::Playing,
            },
            SongcastEvent::Time {
                generation: 42,
                seconds: 0,
            },
            terminal @ ..,
        ] = events.as_slice()
        else {
            panic!("unexpected receiver events: {events:?}");
        };
        if cancel_on_failure {
            assert!(cancel.load(Ordering::Acquire));
            assert!(
                terminal.is_empty(),
                "unexpected cancellation events: {terminal:?}"
            );
        } else {
            let expected = if failure == Failure::Prebuffer {
                "silence write failed"
            } else {
                "audio output device failed or disconnected"
            };
            assert!(
                matches!(terminal, [SongcastEvent::Error { generation: 42, message }, SongcastEvent::State { generation: 42, state: ReceiverState::Stopped }] if message == expected),
                "unexpected failure events: {terminal:?}"
            );
        }
    }

    #[test]
    fn silence_prebuffer_failure_reports_error_unless_cancelled() {
        check_failure(Failure::Prebuffer, false);
        check_failure(Failure::Prebuffer, true);
    }

    #[test]
    fn idle_device_failure_reports_error_unless_cancelled() {
        check_failure(Failure::Idle, false);
        check_failure(Failure::Idle, true);
    }

    #[test]
    fn overrun_device_failure_reports_error_unless_cancelled() {
        check_failure(Failure::Overrun, false);
        check_failure(Failure::Overrun, true);
    }
}
