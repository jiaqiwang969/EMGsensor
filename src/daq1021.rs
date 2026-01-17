use crate::measurements::MeasurementWindow;
use crate::recorder::RecordingController;
use anyhow::{anyhow, Result};
use std::fmt::Write;
use std::io::{self, Read};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const HEADER_LEN: usize = 26;
pub const DEFAULT_PORT: u16 = 6969;
const READ_TIMEOUT: Duration = Duration::from_millis(500);
const G_TO_MS2: f64 = 9.80665;

fn read_exact_checked(
    stream: &mut TcpStream,
    buffer: &mut [u8],
    stop_flag: &AtomicBool,
) -> io::Result<bool> {
    let mut offset = 0;
    while offset < buffer.len() {
        match stream.read(&mut buffer[offset..]) {
            Ok(0) => return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "流已关闭")),
            Ok(read_bytes) => {
                offset += read_bytes;
            }
            Err(ref err) if err.kind() == io::ErrorKind::WouldBlock => {
                if stop_flag.load(Ordering::Relaxed) {
                    return Ok(false);
                }
                continue;
            }
            Err(ref err) if err.kind() == io::ErrorKind::TimedOut => {
                if stop_flag.load(Ordering::Relaxed) {
                    return Ok(false);
                }
                continue;
            }
            Err(err) => return Err(err),
        }
    }
    Ok(true)
}

struct FrameHeader {
    freq_hz: u32,
    data_len: u32,
}

fn parse_header(bytes: &[u8], big_endian: bool) -> Result<FrameHeader> {
    if bytes.len() != HEADER_LEN {
        return Err(anyhow!("帧头长度应为 {HEADER_LEN} 字节"));
    }
    let byte_order = if big_endian {
        u32::from_be_bytes
    } else {
        u32::from_le_bytes
    };
    let freq = byte_order(bytes[13..17].try_into().unwrap());
    let data_len = byte_order(bytes[17..21].try_into().unwrap());
    Ok(FrameHeader {
        freq_hz: freq,
        data_len,
    })
}

pub struct Daq1021RunConfig {
    pub host: String,
    pub channels: usize,
    pub points_per_channel: usize,
    pub counts_per_g: f64,
    pub big_endian: bool,
    pub fallback_rate_hz: f64,
    pub measurement: Arc<Mutex<MeasurementWindow>>,
    pub recorder: Arc<RecordingController>,
}

pub struct Daq1021ThreadHandle {
    join_handle: Option<thread::JoinHandle<()>>,
    pub stop_flag: Arc<AtomicBool>,
    pub connected: Arc<AtomicBool>,
    pub status_text: Arc<Mutex<String>>,
    pub last_sample_ms: Arc<AtomicU64>,
    sample_rate_hz: Arc<AtomicU64>,
}

impl Daq1021ThreadHandle {
    fn new(
        join_handle: thread::JoinHandle<()>,
        stop_flag: Arc<AtomicBool>,
        connected: Arc<AtomicBool>,
        status_text: Arc<Mutex<String>>,
        last_sample_ms: Arc<AtomicU64>,
        sample_rate_hz: Arc<AtomicU64>,
    ) -> Self {
        Self {
            join_handle: Some(join_handle),
            stop_flag,
            connected,
            status_text,
            last_sample_ms,
            sample_rate_hz,
        }
    }

    pub fn stop(&mut self) {
        self.stop_flag.store(true, Ordering::Relaxed);
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.join();
        }
    }

    pub fn sample_rate_hz(&self) -> f64 {
        let value = self.sample_rate_hz.load(Ordering::Relaxed);
        if value == 0 {
            0.0
        } else {
            value as f64
        }
    }
}

impl Drop for Daq1021ThreadHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

pub fn spawn_daq1021_thread(config: Daq1021RunConfig) -> Result<Daq1021ThreadHandle> {
    let stop_flag = Arc::new(AtomicBool::new(false));
    let connected = Arc::new(AtomicBool::new(false));
    let status_text = Arc::new(Mutex::new(String::from("连接中...")));
    let last_sample_ms = Arc::new(AtomicU64::new(0));
    let sample_rate_hz = Arc::new(AtomicU64::new(config.fallback_rate_hz.round() as u64));

    let thread_stop = stop_flag.clone();
    let thread_connected = connected.clone();
    let status_clone = status_text.clone();
    let last_sample_clone = last_sample_ms.clone();
    let sample_rate_clone = sample_rate_hz.clone();

    let join_handle = thread::spawn(move || {
        let mut backoff = Duration::from_secs(1);
        while !thread_stop.load(Ordering::Relaxed) {
            {
                let mut status = status_clone.lock().unwrap();
                *status = format!("连接 {}:{}...", config.host, DEFAULT_PORT);
            }

            let mut addr_iter = match (&config.host[..], DEFAULT_PORT).to_socket_addrs() {
                Ok(iter) => iter,
                Err(err) => {
                    let mut status = status_clone.lock().unwrap();
                    *status = format!("解析地址失败: {err}");
                    thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                    continue;
                }
            };

            let addr = match addr_iter.next() {
                Some(addr) => addr,
                None => {
                    let mut status = status_clone.lock().unwrap();
                    *status = "解析地址失败: 未获取到有效地址".into();
                    thread::sleep(backoff);
                    backoff = (backoff * 2).min(Duration::from_secs(30));
                    continue;
                }
            };

            match TcpStream::connect_timeout(&addr, Duration::from_secs(10)) {
                Ok(mut stream) => {
                    if let Err(err) = stream.set_read_timeout(Some(READ_TIMEOUT)) {
                        let mut status = status_clone.lock().unwrap();
                        *status = format!("设置超时失败: {err}");
                        thread::sleep(backoff);
                        backoff = (backoff * 2).min(Duration::from_secs(30));
                        continue;
                    }
                    thread_connected.store(true, Ordering::Relaxed);
                    let mut status = status_clone.lock().unwrap();
                    *status = "已连接,等待数据...".into();
                    drop(status);

                    if let Err(err) = run_stream_loop(
                        &mut stream,
                        &config,
                        &thread_stop,
                        &status_clone,
                        &last_sample_clone,
                        &sample_rate_clone,
                    ) {
                        let mut status = status_clone.lock().unwrap();
                        *status = format!("读取失败: {err}");
                    }

                    thread_connected.store(false, Ordering::Relaxed);
                    if thread_stop.load(Ordering::Relaxed) {
                        break;
                    }
                    {
                        let mut status = status_clone.lock().unwrap();
                        *status = "断开连接,重试中...".into();
                    }
                }
                Err(err) => {
                    let mut status = status_clone.lock().unwrap();
                    *status = format!("连接失败: {err}");
                }
            }

            if thread_stop.load(Ordering::Relaxed) {
                break;
            }

            thread::sleep(backoff);
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    });

    Ok(Daq1021ThreadHandle::new(
        join_handle,
        stop_flag,
        connected,
        status_text,
        last_sample_ms,
        sample_rate_hz,
    ))
}

fn run_stream_loop(
    stream: &mut TcpStream,
    config: &Daq1021RunConfig,
    stop_flag: &AtomicBool,
    status_text: &Mutex<String>,
    last_sample_ms: &AtomicU64,
    sample_rate_slot: &AtomicU64,
) -> Result<()> {
    let channels = config.channels.max(1);
    let mut header_buf = [0u8; HEADER_LEN];
    let mut payload = Vec::new();
    let mut total_samples: u64 = 0;

    let mut values_buffer = vec![0.0_f64; channels];
    let mut lines = Vec::new();
    loop {
        if stop_flag.load(Ordering::Relaxed) {
            break;
        }
        match read_exact_checked(stream, &mut header_buf, stop_flag) {
            Ok(true) => {}
            Ok(false) => break,
            Err(err) => return Err(anyhow!("读取帧头失败: {err}")),
        }

        let header = parse_header(&header_buf, config.big_endian)?;
        if header.data_len == 0 {
            return Err(anyhow!("帧 data_len 为 0"));
        }

        let bytes_needed = header.data_len as usize;
        payload.resize(bytes_needed, 0u8);
        match read_exact_checked(stream, &mut payload, stop_flag) {
            Ok(true) => {}
            Ok(false) => break,
            Err(err) => return Err(anyhow!("读取帧数据失败: {err}")),
        }

        let samples_per_ch = bytes_needed / (channels * 2);
        if samples_per_ch == 0 || samples_per_ch * channels * 2 != bytes_needed {
            return Err(anyhow!(
                "帧数据长度 {} 无法整除通道 {}",
                bytes_needed,
                channels
            ));
        }

        if config.points_per_channel > 0 && samples_per_ch != config.points_per_channel {
            return Err(anyhow!(
                "帧点数 {} 与配置 {} 不符",
                samples_per_ch,
                config.points_per_channel
            ));
        }

        if header.freq_hz != 0 {
            sample_rate_slot.store(header.freq_hz as u64, Ordering::Relaxed);
        }
        let sample_rate = sample_rate_slot.load(Ordering::Relaxed) as f64;
        if sample_rate <= 0.0 {
            return Err(anyhow!("采样率无效"));
        }

        {
            let mut status = status_text.lock().unwrap();
            *status = format!(
                "采集中: {} 通道 × {} points/frame @ {} Hz",
                channels, samples_per_ch, sample_rate
            );
        }

        let convert = config.counts_per_g > 0.0;
        let mut measurement_guard = config.measurement.lock().ok();
        let recording_enabled = config.recorder.is_active();
        if recording_enabled {
            lines.clear();
            lines.reserve(samples_per_ch);
        }

        for sample_idx in 0..samples_per_ch {
            for ch in 0..channels {
                let sample_offset = (ch * samples_per_ch + sample_idx) * 2;
                let raw = if config.big_endian {
                    i16::from_be_bytes([payload[sample_offset], payload[sample_offset + 1]])
                } else {
                    i16::from_le_bytes([payload[sample_offset], payload[sample_offset + 1]])
                };
                let mut value = raw as f64;
                if convert {
                    value = (value / config.counts_per_g) * G_TO_MS2;
                }
                values_buffer[ch] = value;
            }

            let sample_time = (total_samples as f64 + sample_idx as f64) / sample_rate;

            if let Some(ref mut guard) = measurement_guard {
                guard.add_row(sample_time, &values_buffer);
            }

            if recording_enabled {
                let mut line = String::new();
                for (idx, value) in values_buffer.iter().enumerate() {
                    if idx > 0 {
                        line.push(' ');
                    }
                    let _ = write!(&mut line, "{value:.6}");
                }
                lines.push(line);
            }
        }

        total_samples += samples_per_ch as u64;

        if recording_enabled {
            config.recorder.append_lines(&lines)?;
        }

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or_default();
        last_sample_ms.store(now_ms, Ordering::Relaxed);
    }

    Ok(())
}
