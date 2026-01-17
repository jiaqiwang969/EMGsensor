use crate::measurements::MeasurementWindow;
use crate::recorder::RecordingController;
use anyhow::{anyhow, Context, Result};
use std::collections::VecDeque;
use std::fmt::Write;
use std::io;
use std::io::Read;
use std::io::Write as IoWrite;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const RAW_BYTE_CAPACITY: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SerialParseMode {
    Binary,
    AsciiFrames,
}

#[derive(Clone, Debug)]
pub struct SerialConfig {
    pub port_name: String,
    pub baud_rate: u32,
    pub channels: u8,
    pub bytes_per_sample: u8,
    pub signed: bool,
    pub little_endian: bool,
    pub sample_rate_hz: f64,
    pub scale: f64,
    pub parse_mode: SerialParseMode,
    pub frame_has_channel: bool,
}

pub struct SerialThreadHandle {
    join_handle: Option<thread::JoinHandle<()>>,
    pub stop_flag: Arc<AtomicBool>,
    pub status_text: Arc<Mutex<String>>,
    pub last_rx_ms: Arc<AtomicU64>,
    pub bytes_per_sec: Arc<AtomicU64>,
    pub samples_per_sec: Arc<AtomicU64>,
    pub raw_bytes: Arc<Mutex<VecDeque<u8>>>,
    pub last_frame: Arc<Mutex<String>>,
    pub command_tx: Sender<Vec<u8>>,
}

impl SerialThreadHandle {
    fn new(
        join_handle: thread::JoinHandle<()>,
        stop_flag: Arc<AtomicBool>,
        status_text: Arc<Mutex<String>>,
        last_rx_ms: Arc<AtomicU64>,
        bytes_per_sec: Arc<AtomicU64>,
        samples_per_sec: Arc<AtomicU64>,
        raw_bytes: Arc<Mutex<VecDeque<u8>>>,
        last_frame: Arc<Mutex<String>>,
        command_tx: Sender<Vec<u8>>,
    ) -> Self {
        Self {
            join_handle: Some(join_handle),
            stop_flag,
            status_text,
            last_rx_ms,
            bytes_per_sec,
            samples_per_sec,
            raw_bytes,
            last_frame,
            command_tx,
        }
    }

    pub fn stop(&mut self) {
        self.stop_flag.store(true, Ordering::Relaxed);
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for SerialThreadHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

pub fn list_serial_ports() -> Vec<String> {
    match serialport::available_ports() {
        Ok(ports) => ports.into_iter().map(|p| p.port_name).collect(),
        Err(_) => Vec::new(),
    }
}

pub fn spawn_serial_thread(
    monitor_ref: Arc<Mutex<MeasurementWindow>>,
    config: SerialConfig,
    recorder: Arc<RecordingController>,
) -> Result<SerialThreadHandle> {
    if config.port_name.trim().is_empty() {
        return Err(anyhow!("串口路径不能为空"));
    }

    let stop_flag = Arc::new(AtomicBool::new(false));
    let status_text = Arc::new(Mutex::new(String::from("连接中...")));
    let last_rx_ms = Arc::new(AtomicU64::new(0));
    let bytes_per_sec = Arc::new(AtomicU64::new(0));
    let samples_per_sec = Arc::new(AtomicU64::new(0));
    let raw_bytes = Arc::new(Mutex::new(VecDeque::with_capacity(RAW_BYTE_CAPACITY)));
    let last_frame = Arc::new(Mutex::new(String::new()));
    let (command_tx, command_rx) = mpsc::channel::<Vec<u8>>();

    let thread_stop = stop_flag.clone();
    let status_clone = status_text.clone();
    let last_rx_clone = last_rx_ms.clone();
    let bytes_per_sec_clone = bytes_per_sec.clone();
    let samples_per_sec_clone = samples_per_sec.clone();
    let raw_bytes_clone = raw_bytes.clone();
    let last_frame_clone = last_frame.clone();
    let recorder_clone = recorder.clone();

    let join_handle = thread::spawn(move || {
        if let Err(err) = run_serial_loop(
            monitor_ref,
            config,
            &thread_stop,
            &status_clone,
            &last_rx_clone,
            &bytes_per_sec_clone,
            &samples_per_sec_clone,
            &raw_bytes_clone,
            &last_frame_clone,
            command_rx,
            &recorder_clone,
        ) {
            let mut status = status_clone.lock().unwrap();
            *status = format!("错误: {err}");
        }
    });

    Ok(SerialThreadHandle::new(
        join_handle,
        stop_flag,
        status_text,
        last_rx_ms,
        bytes_per_sec,
        samples_per_sec,
        raw_bytes,
        last_frame,
        command_tx,
    ))
}

fn run_serial_loop(
    monitor_ref: Arc<Mutex<MeasurementWindow>>,
    config: SerialConfig,
    stop_flag: &AtomicBool,
    status_text: &Mutex<String>,
    last_rx_ms: &AtomicU64,
    bytes_per_sec: &AtomicU64,
    samples_per_sec: &AtomicU64,
    raw_bytes: &Mutex<VecDeque<u8>>,
    last_frame: &Mutex<String>,
    command_rx: Receiver<Vec<u8>>,
    recorder: &RecordingController,
) -> Result<()> {
    let mut port = serialport::new(&config.port_name, config.baud_rate)
        .timeout(Duration::from_millis(200))
        .open()
        .with_context(|| format!("打开串口 {} 失败", config.port_name))?;

    {
        let mut status = status_text.lock().unwrap();
        *status = format!(
            "已连接 {} @ {}",
            config.port_name, config.baud_rate
        );
    }

    let channel_count = config.channels.max(1) as usize;
    let bytes_per_sample = config.bytes_per_sample.clamp(1, 4) as usize;
    let frame_bytes = if config.parse_mode == SerialParseMode::Binary {
        channel_count
            .checked_mul(bytes_per_sample)
            .ok_or_else(|| anyhow!("通道数或每样本字节数过大"))?
    } else {
        0
    };
    if config.parse_mode == SerialParseMode::Binary && frame_bytes == 0 {
        return Err(anyhow!("无效的数据格式"));
    }

    let sample_rate = config.sample_rate_hz.max(1.0);
    let mut time_cursor = 0.0f64;
    let dt = 1.0 / sample_rate;
    let mut binary_pending: Vec<u8> = Vec::with_capacity(frame_bytes.max(1) * 8);
    let mut ascii_buffer = String::new();
    let mut ascii_pending: Vec<VecDeque<f64>> =
        (0..channel_count).map(|_| VecDeque::new()).collect();
    let mut read_buf = vec![0u8; 4096];

    let mut bytes_counter = 0u64;
    let mut samples_counter = 0u64;
    let mut last_rate_tick = Instant::now();

    loop {
        if stop_flag.load(Ordering::Relaxed) {
            break;
        }

        while let Ok(cmd) = command_rx.try_recv() {
            if cmd.is_empty() {
                continue;
            }
            if let Err(err) = port.write_all(&cmd) {
                let mut status = status_text.lock().unwrap();
                *status = format!("串口写入失败: {err}");
                return Err(anyhow!("串口写入失败: {err}"));
            }
        }

        match port.read(&mut read_buf) {
            Ok(0) => {}
            Ok(n) => {
                bytes_counter += n as u64;
                last_rx_ms.store(epoch_ms(), Ordering::Relaxed);
                if let Ok(mut buf) = raw_bytes.lock() {
                    let cap = RAW_BYTE_CAPACITY.max(1);
                    if n >= cap {
                        buf.clear();
                        buf.extend(read_buf[n - cap..n].iter().copied());
                    } else {
                        let total = buf.len() + n;
                        if total > cap {
                            let drop = total - cap;
                            let drain = drop.min(buf.len());
                            if drain > 0 {
                                buf.drain(0..drain);
                            }
                        }
                        buf.extend(read_buf[..n].iter().copied());
                    }
                }
                match config.parse_mode {
                    SerialParseMode::Binary => {
                        binary_pending.extend_from_slice(&read_buf[..n]);

                        let mut cursor = 0usize;
                        let mut samples: Vec<Vec<f64>> = Vec::new();
                        while binary_pending.len().saturating_sub(cursor) >= frame_bytes {
                            let mut row = Vec::with_capacity(channel_count);
                            for ch in 0..channel_count {
                                let offset = cursor + ch * bytes_per_sample;
                                let value = decode_sample(
                                    &binary_pending[offset..offset + bytes_per_sample],
                                    config.signed,
                                    config.little_endian,
                                );
                                row.push(value * config.scale);
                            }
                            cursor += frame_bytes;
                            samples.push(row);
                        }
                        if cursor > 0 {
                            binary_pending.drain(0..cursor);
                        }

                        if !samples.is_empty() {
                            samples_counter += samples.len() as u64;
                            if let Ok(mut guard) = monitor_ref.lock() {
                                for row in &samples {
                                    guard.add_row(time_cursor, row);
                                    time_cursor += dt;
                                }
                            }

                            if recorder.is_active() {
                                let mut lines = Vec::with_capacity(samples.len());
                                let mut line = String::new();
                                for row in samples {
                                    line.clear();
                                    for (idx, value) in row.iter().enumerate() {
                                        if idx > 0 {
                                            line.push(' ');
                                        }
                                        let _ = write!(&mut line, "{value:.6}");
                                    }
                                    lines.push(line.clone());
                                }
                                let _ = recorder.append_lines(&lines);
                            }
                        }
                    }
                    SerialParseMode::AsciiFrames => {
                        let chunk = match std::str::from_utf8(&read_buf[..n]) {
                            Ok(text) => text,
                            Err(_) => {
                                ascii_buffer.clear();
                                continue;
                            }
                        };
                        ascii_buffer.push_str(chunk);

                        if ascii_buffer.contains('#') {
                            let data = std::mem::take(&mut ascii_buffer);
                            let mut iter = data.split('#').peekable();
                            while let Some(part) = iter.next() {
                                if iter.peek().is_none() {
                                    ascii_buffer = part.to_string();
                                    break;
                                }
                                let trimmed = part.trim();
                                if trimmed.is_empty() {
                                    continue;
                                }
                                let numbers = extract_ints(trimmed);
                                if numbers.is_empty() {
                                    continue;
                                }
                                update_last_frame(last_frame, &numbers);
                                push_frame_samples(&numbers, &config, &mut ascii_pending);
                            }
                        }

                        let ready_len = ascii_pending
                            .iter()
                            .map(|buf| buf.len())
                            .min()
                            .unwrap_or(0);
                        if ready_len > 0 {
                            let recording_enabled = recorder.is_active();
                            let mut lines = if recording_enabled {
                                Vec::with_capacity(ready_len)
                            } else {
                                Vec::new()
                            };
                            let mut line = String::new();
                            if let Ok(mut guard) = monitor_ref.lock() {
                                for i in 0..ready_len {
                                    let mut values = vec![0.0f64; channel_count];
                                    for ch in 0..channel_count {
                                        values[ch] = ascii_pending[ch][i];
                                    }
                                    guard.add_row(time_cursor, &values);
                                    time_cursor += dt;
                                    if recording_enabled {
                                        line.clear();
                                        for (idx, value) in values.iter().enumerate() {
                                            if idx > 0 {
                                                line.push(' ');
                                            }
                                            let _ = write!(&mut line, "{value:.6}");
                                        }
                                        lines.push(line.clone());
                                    }
                                }
                            }
                            if recording_enabled {
                                let _ = recorder.append_lines(&lines);
                            }
                            for buf in ascii_pending.iter_mut() {
                                buf.drain(0..ready_len);
                            }
                            samples_counter += ready_len as u64;
                        }
                    }
                }
            }
            Err(err) if err.kind() == io::ErrorKind::TimedOut => {}
            Err(err) => return Err(anyhow!("串口读取失败: {err}")),
        }

        if last_rate_tick.elapsed() >= Duration::from_secs(1) {
            bytes_per_sec.store(bytes_counter, Ordering::Relaxed);
            samples_per_sec.store(samples_counter, Ordering::Relaxed);
            bytes_counter = 0;
            samples_counter = 0;
            last_rate_tick = Instant::now();
        }
    }

    Ok(())
}

fn decode_sample(bytes: &[u8], signed: bool, little_endian: bool) -> f64 {
    match bytes.len() {
        1 => {
            if signed {
                i8::from_le_bytes([bytes[0]]) as f64
            } else {
                bytes[0] as f64
            }
        }
        2 => {
            if signed {
                let v = if little_endian {
                    i16::from_le_bytes([bytes[0], bytes[1]])
                } else {
                    i16::from_be_bytes([bytes[0], bytes[1]])
                };
                v as f64
            } else {
                let v = if little_endian {
                    u16::from_le_bytes([bytes[0], bytes[1]])
                } else {
                    u16::from_be_bytes([bytes[0], bytes[1]])
                };
                v as f64
            }
        }
        3 => {
            let (b0, b1, b2) = if little_endian {
                (bytes[0], bytes[1], bytes[2])
            } else {
                (bytes[2], bytes[1], bytes[0])
            };
            if signed {
                let mut v = (b0 as i32) | ((b1 as i32) << 8) | ((b2 as i32) << 16);
                if (v & 0x0080_0000) != 0 {
                    v |= 0xff00_0000u32 as i32;
                }
                v as f64
            } else {
                let v = (b0 as u32) | ((b1 as u32) << 8) | ((b2 as u32) << 16);
                v as f64
            }
        }
        4 => {
            if signed {
                let v = if little_endian {
                    i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
                } else {
                    i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
                };
                v as f64
            } else {
                let v = if little_endian {
                    u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
                } else {
                    u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
                };
                v as f64
            }
        }
        _ => 0.0,
    }
}

fn extract_ints(text: &str) -> Vec<i32> {
    let mut nums = Vec::new();
    let mut sign = 1i32;
    let mut acc = 0i32;
    let mut in_num = false;
    let mut has_digit = false;

    for b in text.bytes() {
        if b == b'-' && !in_num {
            in_num = true;
            sign = -1;
            acc = 0;
            has_digit = false;
        } else if b.is_ascii_digit() {
            if !in_num {
                in_num = true;
                sign = 1;
                acc = 0;
            }
            acc = acc.saturating_mul(10).saturating_add((b - b'0') as i32);
            has_digit = true;
        } else {
            if in_num && has_digit {
                nums.push(sign * acc);
            }
            in_num = false;
            sign = 1;
            acc = 0;
            has_digit = false;
        }
    }

    if in_num && has_digit {
        nums.push(sign * acc);
    }

    nums
}

fn update_last_frame(target: &Mutex<String>, numbers: &[i32]) {
    let mut text = String::new();
    let preview_len = numbers.len().min(32);
    let _ = write!(&mut text, "len={} ", numbers.len());
    for (idx, value) in numbers.iter().take(preview_len).enumerate() {
        if idx > 0 {
            text.push(',');
        }
        let _ = write!(&mut text, "{value}");
    }
    if numbers.len() > preview_len {
        text.push_str(",...");
    }
    if let Ok(mut guard) = target.lock() {
        *guard = text;
    }
}

fn push_frame_samples(
    numbers: &[i32],
    config: &SerialConfig,
    pending: &mut [VecDeque<f64>],
) {
    if pending.is_empty() {
        return;
    }
    if config.frame_has_channel {
        if numbers.len() < 2 {
            return;
        }
        let channel_id = numbers[0];
        if channel_id <= 0 {
            return;
        }
        let idx = (channel_id - 1) as usize;
        if idx >= pending.len() {
            return;
        }
        for &value in &numbers[1..] {
            pending[idx].push_back(value as f64 * config.scale);
        }
    } else {
        for (i, &value) in numbers.iter().enumerate() {
            let idx = i % pending.len();
            pending[idx].push_back(value as f64 * config.scale);
        }
    }
}

fn epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
