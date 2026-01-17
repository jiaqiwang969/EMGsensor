//! 肌电传感器串口数据源模块
//! 波特率: 921600, 8N1

use crate::measurements::MeasurementWindow;
use crate::recorder::RecordingController;
use anyhow::{anyhow, Result};
use std::io::Read;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{error, info, warn};

const BAUD_RATE: u32 = 921_600;
const SERIAL_TIMEOUT_MS: u64 = 100;

#[derive(Clone, Debug)]
pub struct EmgConfig {
    /// 串口名称，如 /dev/cu.usbserial-xxxx
    pub port_name: String,
    /// 数据解析格式
    pub data_format: DataFormat,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum DataFormat {
    /// 原始字节流，每个样本是一个字节 (0-255)
    RawByte,
    /// 原始字节流，每个样本是 2 字节小端 (int16)
    RawInt16Le,
    /// 原始字节流，每个样本是 2 字节大端 (int16)
    RawInt16Be,
    /// 文本行格式，每行一个数值
    TextLine,
    /// 自动检测
    Auto,
}

pub struct EmgSourceConfig {
    pub config: EmgConfig,
    pub recorder: Arc<RecordingController>,
}

pub struct EmgThreadHandle {
    join_handle: Option<thread::JoinHandle<()>>,
    pub stop_flag: Arc<AtomicBool>,
    pub connected: Arc<AtomicBool>,
    pub status_text: Arc<Mutex<String>>,
    pub last_sample_ms: Arc<AtomicU64>,
}

impl EmgThreadHandle {
    fn new(
        join_handle: thread::JoinHandle<()>,
        stop_flag: Arc<AtomicBool>,
        connected: Arc<AtomicBool>,
        status_text: Arc<Mutex<String>>,
        last_sample_ms: Arc<AtomicU64>,
    ) -> Self {
        Self {
            join_handle: Some(join_handle),
            stop_flag,
            connected,
            status_text,
            last_sample_ms,
        }
    }

    pub fn stop(&mut self) {
        self.stop_flag.store(true, Ordering::Relaxed);
        if let Some(handle) = self.join_handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for EmgThreadHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// 列出可用的串口
pub fn list_serial_ports() -> Vec<String> {
    match serialport::available_ports() {
        Ok(ports) => ports.into_iter().map(|p| p.port_name).collect(),
        Err(_) => Vec::new(),
    }
}

/// 启动后台线程读取串口数据
pub fn spawn_emg_thread(
    monitor_ref: Arc<Mutex<MeasurementWindow>>,
    source: EmgSourceConfig,
) -> Result<EmgThreadHandle> {
    let stop_flag = Arc::new(AtomicBool::new(false));
    let connected = Arc::new(AtomicBool::new(false));
    let status_text = Arc::new(Mutex::new(String::from("连接中...")));
    let last_sample_ms = Arc::new(AtomicU64::new(0));

    let thread_stop = stop_flag.clone();
    let thread_connected = connected.clone();
    let status_clone = status_text.clone();
    let last_sample_clone = last_sample_ms.clone();

    let join_handle = thread::spawn(move || {
        if let Err(err) = run_serial_loop(
            monitor_ref,
            source,
            &thread_stop,
            &thread_connected,
            &status_clone,
            &last_sample_clone,
        ) {
            error!("串口读取失败: {err:#}");
            let mut status = status_clone.lock().unwrap();
            *status = format!("错误: {err}");
        }
    });

    Ok(EmgThreadHandle::new(
        join_handle,
        stop_flag,
        connected,
        status_text,
        last_sample_ms,
    ))
}

fn run_serial_loop(
    monitor_ref: Arc<Mutex<MeasurementWindow>>,
    source: EmgSourceConfig,
    stop_flag: &AtomicBool,
    connected: &AtomicBool,
    status_text: &Mutex<String>,
    last_sample_ms: &AtomicU64,
) -> Result<()> {
    let port_name = &source.config.port_name;

    {
        let mut status = status_text.lock().unwrap();
        *status = format!("打开串口 {}...", port_name);
    }

    let mut port = serialport::new(port_name, BAUD_RATE)
        .timeout(Duration::from_millis(SERIAL_TIMEOUT_MS))
        .open()
        .map_err(|e| anyhow!("无法打开串口 {}: {}", port_name, e))?;

    // 尝试设置缓冲区大小 (macOS 可能不支持)
    if let Err(e) = port.set_baud_rate(BAUD_RATE) {
        warn!("设置波特率失败: {}", e);
    }

    connected.store(true, Ordering::Relaxed);
    {
        let mut status = status_text.lock().unwrap();
        *status = format!("采集中 ({} @ {} baud)", port_name, BAUD_RATE);
    }
    info!("串口已打开: {} @ {} baud", port_name, BAUD_RATE);

    let mut parser = EmgParser::new(source.config.data_format, monitor_ref);
    let mut buffer = [0u8; 4096];

    while !stop_flag.load(Ordering::Relaxed) {
        match port.read(&mut buffer) {
            Ok(0) => {
                // 无数据
                continue;
            }
            Ok(n) => {
                parser.process_data(&buffer[..n], &source.recorder)?;

                let now_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_millis() as u64)
                    .unwrap_or_default();
                last_sample_ms.store(now_ms, Ordering::Relaxed);
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::TimedOut => {
                // 超时，继续循环
                continue;
            }
            Err(e) => {
                return Err(anyhow!("读取串口失败: {}", e));
            }
        }
    }

    connected.store(false, Ordering::Relaxed);
    {
        let mut status = status_text.lock().unwrap();
        *status = "串口已关闭".to_string();
    }

    Ok(())
}

struct EmgParser {
    data_format: DataFormat,
    detected_format: Option<DataFormat>,
    monitor_ref: Arc<Mutex<MeasurementWindow>>,
    time: f64,
    sample_rate: f64,
    // 文本行解析缓冲
    text_buffer: String,
    // 二进制解析缓冲
    binary_buffer: Vec<u8>,
    // 调试计数
    debug_count: u64,
}

impl EmgParser {
    fn new(data_format: DataFormat, monitor_ref: Arc<Mutex<MeasurementWindow>>) -> Self {
        // 假设采样率约 1000 Hz，后续可根据实际数据调整
        Self {
            data_format,
            detected_format: None,
            monitor_ref,
            time: 0.0,
            sample_rate: 1000.0,
            text_buffer: String::new(),
            binary_buffer: Vec::new(),
            debug_count: 0,
        }
    }

    fn process_data(&mut self, data: &[u8], recorder: &RecordingController) -> Result<()> {
        // 调试输出前几次数据
        if self.debug_count < 10 {
            let hex_preview: String = data.iter().take(32).map(|b| format!("{:02x} ", b)).collect();
            info!("[EMG] 收到 {} 字节: {}", data.len(), hex_preview);
            self.debug_count += 1;
        }

        let format = self.detected_format.unwrap_or(self.data_format);

        match format {
            DataFormat::Auto => {
                // 尝试检测格式
                self.detect_and_process(data, recorder)
            }
            DataFormat::TextLine => {
                self.process_text_lines(data, recorder)
            }
            DataFormat::RawByte => {
                self.process_raw_bytes(data, recorder)
            }
            DataFormat::RawInt16Le => {
                self.process_raw_int16(data, recorder, true)
            }
            DataFormat::RawInt16Be => {
                self.process_raw_int16(data, recorder, false)
            }
        }
    }

    fn detect_and_process(&mut self, data: &[u8], recorder: &RecordingController) -> Result<()> {
        // 简单检测：如果大部分是可打印 ASCII，则认为是文本
        let printable_count = data.iter().filter(|&&b| b >= 0x20 && b < 0x7f || b == b'\n' || b == b'\r').count();
        let is_text = printable_count > data.len() * 8 / 10;

        if is_text {
            self.detected_format = Some(DataFormat::TextLine);
            info!("[EMG] 检测到文本格式");
            self.process_text_lines(data, recorder)
        } else {
            // 默认使用原始字节
            self.detected_format = Some(DataFormat::RawByte);
            info!("[EMG] 检测到二进制格式 (RawByte)");
            self.process_raw_bytes(data, recorder)
        }
    }

    fn process_text_lines(&mut self, data: &[u8], recorder: &RecordingController) -> Result<()> {
        // 将数据追加到缓冲区
        if let Ok(text) = std::str::from_utf8(data) {
            self.text_buffer.push_str(text);
        } else {
            // 非 UTF-8，跳过
            return Ok(());
        }

        // 按行解析
        let mut values = Vec::new();
        while let Some(newline_pos) = self.text_buffer.find('\n') {
            let line = &self.text_buffer[..newline_pos];
            let line = line.trim();

            if !line.is_empty() {
                // 尝试解析为数值
                if let Ok(val) = line.parse::<f64>() {
                    values.push(val);
                } else if let Some(val) = parse_possible_number(line) {
                    values.push(val);
                }
            }

            self.text_buffer = self.text_buffer[newline_pos + 1..].to_string();
        }

        // 输出解析到的值
        self.output_samples(&values, recorder)
    }

    fn process_raw_bytes(&mut self, data: &[u8], recorder: &RecordingController) -> Result<()> {
        // 每个字节是一个样本 (0-255)
        let values: Vec<f64> = data.iter().map(|&b| b as f64).collect();
        self.output_samples(&values, recorder)
    }

    fn process_raw_int16(&mut self, data: &[u8], recorder: &RecordingController, little_endian: bool) -> Result<()> {
        self.binary_buffer.extend_from_slice(data);

        let mut values = Vec::new();
        while self.binary_buffer.len() >= 2 {
            let bytes: [u8; 2] = [self.binary_buffer[0], self.binary_buffer[1]];
            let val = if little_endian {
                i16::from_le_bytes(bytes)
            } else {
                i16::from_be_bytes(bytes)
            };
            values.push(val as f64);
            self.binary_buffer.drain(0..2);
        }

        self.output_samples(&values, recorder)
    }

    fn output_samples(&mut self, values: &[f64], recorder: &RecordingController) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }

        let recording_enabled = recorder.is_active();
        let mut lines = if recording_enabled {
            Vec::with_capacity(values.len())
        } else {
            Vec::new()
        };

        if let Ok(mut guard) = self.monitor_ref.lock() {
            for &val in values {
                let x = self.time;
                self.time += 1.0 / self.sample_rate;

                // 单通道数据
                guard.add_row(x, &[val]);

                if recording_enabled {
                    lines.push(format!("{:.6}", val));
                }
            }
        }

        if recording_enabled {
            recorder.append_lines(&lines)?;
        }

        Ok(())
    }
}

/// 尝试从字符串中提取数值
fn parse_possible_number(s: &str) -> Option<f64> {
    // 移除非数字字符前缀
    let s = s.trim();

    // 尝试直接解析
    if let Ok(v) = s.parse::<f64>() {
        return Some(v);
    }

    // 尝试只提取数字部分
    let numeric: String = s.chars()
        .filter(|c| c.is_ascii_digit() || *c == '.' || *c == '-' || *c == '+')
        .collect();

    numeric.parse::<f64>().ok()
}
