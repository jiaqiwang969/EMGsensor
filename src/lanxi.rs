use crate::measurements::MeasurementWindow;
use crate::recorder::RecordingController;
use anyhow::{anyhow, Context, Result};
use reqwest::blocking::Client;
use serde::Deserialize;
use std::collections::HashMap;
use std::fmt::Write;
use std::io::{self, Read};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{error, warn};

const WEBXI_HEADER_LEN: usize = 28;
const STREAM_READ_TIMEOUT: Duration = Duration::from_millis(500);

#[derive(Clone, Copy, Debug)]
pub struct LanxiConfig {
    pub enabled_channels: u8,
    /// 期望采样率 (Hz); 为 None 时使用模块默认的第一个支持值
    pub sample_rate_hz: Option<f64>,
}

pub struct LanxiSourceConfig {
    pub base_url: url::Url,
    pub host: String,
    pub recorder: Arc<RecordingController>,
    pub config: LanxiConfig,
}

pub struct LanxiThreadHandle {
    join_handle: Option<thread::JoinHandle<()>>,
    pub stop_flag: Arc<AtomicBool>,
    pub connected: Arc<AtomicBool>,
    pub status_text: Arc<Mutex<String>>,
    pub last_sample_ms: Arc<AtomicU64>,
}

impl LanxiThreadHandle {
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

impl Drop for LanxiThreadHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Spawn background thread that configures the LAN-XI module and starts
/// streaming Web-XI data into the shared MeasurementWindow.
pub fn spawn_lanxi_thread(
    monitor_ref: Arc<Mutex<MeasurementWindow>>,
    source: LanxiSourceConfig,
) -> Result<LanxiThreadHandle> {
    let stop_flag = Arc::new(AtomicBool::new(false));
    let connected = Arc::new(AtomicBool::new(false));
    let status_text = Arc::new(Mutex::new(String::from("连接中...")));
    let last_sample_ms = Arc::new(AtomicU64::new(0));

    let thread_stop = stop_flag.clone();
    let thread_connected = connected.clone();
    let status_clone = status_text.clone();
    let last_sample_clone = last_sample_ms.clone();

    let join_handle = thread::spawn(move || {
        if let Err(err) = run_stream_loop(
            monitor_ref,
            source,
            &thread_stop,
            &thread_connected,
            &status_clone,
            &last_sample_clone,
        ) {
            error!("LAN-XI 流读取失败: {err:#}");
            let mut status = status_clone.lock().unwrap();
            *status = format!("错误: {err}");
        }
    });

    Ok(LanxiThreadHandle::new(
        join_handle,
        stop_flag,
        connected,
        status_text,
        last_sample_ms,
    ))
}

fn run_stream_loop(
    monitor_ref: Arc<Mutex<MeasurementWindow>>,
    source: LanxiSourceConfig,
    stop_flag: &AtomicBool,
    connected: &AtomicBool,
    status_text: &Mutex<String>,
    last_sample_ms: &AtomicU64,
) -> Result<()> {
    // 使用相对较长的超时时间, 因为 /rest/rec/channels/input 在某些固件上处理 JSON 可能较慢。
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(60))
        .build()
        .context("构造 HTTP 客户端失败")?;
    let rest = RestClient::with_client(source.base_url.clone(), client);

    // 尝试清理可能残留的 Recorder 状态, 避免上一次异常退出导致
    // 模块停留在 RecorderStreaming / RecorderRecording 中。
    let _ = rest.stop_measurements();
    let _ = rest.finish();
    let _ = rest.close_recorder();

    {
        let mut status = status_text.lock().unwrap();
        *status = "读取模块信息...".into();
    }
    let module_info = rest.get_module_info()?;

    {
        let mut status = status_text.lock().unwrap();
        *status = "打开 Recorder...".into();
    }
    if module_info.module_state != "RecorderOpened" {
        rest.open_recorder()?;
    }

    {
        let mut status = status_text.lock().unwrap();
        *status = "创建配置...".into();
    }
    rest.create_configuration()?;

    {
        let mut status = status_text.lock().unwrap();
        *status = "配置输入通道...".into();
    }
    let enabled_channels = source.config.enabled_channels.max(1);
    // 选择采样率: 如用户指定则选取与之最接近的 supportedSampleRates 值, 否则用第一个。
    let supported = &module_info.supported_sample_rates;
    let mut chosen = supported
        .get(0)
        .copied()
        .unwrap_or(65_536);
    if let Some(requested) = source.config.sample_rate_hz {
        if !supported.is_empty() {
            let req = requested.max(1.0);
            chosen = *supported
                .iter()
                .min_by_key(|&&sr| {
                    let diff = (sr as f64 - req).abs();
                    // 映射到整数便于比较
                    (diff * 1.0).round() as i64
                })
                .unwrap();
        }
    }
    let sample_rate = chosen as f64;
    // 配置输入通道: 仅根据 enabled_channels 打开前 N 个通道, 其余禁用。
    rest.configure_input_channels(enabled_channels, sample_rate)?;

    {
        let mut status = status_text.lock().unwrap();
        *status = "启动测量...".into();
    }
    rest.start_measurements()?;

    {
        let mut status = status_text.lock().unwrap();
        *status = "获取流端口...".into();
    }
    let tcp_port = rest.get_stream_port()?;

    let address = format!("{}:{}", source.host, tcp_port);
    {
        let mut status = status_text.lock().unwrap();
        *status = format!("连接数据端口 {}...", address);
    }

    // 有些固件在启动测量后需要一点时间才会在该端口开始监听, 因此这里做一个简短重试。
    let mut socket = None;
    for attempt in 0..10 {
        match TcpStream::connect(&address) {
            Ok(s) => {
                socket = Some(s);
                break;
            }
            Err(err) => {
                if attempt == 9 {
                    return Err(anyhow!("连接数据端口 {address} 失败: {err}"));
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    }

    let mut socket = socket.expect("socket must be Some after retry loop");
    socket
        .set_read_timeout(Some(STREAM_READ_TIMEOUT))
        .context("配置读取超时失败")?;

    connected.store(true, Ordering::Relaxed);
    {
        let mut status = status_text.lock().unwrap();
        *status = format!(
            "采集中 (端口 {}, 通道 {}, 采样率 {:.0} Hz)",
            tcp_port, enabled_channels, sample_rate
        );
    }

    let mut parser = WebXiParser::new(enabled_channels as usize, sample_rate, monitor_ref);
    // 调试: 打印前若干条 Web-XI 消息的基本信息
    let mut debug_msg_count: u64 = 0;

    while !stop_flag.load(Ordering::Relaxed) {
        let mut header = [0u8; WEBXI_HEADER_LEN];
        match read_exact_checked(&mut socket, &mut header, stop_flag) {
            Ok(true) => {}
            Ok(false) => break,
            Err(err) => {
                return Err(anyhow!("读取 Web-XI 头失败: {err}"));
            }
        }

        if &header[0..2] != b"BK" {
            return Err(anyhow!(
                "无效的 Web-XI magic: {:02x} {:02x}",
                header[0],
                header[1]
            ));
        }

        let message_type = u16::from_le_bytes([header[4], header[5]]);
        let length = u32::from_le_bytes([
            header[24], header[25], header[26], header[27],
        ]) as usize;

        let mut payload = vec![0u8; length];
        match read_exact_checked(&mut socket, &mut payload, stop_flag) {
            Ok(true) => {}
            Ok(false) => break,
            Err(err) => {
                return Err(anyhow!("读取 Web-XI 内容失败: {err}"));
            }
        }

        debug_msg_count += 1;
        if debug_msg_count <= 20 {
            println!(
                "[LANXI] msg#{:02} type={} len={}",
                debug_msg_count,
                message_type,
                payload.len()
            );
            if message_type == 1 {
                let show = payload.len().min(32);
                println!(
                    "         SignalData first {} bytes: {:02x?}",
                    show,
                    &payload[..show]
                );
            } else if message_type == 8 {
                let show = payload.len().min(32);
                println!(
                    "         Interpretation first {} bytes: {:02x?}",
                    show,
                    &payload[..show]
                );
            }
        }

        match message_type {
            1 => {
                parser.process_signal_data(&payload, &source.recorder)?;
            }
            8 => {
                parser.process_interpretation(&payload)?;
            }
            2 => {
                // DataQuality, 仅记录日志
                warn!("收到 DataQuality 消息, 长度 {}", payload.len());
            }
            _ => {
                // 其他类型暂不处理
            }
        }

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_millis() as u64)
            .unwrap_or_default();
        last_sample_ms.store(now_ms, Ordering::Relaxed);
    }

    connected.store(false, Ordering::Relaxed);
    {
        let mut status = status_text.lock().unwrap();
        *status = "停止测量...".into();
    }
    let _ = rest.stop_measurements();
    let _ = rest.finish();
    let _ = rest.close_recorder();

    Ok(())
}

fn read_exact_checked(
    stream: &mut TcpStream,
    buffer: &mut [u8],
    stop_flag: &AtomicBool,
) -> io::Result<bool> {
    let mut offset = 0;
    while offset < buffer.len() {
        match stream.read(&mut buffer[offset..]) {
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "流已关闭",
                ))
            }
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

struct RestClient {
    client: Client,
    base_url: url::Url,
}

impl RestClient {
    fn with_client(base_url: url::Url, client: Client) -> Self {
        Self { client, base_url }
    }

    fn get_module_info(&self) -> Result<ModuleInfo> {
        let url = self.base_url.join("rest/rec/module/info")?;
        let response = self.client.get(url).send()?;
        let status = response.status();
        let bytes = response.bytes()?;
        if !status.is_success() {
            let text = String::from_utf8_lossy(&bytes);
            return Err(anyhow!("获取 module/info 失败 ({}): {}", status, text));
        }
        let info: ModuleInfo = serde_json::from_slice(&bytes)
            .map_err(|err| anyhow!("解析 module/info 失败: {err}"))?;
        Ok(info)
    }

    fn open_recorder(&self) -> Result<()> {
        let url = self.base_url.join("rest/rec/open")?;
        let body = serde_json::json!({
            "performTransducerDetection": true,
            "singleModule": true
        });
        let response = self.client.put(url).json(&body).send()?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().unwrap_or_default();
            return Err(anyhow!("打开 Recorder 失败 ({}): {}", status, text));
        }
        Ok(())
    }

    fn create_configuration(&self) -> Result<()> {
        let url = self.base_url.join("rest/rec/create")?;
        let response = self.client.put(url).send()?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().unwrap_or_default();
            return Err(anyhow!("创建配置失败 ({}): {}", status, text));
        }
        Ok(())
    }

    fn configure_input_channels(&self, enabled_channels: u8, sample_rate: f64) -> Result<()> {
        let url_get = self.base_url.join("rest/rec/channels/input/default")?;
        let mut cfg: serde_json::Value = self.client.get(url_get).send()?.json()?;

        let channels = cfg
            .get_mut("channels")
            .and_then(|v| v.as_array_mut())
            .ok_or_else(|| anyhow!("默认配置中缺少 channels 字段"))?;

        let bandwidth_label = sample_rate_to_bandwidth(sample_rate as u32);

        for (idx, ch) in channels.iter_mut().enumerate() {
            let ch_index = (idx as u8) + 1;
            let enable = ch_index <= enabled_channels;
            ch["enabled"] = serde_json::Value::Bool(enable);
            if enable {
                ch["destinations"] = serde_json::json!(["socket"]);
                ch["bandwidth"] =
                    serde_json::Value::String(bandwidth_label.to_string());

                // 针对当前使用的 4533-B IEPE 加速度计, 为启用的通道:
                // 1) 打开 CCLD 供电
                // 2) 选择合适的高通滤波
                // 3) 写入传感器灵敏度和单位, 使 Interpretation / ScaleFactor 正确
                ch["ccld"] = serde_json::Value::Bool(true);
                if ch.get("filter").is_some() {
                    ch["filter"] =
                        serde_json::Value::String("0.7 Hz".to_string());
                }

                if let Some(transducer) =
                    ch.get_mut("transducer").and_then(|v| v.as_object_mut())
                {
                    transducer.insert(
                        "requiresCcld".to_string(),
                        serde_json::Value::Bool(true),
                    );
                    transducer.insert(
                        "requires200V".to_string(),
                        serde_json::Value::Bool(false),
                    );
                    if let Some(num) = serde_json::Number::from_f64(0.001) {
                        transducer.insert(
                            "sensitivity".to_string(),
                            serde_json::Value::Number(num),
                        );
                    }
                    transducer.insert(
                        "unit".to_string(),
                        serde_json::Value::String("m/s^2".to_string()),
                    );

                    if let Some(t_type) =
                        transducer.get_mut("type").and_then(|v| v.as_object_mut())
                    {
                        t_type.insert(
                            "model".to_string(),
                            serde_json::Value::String("B".to_string()),
                        );
                        t_type.insert(
                            "number".to_string(),
                            serde_json::Value::String("4533".to_string()),
                        );
                        t_type.insert(
                            "prefix".to_string(),
                            serde_json::Value::String(String::new()),
                        );
                        t_type.insert(
                            "variant".to_string(),
                            serde_json::Value::String("B".to_string()),
                        );
                    }
                }
            } else {
                ch["enabled"] = serde_json::Value::Bool(false);
            }
        }

        cfg["recordingMode"] = serde_json::Value::String("Single".to_string());
        cfg["fileFormat"] = serde_json::Value::String("wav".to_string());

        let url_put = self.base_url.join("rest/rec/channels/input")?;
        let response = self.client.put(url_put).json(&cfg).send()?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().unwrap_or_default();
            return Err(anyhow!("配置输入通道失败 ({}): {}", status, text));
        }
        Ok(())
    }

    fn get_stream_port(&self) -> Result<u16> {
        #[derive(Deserialize)]
        struct PortBody {
            #[serde(rename = "tcpPort")]
            tcp_port: u16,
        }

        let url = self.base_url.join("rest/rec/destination/socket")?;
        let response = self.client.get(url).send()?;
        let status = response.status();
        let bytes = response.bytes()?;
        if !status.is_success() {
            let text = String::from_utf8_lossy(&bytes);
            return Err(anyhow!("获取目的端口失败 ({}): {}", status, text));
        }
        let body: PortBody = serde_json::from_slice(&bytes)
            .map_err(|err| anyhow!("解析目的端口失败: {err}"))?;
        Ok(body.tcp_port)
    }

    fn start_measurements(&self) -> Result<()> {
        let url = self.base_url.join("rest/rec/measurements")?;
        let response = self.client.post(url).send()?;
        let status = response.status();
        if !status.is_success() {
            let text = response.text().unwrap_or_default();
            return Err(anyhow!("启动测量失败 ({}): {}", status, text));
        }
        Ok(())
    }

    fn stop_measurements(&self) -> Result<()> {
        let url = self.base_url.join("rest/rec/measurements/stop")?;
        let response = self.client.put(url).send()?;
        let status = response.status();
        if status.is_success() {
            Ok(())
        } else {
            let text = response.text().unwrap_or_default();
            Err(anyhow!("停止测量失败 ({}): {}", status, text))
        }
    }

    fn finish(&self) -> Result<()> {
        let url = self.base_url.join("rest/rec/finish")?;
        let response = self.client.put(url).send()?;
        let status = response.status();
        if status.is_success() {
            Ok(())
        } else {
            let text = response.text().unwrap_or_default();
            Err(anyhow!("finish 失败 ({}): {}", status, text))
        }
    }

    fn close_recorder(&self) -> Result<()> {
        let url = self.base_url.join("rest/rec/close")?;
        let response = self.client.put(url).send()?;
        let status = response.status();
        if status.is_success() {
            Ok(())
        } else {
            let text = response.text().unwrap_or_default();
            Err(anyhow!("关闭 Recorder 失败 ({}): {}", status, text))
        }
    }
}

#[derive(Deserialize)]
struct ModuleInfo {
    #[serde(rename = "moduleState")]
    module_state: String,
    #[serde(rename = "numberOfInputChannels")]
    number_of_input_channels: u32,
    #[serde(rename = "supportedSampleRates")]
    supported_sample_rates: Vec<u32>,
}

fn sample_rate_to_bandwidth(sample_rate: u32) -> &'static str {
    match sample_rate {
        128 => "50 Hz",
        256 => "100 Hz",
        512 => "200 Hz",
        1024 => "400 Hz",
        2048 => "800 Hz",
        4096 => "1.6 kHz",
        8192 => "3.2 kHz",
        16_384 => "6.4 kHz",
        32_768 => "12.8 kHz",
        65_536 => "25.6 kHz",
        131_072 => "51.2 kHz",
        262_144 => "102.4 kHz",
        524_288 => "204.8 kHz",
        _ => "25.6 kHz",
    }
}

#[derive(Clone, Copy, Debug)]
enum ContentDataType {
    Byte,
    Int16,
    Int24,
    Int32,
    Int64,
    Float32,
    Float64,
}

#[derive(Clone, Debug)]
struct SignalDescriptor {
    data_type: Option<ContentDataType>,
    scale_factor: f64,
    offset: f64,
    unit: Option<String>,
    channel_index: Option<usize>,
}

struct WebXiParser {
    channel_count: usize,
    sample_rate: f64,
    time: f64,
    descriptors: HashMap<i16, SignalDescriptor>,
    // 每个通道的待输出样本缓冲; 只有当所有通道都有样本时才整体输出一行,
    // 避免出现“通道交替显示”的错觉。
    pending: Vec<Vec<f64>>,
    next_channel_index: usize,
    monitor_ref: Arc<Mutex<MeasurementWindow>>,
    debug_frames: u64,
}

impl WebXiParser {
    fn new(channel_count: usize, sample_rate: f64, monitor_ref: Arc<Mutex<MeasurementWindow>>) -> Self {
        Self {
            channel_count: channel_count.max(1),
            sample_rate: sample_rate.max(1.0),
            time: 0.0,
            descriptors: HashMap::new(),
            pending: vec![Vec::new(); channel_count.max(1)],
            next_channel_index: 0,
            monitor_ref,
            debug_frames: 0,
        }
    }

    fn ensure_descriptor(&mut self, signal_id: i16) -> &mut SignalDescriptor {
        self.descriptors.entry(signal_id).or_insert_with(|| SignalDescriptor {
            data_type: None,
            scale_factor: 1.0,
            offset: 0.0,
            unit: None,
            channel_index: None,
        })
    }

    fn process_interpretation(&mut self, payload: &[u8]) -> Result<()> {
        let mut pos = 0usize;
        while pos + 8 <= payload.len() {
            let signal_id = i16::from_le_bytes([payload[pos], payload[pos + 1]]);
            let descriptor_type = i16::from_le_bytes([payload[pos + 2], payload[pos + 3]]);
            let _reserved = i16::from_le_bytes([payload[pos + 4], payload[pos + 5]]);
            let value_len = u16::from_le_bytes([payload[pos + 6], payload[pos + 7]]) as usize;
            pos += 8;
            if pos + value_len > payload.len() {
                break;
            }
            let value_bytes = &payload[pos..pos + value_len];
            pos += value_len;
            let pad = (4 - (value_len % 4)) % 4;
            if pos + pad <= payload.len() {
                pos += pad;
            }

            let descriptor = self.ensure_descriptor(signal_id);

            match descriptor_type {
                1 => {
                    // DataType -> ContentDataType enum (Int16)
                    if value_bytes.len() >= 2 {
                        let code = i16::from_le_bytes([value_bytes[0], value_bytes[1]]);
                        descriptor.data_type = match code {
                            1 => Some(ContentDataType::Byte),
                            2 => Some(ContentDataType::Int16),
                            3 => Some(ContentDataType::Int24),
                            4 => Some(ContentDataType::Int32),
                            5 => Some(ContentDataType::Int64),
                            6 => Some(ContentDataType::Float32),
                            7 => Some(ContentDataType::Float64),
                            _ => None,
                        };
                    }
                }
                2 => {
                    // ScaleFactor: Float64
                    if value_bytes.len() >= 8 {
                        let bits = u64::from_le_bytes(value_bytes[0..8].try_into().unwrap());
                        descriptor.scale_factor = f64::from_bits(bits);
                    }
                }
                3 => {
                    // Offset: Float64
                    if value_bytes.len() >= 8 {
                        let bits = u64::from_le_bytes(value_bytes[0..8].try_into().unwrap());
                        descriptor.offset = f64::from_bits(bits);
                    }
                }
                5 => {
                    // Unit: UTF-8 string (Int16 length + bytes)
                    if value_bytes.len() >= 2 {
                        let len = u16::from_le_bytes([value_bytes[0], value_bytes[1]]) as usize;
                        if 2 + len <= value_bytes.len() {
                            if let Ok(text) =
                                std::str::from_utf8(&value_bytes[2..2 + len])
                            {
                                descriptor.unit = Some(text.to_string());
                            }
                        }
                    }
                }
                _ => {
                    // 其它描述符暂时忽略
                }
            }
        }
        Ok(())
    }

    fn assign_channel_index(&mut self, signal_id: i16) -> Option<usize> {
        // 优先按照 “SignalId == 物理通道号” 的约定映射:
        // 对于模拟输入通道, 单模块情况下 SignalId 通常等于通道号 (1-based)。
        if signal_id >= 1 && (signal_id as usize) <= self.channel_count {
            let idx = (signal_id - 1) as usize;
            let desc = self.ensure_descriptor(signal_id);
            desc.channel_index.get_or_insert(idx);
            return Some(idx);
        }

        // 对于其它信号 (例如 CAN / 辅助信号), 退回到顺序分配。
        if let Some(existing) = self
            .descriptors
            .get(&signal_id)
            .and_then(|d| d.channel_index)
        {
            return Some(existing);
        }
        let current = self.next_channel_index;
        if current >= self.channel_count {
            return None;
        }
        let idx = current;
        self.next_channel_index = current + 1;
        let desc = self.ensure_descriptor(signal_id);
        desc.channel_index = Some(idx);
        Some(idx)
    }

    fn process_signal_data(&mut self, payload: &[u8], recorder: &RecordingController) -> Result<()> {
        if payload.len() < 4 {
            return Err(anyhow!("SignalData 长度不足"));
        }

        let mut offset = 0usize;
        let number_of_signals = i16::from_le_bytes([payload[offset], payload[offset + 1]]);
        offset += 2;
        let _reserved = i16::from_le_bytes([payload[offset], payload[offset + 1]]);
        offset += 2;

        if number_of_signals <= 0 {
            return Ok(());
        }

        for _ in 0..number_of_signals {
            if offset + 4 > payload.len() {
                break;
            }
            let signal_id = i16::from_le_bytes([payload[offset], payload[offset + 1]]);
            offset += 2;
            let number_of_values =
                i16::from_le_bytes([payload[offset], payload[offset + 1]]) as i32;
            offset += 2;

            if number_of_values <= 0 {
                continue;
            }

            let desc = self.ensure_descriptor(signal_id).clone();
            let Some(data_type) = desc.data_type else {
                // 未收到该信号的解释信息, 只能跳过
                // 但仍需推进 offset
                let elem_size = 4usize;
                let bytes_to_skip = (number_of_values as usize) * elem_size;
                if offset + bytes_to_skip > payload.len() {
                    break;
                }
                offset += bytes_to_skip;
                continue;
            };

            let Some(channel_index) = self.assign_channel_index(signal_id) else {
                // 超出 UI 支持的通道数, 跳过
                let elem_size = data_type_size(data_type);
                let bytes_to_skip = (number_of_values as usize) * elem_size;
                if offset + bytes_to_skip > payload.len() {
                    break;
                }
                offset += bytes_to_skip;
                continue;
            };

            let elem_size = data_type_size(data_type);
            let needed = (number_of_values as usize) * elem_size;
            if offset + needed > payload.len() {
                break;
            }

            let values_slice = &payload[offset..offset + needed];
            offset += needed;

            let mut cursor = 0usize;
            for _ in 0..number_of_values {
                let raw = decode_value(data_type, &values_slice[cursor..cursor + elem_size]);
                cursor += elem_size;
                let corrected = desc.scale_factor * raw + desc.offset;
                self.pending[channel_index].push(corrected);
            }

            // 调试: 打印前几帧的原始值与修正后的值
            if self.debug_frames < 5 {
                let preview = self.pending[channel_index]
                    .iter()
                    .take(4)
                    .copied()
                    .collect::<Vec<_>>();
                println!(
                    "[LANXI] debug frame {} signal {} data_type {:?} scale={} offset={} first_corrected={:?}",
                    self.debug_frames,
                    signal_id,
                    data_type,
                    desc.scale_factor,
                    desc.offset,
                    preview
                );
            }
        }

        self.debug_frames += 1;

        // 计算当前所有通道都准备好的样本数; 只有当所有通道都有样本时才整体输出,
        // 这样可以保证多通道在时间轴上严格对齐, 不会出现交替显示的问题。
        let ready_len = self
            .pending
            .iter()
            .map(|v| v.len())
            .min()
            .unwrap_or(0);
        if ready_len == 0 {
            return Ok(());
        }

        let mut sample_line = String::new();
        let recording_enabled = recorder.is_active();
        let mut lines = if recording_enabled {
            Vec::with_capacity(ready_len)
        } else {
            Vec::new()
        };

        if let Ok(mut guard) = self.monitor_ref.lock() {
            for i in 0..ready_len {
                let mut values = vec![0.0f64; self.channel_count];
                for ch in 0..self.channel_count {
                    // ready_len 取的是所有通道 pending.len() 的最小值, 这里索引必然有效。
                    values[ch] = self.pending[ch][i];
                }

                let x = self.time;
                self.time += 1.0 / self.sample_rate;
                guard.add_row(x, &values);

                if recording_enabled {
                    sample_line.clear();
                    for (idx, value) in values.iter().enumerate() {
                        if idx > 0 {
                            sample_line.push(' ');
                        }
                        let _ = write!(&mut sample_line, "{value:.6}");
                    }
                    lines.push(sample_line.clone());
                }
            }
        }

        if recording_enabled {
            recorder.append_lines(&lines)?;
        }

        // 移除已经输出的样本, 为下一批数据腾出空间。
        for buf in self.pending.iter_mut() {
            if ready_len > 0 {
                buf.drain(0..ready_len);
            }
        }

        Ok(())
    }
}

fn data_type_size(dt: ContentDataType) -> usize {
    match dt {
        ContentDataType::Byte => 1,
        ContentDataType::Int16 => 2,
        ContentDataType::Int24 => 3,
        ContentDataType::Int32 => 4,
        ContentDataType::Int64 => 8,
        ContentDataType::Float32 => 4,
        ContentDataType::Float64 => 8,
    }
}

fn decode_value(dt: ContentDataType, bytes: &[u8]) -> f64 {
    match dt {
        ContentDataType::Byte => bytes[0] as f64,
        ContentDataType::Int16 => {
            let v = i16::from_le_bytes(bytes[0..2].try_into().unwrap());
            v as f64
        }
        ContentDataType::Int24 => {
            // 24-bit 有符号整数, 小端编码: [LSB, mid, MSB]
            let mut v: i32 = (bytes[0] as i32)
                | ((bytes[1] as i32) << 8)
                | ((bytes[2] as i32) << 16);
            // 如果最高 bit(位 23) 为 1, 执行符号扩展
            if (v & 0x0080_0000) != 0 {
                v |= 0xff00_0000u32 as i32;
            }
            // Web‑XI 文档第 7 章: 样本数据是“normalized in signed 24-bit two's complement (Q23)”。
            // 即 full‑scale ≈ ±1.0; 这里返回归一化后的值, 后续再乘以 ScaleFactor。
            const Q23_SCALE: f64 = 8_388_608.0; // 2^23
            (v as f64) / Q23_SCALE
        }
        ContentDataType::Int32 => {
            let v = i32::from_le_bytes(bytes[0..4].try_into().unwrap());
            v as f64
        }
        ContentDataType::Int64 => {
            let v = i64::from_le_bytes(bytes[0..8].try_into().unwrap());
            v as f64
        }
        ContentDataType::Float32 => {
            let v = f32::from_le_bytes(bytes[0..4].try_into().unwrap());
            v as f64
        }
        ContentDataType::Float64 => {
            let v = f64::from_le_bytes(bytes[0..8].try_into().unwrap());
            v
        }
    }
}
