use crate::measurements::MeasurementWindow;
use crate::recorder::RecordingController;
use anyhow::{anyhow, Context, Result};
use reqwest::blocking::Client;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use std::collections::HashMap;
use std::fmt::Write;
use std::io::{self, Read};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::debug;
use tracing::{error, warn};

const FRAME_HEADER_LEN: usize = 16;
const STREAM_READ_TIMEOUT: Duration = Duration::from_millis(500);

#[derive(Clone, Debug)]
pub enum ChannelDataType {
    Float32,
}

impl ChannelDataType {
    fn from_str(value: &str) -> Result<Self> {
        match value {
            "FLOAT32" => Ok(Self::Float32),
            other => Err(anyhow!("暂不支持的数据类型 {other}")),
        }
    }
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub struct ChannelMetadata {
    pub name: String,
    pub source: String,
    pub unit: Option<String>,
    pub offset: u32,
    pub data_type: ChannelDataType,
}

#[allow(dead_code)]
#[derive(Clone, Debug)]
pub struct MeasurementMetadata {
    pub measurement_id: u16,
    pub sampling_rate: f64,
    pub channels: Vec<ChannelMetadata>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SensorType {
    Charge,
    Iepe,
    Voltage,
}

impl SensorType {
    fn from_code(code: &str) -> Result<Self> {
        match code.trim() {
            "0" | "charge" => Ok(SensorType::Charge),
            "1" | "iepe" => Ok(SensorType::Iepe),
            "2" | "voltage" => Ok(SensorType::Voltage),
            other => Err(anyhow!("未知的传感器类型编码: {other}")),
        }
    }

    fn code_str(&self) -> &'static str {
        match self {
            SensorType::Charge => "0",
            SensorType::Iepe => "1",
            SensorType::Voltage => "2",
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            SensorType::Charge => "Charge",
            SensorType::Iepe => "IEPE",
            SensorType::Voltage => "Voltage",
        }
    }
}

#[derive(Clone, Debug)]
pub struct EnumOption {
    pub key: String,
    pub label: String,
}

#[derive(Clone, Debug)]
pub struct SensorTypeOption {
    pub sensor_type: SensorType,
    pub label: String,
}

#[derive(Clone, Debug)]
pub struct VoltageSettings {
    pub sensor_unit: String,
    pub sensitivity: f64,
    pub physical_unit: String,
    pub physical_range: f64,
    pub custom_unit: bool,
}

#[derive(Clone, Debug)]
pub struct IepeSettings {
    pub sensor_unit: String,
    pub sensitivity: f64,
    pub physical_unit: String,
    pub physical_range: f64,
    pub custom_unit: bool,
    pub const_current: String,
    pub const_current_options: Vec<EnumOption>,
}

#[derive(Clone, Debug)]
pub struct ChargeSettings {
    pub sensor_unit: String,
    pub sensitivity: f64,
    pub physical_unit: String,
    pub physical_range: f64,
    pub custom_unit: bool,
}

#[derive(Clone, Debug)]
pub struct ChannelSettings {
    pub index: u8,
    pub enabled: bool,
    pub name: String,
    pub sensor_type: SensorType,
    pub sensor_type_options: Vec<SensorTypeOption>,
    pub voltage: VoltageSettings,
    pub iepe: IepeSettings,
    pub charge: ChargeSettings,
}

#[derive(Clone, Debug)]
pub struct ChannelApplyRequest {
    pub index: u8,
    pub enabled: bool,
    pub name: String,
    pub sensor_type: SensorType,
    pub voltage: VoltageSettings,
    pub iepe: IepeSettings,
    pub charge: ChargeSettings,
}

pub struct KislerSourceConfig {
    pub base_url: url::Url,
    pub host: String,
    pub measurement_id: u16,
    pub scans_per_frame: Option<u32>,
    pub metadata: MeasurementMetadata,
    pub recorder: Arc<RecordingController>,
    pub scales: Vec<f64>,
}

impl KislerSourceConfig {
    pub fn new(
        base_url: url::Url,
        measurement_id: u16,
        recorder: Arc<RecordingController>,
        metadata: MeasurementMetadata,
        scans_per_frame: Option<u32>,
        scales: Vec<f64>,
    ) -> Result<Self> {
        let host = base_url
            .host_str()
            .ok_or_else(|| anyhow!("设备地址缺少主机名"))?
            .to_string();
        Ok(Self {
            base_url,
            host,
            measurement_id,
            scans_per_frame,
            metadata,
            recorder,
            scales,
        })
    }
}

pub struct KislerThreadHandle {
    join_handle: Option<thread::JoinHandle<()>>,
    pub stop_flag: Arc<AtomicBool>,
    pub connected: Arc<AtomicBool>,
    pub status_text: Arc<Mutex<String>>,
    pub last_sample_ms: Arc<AtomicU64>,
}

impl KislerThreadHandle {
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

impl Drop for KislerThreadHandle {
    fn drop(&mut self) {
        self.stop();
    }
}

pub fn fetch_measurement_metadata(
    base_url: &url::Url,
    measurement_id: u16,
) -> Result<MeasurementMetadata> {
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()
        .context("构造 HTTP 客户端失败")?;
    let rest = RestClient::with_client(base_url.clone(), client);

    let response: MetadataResponse = rest.post_json(
        "/api/daq/measurement/metadata/get",
        serde_json::json!({ "measurementId": measurement_id }),
    )?;
    ensure_success(response.result, "measurement/metadata/get")?;
    let metadata = response
        .metadata
        .ok_or_else(|| anyhow!("设备未返回测量元数据"))?;

    let (measurement_id, provider) = if let Some(id) = metadata.measurement_id {
        let provider = metadata
            .signal_provider
            .ok_or_else(|| anyhow!("响应缺少 signalProvider"))?;
        (id, provider)
    } else if let Some(measurement) = metadata.measurement {
        (measurement.measurement_id, measurement.signal_provider)
    } else {
        return Err(anyhow!("响应中缺少 measurementId 信息"));
    };

    let mut channels = provider
        .signals
        .into_iter()
        .map(ChannelMetadata::try_from)
        .collect::<Result<Vec<_>>>()?;
    channels.sort_by_key(|channel| channel.offset);

    Ok(MeasurementMetadata {
        measurement_id,
        sampling_rate: provider.sampling_rate,
        channels,
    })
}

pub fn fetch_sampling_rate_options(base_url: &url::Url) -> Result<Vec<EnumOption>> {
    let rest = RestClient::new(base_url.clone())?;
    let values = rest.param_get(&["/daq/samplingRate.enum".to_string()])?;
    let raw = values
        .get("/daq/samplingRate.enum")
        .cloned()
        .unwrap_or_default();
    Ok(parse_enum_pairs(&raw))
}

pub fn set_parameters(base_url: &url::Url, params: Vec<(String, String)>) -> Result<()> {
    if params.is_empty() {
        return Ok(());
    }
    let rest = RestClient::new(base_url.clone())?;
    rest.param_set(params)
}

pub fn set_sampling_rate(base_url: &url::Url, sampling_rate: u32) -> Result<()> {
    if sampling_rate == 0 {
        return Err(anyhow!("采样率必须大于 0"));
    }
    let rest = RestClient::new(base_url.clone())?;
    rest.param_set(vec![(
        "/daq/samplingRate".to_string(),
        sampling_rate.to_string(),
    )])
}

pub fn fetch_channel_settings(
    base_url: &url::Url,
    channel_count: u8,
) -> Result<Vec<ChannelSettings>> {
    let rest = RestClient::new(base_url.clone())?;
    let mut requests = Vec::new();

    for idx in 1..=channel_count {
        let base = format!("/measChannel/{idx}");
        requests.extend([
            format!("{base}/daq/enabled"),
            format!("{base}/name"),
            format!("{base}/sensor/type/selected"),
            format!("{base}/sensor/type/selected.enum"),
            format!("{base}/sensor/type/voltage/sensorUnit"),
            format!("{base}/sensor/type/voltage/sensitivity"),
            format!("{base}/sensor/type/voltage/physicalUnit"),
            format!("{base}/sensor/type/voltage/physicalRange"),
            format!("{base}/sensor/type/voltage/customUnit"),
            format!("{base}/sensor/type/iepe/sensorUnit"),
            format!("{base}/sensor/type/iepe/sensitivity"),
            format!("{base}/sensor/type/iepe/physicalUnit"),
            format!("{base}/sensor/type/iepe/physicalRange"),
            format!("{base}/sensor/type/iepe/customUnit"),
            format!("{base}/sensor/type/iepe/constCurrent"),
            format!("{base}/sensor/type/iepe/constCurrent.enum"),
            format!("{base}/sensor/type/charge/sensorUnit"),
            format!("{base}/sensor/type/charge/sensitivity"),
            format!("{base}/sensor/type/charge/physicalUnit"),
            format!("{base}/sensor/type/charge/physicalRange"),
            format!("{base}/sensor/type/charge/customUnit"),
        ]);
    }

    let values = rest.param_get(&requests)?;
    let mut result = Vec::new();

    for idx in 1..=channel_count {
        let base = format!("/measChannel/{idx}");
        let enabled = parse_bool(values.get(&format!("{base}/daq/enabled"))).unwrap_or(false);
        let name = values
            .get(&format!("{base}/name"))
            .cloned()
            .unwrap_or_else(|| format!("Channel{idx}"));

        let sensor_type_options = parse_sensor_type_enum(
            values
                .get(&format!("{base}/sensor/type/selected.enum"))
                .map(String::as_str)
                .unwrap_or(""),
        );
        let selected_raw = values
            .get(&format!("{base}/sensor/type/selected"))
            .cloned()
            .unwrap_or_else(|| "2".to_string());
        let sensor_type = SensorType::from_code(&selected_raw)?;

        let voltage = VoltageSettings {
            sensor_unit: values
                .get(&format!("{base}/sensor/type/voltage/sensorUnit"))
                .cloned()
                .unwrap_or_else(|| "V/V".to_string()),
            sensitivity: parse_f64(values.get(&format!("{base}/sensor/type/voltage/sensitivity")))
                .unwrap_or(1.0),
            physical_unit: values
                .get(&format!("{base}/sensor/type/voltage/physicalUnit"))
                .cloned()
                .unwrap_or_else(|| "V".to_string()),
            physical_range: parse_f64(
                values.get(&format!("{base}/sensor/type/voltage/physicalRange")),
            )
            .unwrap_or(10.0),
            custom_unit: parse_bool(values.get(&format!("{base}/sensor/type/voltage/customUnit")))
                .unwrap_or(false),
        };

        let iepe = IepeSettings {
            sensor_unit: values
                .get(&format!("{base}/sensor/type/iepe/sensorUnit"))
                .cloned()
                .unwrap_or_else(|| "mV/g".to_string()),
            sensitivity: parse_f64(values.get(&format!("{base}/sensor/type/iepe/sensitivity")))
                .unwrap_or(100.0),
            physical_unit: values
                .get(&format!("{base}/sensor/type/iepe/physicalUnit"))
                .cloned()
                .unwrap_or_else(|| "g".to_string()),
            physical_range: parse_f64(
                values.get(&format!("{base}/sensor/type/iepe/physicalRange")),
            )
            .unwrap_or(500.0),
            custom_unit: parse_bool(values.get(&format!("{base}/sensor/type/iepe/customUnit")))
                .unwrap_or(false),
            const_current: values
                .get(&format!("{base}/sensor/type/iepe/constCurrent"))
                .cloned()
                .unwrap_or_else(|| "0".to_string()),
            const_current_options: parse_enum_pairs(
                values
                    .get(&format!("{base}/sensor/type/iepe/constCurrent.enum"))
                    .map(String::as_str)
                    .unwrap_or(""),
            ),
        };

        let charge = ChargeSettings {
            sensor_unit: values
                .get(&format!("{base}/sensor/type/charge/sensorUnit"))
                .cloned()
                .unwrap_or_else(|| "pC/N".to_string()),
            sensitivity: parse_f64(values.get(&format!("{base}/sensor/type/charge/sensitivity")))
                .unwrap_or(1.0),
            physical_unit: values
                .get(&format!("{base}/sensor/type/charge/physicalUnit"))
                .cloned()
                .unwrap_or_else(|| "N".to_string()),
            physical_range: parse_f64(
                values.get(&format!("{base}/sensor/type/charge/physicalRange")),
            )
            .unwrap_or(1000.0),
            custom_unit: parse_bool(values.get(&format!("{base}/sensor/type/charge/customUnit")))
                .unwrap_or(false),
        };

        result.push(ChannelSettings {
            index: idx,
            enabled,
            name,
            sensor_type,
            sensor_type_options,
            voltage,
            iepe,
            charge,
        });
    }

    Ok(result)
}

pub fn apply_channel_settings(base_url: &url::Url, request: ChannelApplyRequest) -> Result<()> {
    let rest = RestClient::new(base_url.clone())?;
    let base = format!("/measChannel/{}", request.index);
    let mut params = Vec::new();

    params.push((
        format!("{base}/daq/enabled"),
        bool_to_string(request.enabled),
    ));
    params.push((format!("{base}/name"), request.name.clone()));
    params.push((
        format!("{base}/sensor/type/selected"),
        request.sensor_type.code_str().to_string(),
    ));

    match request.sensor_type {
        SensorType::Voltage => {
            params.push((
                format!("{base}/sensor/type/voltage/customUnit"),
                bool_to_string(request.voltage.custom_unit),
            ));
            params.push((
                format!("{base}/sensor/type/voltage/sensorUnit"),
                request.voltage.sensor_unit.clone(),
            ));
            params.push((
                format!("{base}/sensor/type/voltage/sensitivity"),
                request.voltage.sensitivity.to_string(),
            ));
            params.push((
                format!("{base}/sensor/type/voltage/physicalUnit"),
                request.voltage.physical_unit.clone(),
            ));
            params.push((
                format!("{base}/sensor/type/voltage/physicalRange"),
                request.voltage.physical_range.to_string(),
            ));
        }
        SensorType::Iepe => {
            params.push((
                format!("{base}/sensor/type/iepe/customUnit"),
                bool_to_string(request.iepe.custom_unit),
            ));
            params.push((
                format!("{base}/sensor/type/iepe/sensorUnit"),
                request.iepe.sensor_unit.clone(),
            ));
            params.push((
                format!("{base}/sensor/type/iepe/sensitivity"),
                request.iepe.sensitivity.to_string(),
            ));
            params.push((
                format!("{base}/sensor/type/iepe/physicalUnit"),
                request.iepe.physical_unit.clone(),
            ));
            params.push((
                format!("{base}/sensor/type/iepe/physicalRange"),
                request.iepe.physical_range.to_string(),
            ));
            params.push((
                format!("{base}/sensor/type/iepe/constCurrent"),
                request.iepe.const_current.clone(),
            ));
        }
        SensorType::Charge => {
            params.push((
                format!("{base}/sensor/type/charge/customUnit"),
                bool_to_string(request.charge.custom_unit),
            ));
            params.push((
                format!("{base}/sensor/type/charge/sensorUnit"),
                request.charge.sensor_unit.clone(),
            ));
            params.push((
                format!("{base}/sensor/type/charge/sensitivity"),
                request.charge.sensitivity.to_string(),
            ));
            params.push((
                format!("{base}/sensor/type/charge/physicalUnit"),
                request.charge.physical_unit.clone(),
            ));
            params.push((
                format!("{base}/sensor/type/charge/physicalRange"),
                request.charge.physical_range.to_string(),
            ));
        }
    }

    rest.param_set(params)
}

pub fn spawn_kisler_thread(
    monitor_ref: Arc<Mutex<MeasurementWindow>>,
    config: KislerSourceConfig,
) -> Result<KislerThreadHandle> {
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
            config,
            &thread_stop,
            &thread_connected,
            &status_clone,
            &last_sample_clone,
        ) {
            error!("Kistler 流读取失败: {err:#}");
            let mut status = status_clone.lock().unwrap();
            *status = format!("错误: {err}");
        }
    });

    Ok(KislerThreadHandle::new(
        join_handle,
        stop_flag,
        connected,
        status_text,
        last_sample_ms,
    ))
}

fn run_stream_loop(
    monitor_ref: Arc<Mutex<MeasurementWindow>>,
    config: KislerSourceConfig,
    stop_flag: &AtomicBool,
    connected: &AtomicBool,
    status_text: &Mutex<String>,
    last_sample_ms: &AtomicU64,
) -> Result<()> {
    let rest = RestClient::new(config.base_url.clone())?;
    let channel_count = config.metadata.channels.len();
    if channel_count == 0 {
        return Err(anyhow!("未配置任何通道"));
    }

    {
        let mut status = status_text.lock().unwrap();
        *status = "注册流客户端...".into();
    }

    let client_id = rest.register_client()?;

    {
        let mut status = status_text.lock().unwrap();
        *status = "打开流端口...".into();
    }

    let stream = rest.open_stream(&client_id, config.measurement_id, config.scans_per_frame)?;

    let address = format!("{}:{}", config.host, stream.port);
    {
        let mut status = status_text.lock().unwrap();
        *status = format!("连接数据端口 {}...", address);
    }

    let mut socket =
        TcpStream::connect(&address).with_context(|| format!("连接数据端口 {address} 失败"))?;
    socket
        .set_read_timeout(Some(STREAM_READ_TIMEOUT))
        .context("配置读取超时失败")?;

    {
        let mut status = status_text.lock().unwrap();
        *status = "启动测量...".into();
    }
    rest.start_measurement(config.measurement_id)?;

    connected.store(true, Ordering::Relaxed);
    {
        let mut status = status_text.lock().unwrap();
        *status = format!(
            "采集中 (stream {}, 端口 {}, 通道 {})",
            stream.stream_id, stream.port, channel_count
        );
    }

    let mut endian = None;
    let mut base_timestamp: Option<f64> = None;
    let mut status_updated = false;
    let mut values_buffer = vec![0.0_f64; channel_count];

    while !stop_flag.load(Ordering::Relaxed) {
        let mut header = [0u8; FRAME_HEADER_LEN];
        match read_exact_checked(&mut socket, &mut header, stop_flag) {
            Ok(true) => {}
            Ok(false) => break,
            Err(err) => {
                return Err(anyhow!("读取帧头失败: {err}"));
            }
        }

        let header_endian = match endian {
            Some(value) => value,
            None => detect_endianness(&header)?,
        };
        endian = Some(header_endian);

        let frame = FrameHeader::parse(&header, header_endian)?;
        if frame.measurement_id != config.measurement_id {
            warn!(
                "收到测量 ID {} 的帧，与期望 {} 不符",
                frame.measurement_id, config.measurement_id
            );
        }

        if frame.size < FRAME_HEADER_LEN as u32 {
            return Err(anyhow!("帧声明大小 {} 小于头部长度", frame.size));
        }

        let payload_len = (frame.size as usize) - FRAME_HEADER_LEN;
        let mut payload = vec![0u8; payload_len];
        match read_exact_checked(&mut socket, &mut payload, stop_flag) {
            Ok(true) => {}
            Ok(false) => break,
            Err(err) => {
                return Err(anyhow!("读取帧数据失败: {err}"));
            }
        }

        match frame.frame_type {
            FrameType::Data => {
                process_data_frame(
                    &payload,
                    header_endian,
                    &config.metadata,
                    &mut base_timestamp,
                    &monitor_ref,
                    &mut values_buffer,
                    last_sample_ms,
                    &config.scales,
                    config.recorder.as_ref(),
                )?;

                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|duration| duration.as_secs_f64())
                    .unwrap_or_default();
                debug!(
                    frame_type = ?frame.frame_type,
                    payload_bytes = payload_len,
                    samples = payload_len / 4,
                    now,
                    "数据帧已处理"
                );

                if !status_updated {
                    if let Some(spf) = detect_scans_per_frame(payload.len(), channel_count) {
                        let mut status = status_text.lock().unwrap();
                        *status = format!("采集中: {} 通道 × {} scans/frame", channel_count, spf);
                        status_updated = true;
                    }
                }
            }
            FrameType::Event => {
                let description = describe_event_frame(&payload, header_endian);
                warn!("Kistler 事件: {description}");
                let mut status = status_text.lock().unwrap();
                *status = format!("事件: {description}");
            }
        }
    }

    connected.store(false, Ordering::Relaxed);

    {
        let mut status = status_text.lock().unwrap();
        *status = "停止测量...".into();
    }
    if let Err(err) = rest.stop_measurement(config.measurement_id) {
        warn!("停止测量失败: {err:#}");
    }

    {
        let mut status = status_text.lock().unwrap();
        *status = "关闭流端口...".into();
    }
    if let Err(err) = rest.close_stream(&client_id, stream.stream_id) {
        warn!("关闭流失败: {err:#}");
    }
    if let Err(err) = rest.unregister_client(&client_id) {
        warn!("注销流客户端失败: {err:#}");
    }

    {
        let mut status = status_text.lock().unwrap();
        *status = "已停止".into();
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum FrameType {
    Event,
    Data,
}

struct FrameHeader {
    _version: u16,
    frame_type: FrameType,
    size: u32,
    _sequence: u32,
    measurement_id: u16,
    _subtype: u16,
}

impl FrameHeader {
    fn parse(buffer: &[u8; FRAME_HEADER_LEN], endian: Endianness) -> Result<Self> {
        let version = endian.read_u16(&buffer[0..2]);
        let frame_type_raw = endian.read_u16(&buffer[2..4]);
        let size = endian.read_u32(&buffer[4..8]);
        let sequence = endian.read_u32(&buffer[8..12]);
        let measurement_id = endian.read_u16(&buffer[12..14]);
        let subtype = endian.read_u16(&buffer[14..16]);

        let frame_type = match frame_type_raw {
            0 => FrameType::Event,
            1 => FrameType::Data,
            other => return Err(anyhow!("未知帧类型 {}", other)),
        };

        Ok(Self {
            _version: version,
            frame_type,
            size,
            _sequence: sequence,
            measurement_id,
            _subtype: subtype,
        })
    }
}

#[derive(Clone, Copy)]
enum Endianness {
    Little,
    Big,
}

impl Endianness {
    fn read_u16(&self, bytes: &[u8]) -> u16 {
        match self {
            Endianness::Little => u16::from_le_bytes(bytes.try_into().unwrap()),
            Endianness::Big => u16::from_be_bytes(bytes.try_into().unwrap()),
        }
    }

    fn read_u32(&self, bytes: &[u8]) -> u32 {
        match self {
            Endianness::Little => u32::from_le_bytes(bytes.try_into().unwrap()),
            Endianness::Big => u32::from_be_bytes(bytes.try_into().unwrap()),
        }
    }

    fn read_u64(&self, bytes: &[u8]) -> u64 {
        match self {
            Endianness::Little => u64::from_le_bytes(bytes.try_into().unwrap()),
            Endianness::Big => u64::from_be_bytes(bytes.try_into().unwrap()),
        }
    }

    fn read_f32(&self, bytes: &[u8]) -> f32 {
        let bits = self.read_u32(bytes);
        f32::from_bits(bits)
    }
}

fn detect_endianness(header: &[u8; FRAME_HEADER_LEN]) -> Result<Endianness> {
    let le_version = u16::from_le_bytes([header[0], header[1]]);
    if le_version == 1 {
        return Ok(Endianness::Little);
    }
    let be_version = u16::from_be_bytes([header[0], header[1]]);
    if be_version == 1 {
        return Ok(Endianness::Big);
    }
    Err(anyhow!(
        "无法识别帧头版本 (前两个字节: {:02x} {:02x})",
        header[0],
        header[1]
    ))
}

fn detect_scans_per_frame(payload_len: usize, channel_count: usize) -> Option<usize> {
    if payload_len < 12 || channel_count == 0 {
        return None;
    }
    let data_bytes = payload_len - 12;
    let samples = data_bytes / 4;
    if samples == 0 || samples % channel_count != 0 {
        return None;
    }
    Some(samples / channel_count)
}

fn process_data_frame(
    payload: &[u8],
    endian: Endianness,
    metadata: &MeasurementMetadata,
    base_timestamp: &mut Option<f64>,
    monitor_ref: &Arc<Mutex<MeasurementWindow>>,
    values_buffer: &mut [f64],
    last_sample_ms: &AtomicU64,
    scales: &[f64],
    recorder: &RecordingController,
) -> Result<()> {
    if payload.len() < 12 {
        return Err(anyhow!("数据帧长度不足"));
    }

    let seconds = endian.read_u64(&payload[0..8]);
    let nanos = endian.read_u32(&payload[8..12]);
    let timestamp = seconds as f64 + (nanos as f64) / 1_000_000_000.0;
    let data = &payload[12..];
    if data.len() % 4 != 0 {
        return Err(anyhow!(
            "数据帧 payload 长度 {} 不是 4 的整数倍",
            data.len()
        ));
    }

    let channel_count = metadata.channels.len();
    if channel_count == 0 {
        return Err(anyhow!("无有效通道"));
    }

    let total_samples = data.len() / 4;
    if total_samples % channel_count != 0 {
        return Err(anyhow!(
            "数据帧样本数量 {} 无法整除通道数 {}",
            total_samples,
            channel_count
        ));
    }
    let scans_per_frame = total_samples / channel_count;

    if base_timestamp.is_none() {
        *base_timestamp = Some(timestamp);
    }
    let base = base_timestamp.unwrap();

    let sampling_rate = metadata.sampling_rate;
    if sampling_rate <= 0.0 {
        return Err(anyhow!("无效的采样率 {}", sampling_rate));
    }

    let mut cursor = 0;
    let recording_enabled = recorder.is_active();
    let mut lines = if recording_enabled {
        Vec::with_capacity(scans_per_frame)
    } else {
        Vec::new()
    };

    let mut guard_opt = monitor_ref.lock().ok();
    for scan in 0..scans_per_frame {
        for idx in 0..channel_count {
            let data_slice = &data[cursor..cursor + 4];
            let raw_value = match metadata.channels[idx].data_type {
                ChannelDataType::Float32 => endian.read_f32(data_slice) as f64,
            };
            cursor += 4;
            let factor = scales.get(idx).copied().unwrap_or(1.0);
            values_buffer[idx] = raw_value * factor;
        }
        let x = timestamp - base + (scan as f64) / sampling_rate;
        if let Some(ref mut guard) = guard_opt {
            guard.add_row(x, values_buffer);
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

    if recording_enabled {
        recorder.append_lines(&lines)?;
    }

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or_default();
    last_sample_ms.store(now_ms, Ordering::Relaxed);

    Ok(())
}

fn describe_event_frame(payload: &[u8], endian: Endianness) -> String {
    if payload.len() < 4 {
        return "事件帧长度不足".into();
    }
    let level = payload[0];
    let facility = payload[1];
    let code = endian.read_u16(&payload[2..4]);
    format!("level={level} facility={facility} code={code}")
}

fn parse_bool(value: Option<&String>) -> Option<bool> {
    value.and_then(|v| match v.trim() {
        "1" | "true" | "TRUE" => Some(true),
        "0" | "false" | "FALSE" => Some(false),
        _ => None,
    })
}

fn bool_to_string(flag: bool) -> String {
    if flag { "1" } else { "0" }.to_string()
}

fn parse_f64(value: Option<&String>) -> Option<f64> {
    value
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
        .and_then(|v| v.parse::<f64>().ok())
}

fn parse_enum_pairs(raw: &str) -> Vec<EnumOption> {
    if raw.trim().is_empty() {
        return Vec::new();
    }

    raw.split(';')
        .filter_map(|entry| {
            let mut parts = entry.splitn(2, ':');
            let key = parts.next()?.trim();
            let label = parts.next().unwrap_or("").trim();
            if key.is_empty() {
                None
            } else {
                Some(EnumOption {
                    key: key.to_string(),
                    label: if label.is_empty() {
                        key.to_string()
                    } else {
                        label.to_string()
                    },
                })
            }
        })
        .collect()
}

fn parse_sensor_type_enum(raw: &str) -> Vec<SensorTypeOption> {
    let options = parse_enum_pairs(raw);
    if options.is_empty() {
        return vec![
            SensorTypeOption {
                sensor_type: SensorType::Charge,
                label: "Charge".to_string(),
            },
            SensorTypeOption {
                sensor_type: SensorType::Iepe,
                label: "IEPE".to_string(),
            },
            SensorTypeOption {
                sensor_type: SensorType::Voltage,
                label: "Voltage".to_string(),
            },
        ];
    }

    options
        .into_iter()
        .filter_map(|opt| {
            let sensor_type = SensorType::from_code(&opt.key).ok()?;
            Some(SensorTypeOption {
                sensor_type,
                label: opt.label,
            })
        })
        .collect()
}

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

struct RestClient {
    client: Client,
    base_url: url::Url,
}

impl RestClient {
    fn new(base_url: url::Url) -> Result<Self> {
        let client = Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .context("构造 HTTP 客户端失败")?;
        Ok(Self::with_client(base_url, client))
    }

    fn with_client(base_url: url::Url, client: Client) -> Self {
        Self { client, base_url }
    }

    fn post_json<T: DeserializeOwned>(&self, path: &str, body: serde_json::Value) -> Result<T> {
        let url = self.base_url.join(path)?;
        let response = self.client.post(url).json(&body).send()?;
        let status = response.status();
        let bytes = response.bytes()?;
        if !status.is_success() {
            let text = String::from_utf8_lossy(&bytes);
            return Err(anyhow!("调用 {} 失败 ({}): {}", path, status, text));
        }

        serde_json::from_slice(&bytes).map_err(|err| {
            let text = String::from_utf8_lossy(&bytes);
            anyhow!("解析 {} 响应失败: {} (body={})", path, err, text)
        })
    }

    fn param_get(&self, paths: &[String]) -> Result<HashMap<String, String>> {
        if paths.is_empty() {
            return Ok(HashMap::new());
        }
        let response: ParamGetResponse =
            self.post_json("/api/param/get", serde_json::json!({ "params": paths }))?;
        ensure_success(response.result, "param/get")?;

        let mut map = HashMap::new();
        if let Some(params) = response.params {
            for entry in params {
                map.insert(entry.name, entry.value.unwrap_or_default());
            }
        }
        Ok(map)
    }

    fn param_set(&self, params: Vec<(String, String)>) -> Result<()> {
        if params.is_empty() {
            return Ok(());
        }
        let payload_params: Vec<_> = params
            .into_iter()
            .map(|(name, value)| serde_json::json!({ "name": name, "value": value }))
            .collect();
        let response: ParamSetResponse = self.post_json(
            "/api/param/set",
            serde_json::json!({ "params": payload_params }),
        )?;
        ensure_success(response.result, "param/set")
    }

    fn register_client(&self) -> Result<String> {
        let response: RegisterResponse =
            self.post_json("/api/daq/stream/register", serde_json::json!({}))?;
        ensure_success(response.result, "stream/register")?;
        response
            .client_id
            .ok_or_else(|| anyhow!("服务器未返回 clientId"))
    }

    fn unregister_client(&self, client_id: &str) -> Result<()> {
        let response: GenericResponse = self.post_json(
            "/api/daq/stream/unregister",
            serde_json::json!({ "clientId": client_id }),
        )?;
        ensure_success(response.result, "stream/unregister")
    }

    fn open_stream(
        &self,
        client_id: &str,
        measurement_id: u16,
        scans_per_frame: Option<u32>,
    ) -> Result<OpenStreamResponse> {
        let mut measurement = serde_json::json!({ "measurementId": measurement_id });
        if let Some(spf) = scans_per_frame {
            measurement["scansPerFrame"] = serde_json::json!(spf);
        }

        let payload = serde_json::json!({
            "clientId": client_id,
            "measurements": [measurement],
        });
        let response: OpenStreamResponse = self.post_json("/api/daq/stream/open", payload)?;
        ensure_success(response.result, "stream/open")?;
        if response.port == 0 {
            return Err(anyhow!("stream/open 返回了无效端口 0"));
        }
        Ok(response)
    }

    fn close_stream(&self, client_id: &str, stream_id: u32) -> Result<()> {
        let response: GenericResponse = self.post_json(
            "/api/daq/stream/close",
            serde_json::json!({ "clientId": client_id, "streamId": stream_id }),
        )?;
        ensure_success(response.result, "stream/close")
    }

    fn start_measurement(&self, measurement_id: u16) -> Result<()> {
        let response: GenericResponse = self.post_json(
            "/api/daq/measurement/start",
            serde_json::json!({ "measurementId": measurement_id }),
        )?;
        ensure_success(response.result, "measurement/start")
    }

    fn stop_measurement(&self, measurement_id: u16) -> Result<()> {
        let response: GenericResponse = self.post_json(
            "/api/daq/measurement/stop",
            serde_json::json!({ "measurementId": measurement_id }),
        )?;
        ensure_success(response.result, "measurement/stop")
    }
}

#[derive(Deserialize)]
struct GenericResponse {
    result: i32,
}

#[derive(Deserialize)]
struct ParamGetResponse {
    params: Option<Vec<ParamEntry>>,
    result: i32,
}

#[derive(Deserialize)]
struct ParamSetResponse {
    result: i32,
    #[serde(default)]
    _however: Option<Vec<ParamEntry>>,
}

#[derive(Deserialize)]
struct ParamEntry {
    name: String,
    value: Option<String>,
}

#[derive(Deserialize)]
struct RegisterResponse {
    result: i32,
    #[serde(rename = "clientId")]
    client_id: Option<String>,
}

#[derive(Deserialize)]
struct OpenStreamResponse {
    result: i32,
    port: u16,
    #[serde(rename = "streamId")]
    stream_id: u32,
}

#[derive(Deserialize)]
struct MetadataResponse {
    result: i32,
    metadata: Option<MetadataBody>,
}

#[derive(Deserialize)]
struct MetadataBody {
    #[serde(rename = "measurementId")]
    measurement_id: Option<u16>,
    #[serde(rename = "measurement")]
    measurement: Option<MetadataMeasurement>,
    #[serde(rename = "signalProvider")]
    signal_provider: Option<SignalProvider>,
}

#[derive(Deserialize)]
struct MetadataMeasurement {
    #[serde(rename = "measurementId")]
    measurement_id: u16,
    #[serde(rename = "signalProvider")]
    signal_provider: SignalProvider,
}
#[derive(Deserialize)]
struct SignalProvider {
    #[serde(rename = "samplingRate")]
    sampling_rate: f64,
    signals: Vec<MetadataSignal>,
}

#[derive(Deserialize)]
struct MetadataSignal {
    name: String,
    source: String,
    unit: Option<String>,
    offset: u32,
    #[serde(rename = "dataType")]
    data_type: String,
}

impl TryFrom<MetadataSignal> for ChannelMetadata {
    type Error = anyhow::Error;

    fn try_from(value: MetadataSignal) -> Result<Self> {
        Ok(ChannelMetadata {
            name: value.name,
            source: value.source,
            unit: value.unit,
            offset: value.offset,
            data_type: ChannelDataType::from_str(&value.data_type)?,
        })
    }
}

fn ensure_success(result: i32, api: &str) -> Result<()> {
    if result == 0 {
        Ok(())
    } else {
        Err(anyhow!("{api} 返回错误码 {result}"))
    }
}
