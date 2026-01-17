mod measurements;
mod recorder;
mod serial_stream;

use crate::measurements::MeasurementWindow;
use crate::recorder::RecordingController;
use crate::serial_stream::{
    list_serial_ports, spawn_serial_thread, SerialConfig, SerialParseMode, SerialThreadHandle,
};
use clap::Parser;
use eframe::egui::{self, Color32};
use serde::{Deserialize, Serialize};
use std::fmt::Write;
use std::fs;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;
use std::time::Duration;
use std::time::UNIX_EPOCH;
use tracing::{info, warn};

const MIN_POINTS_PER_CHANNEL: usize = 200;
const USER_CONFIG_FILE: &str = "serial_value_plot.json";

#[derive(Parser, Debug)]
#[clap(author, version, about)]
struct Args {
    /// 串口设备路径 (如 /dev/cu.usbmodemxxxx)
    #[clap(long, default_value = "")]
    port: String,

    /// 波特率
    #[clap(long, default_value_t = 921_600)]
    baud: u32,

    /// 启用的通道数量 (从 1 通道开始计数)
    #[clap(long, default_value_t = 1)]
    channels: u8,

    /// 每个样本字节数 (1-4)
    #[clap(long, default_value_t = 2)]
    bytes_per_sample: u8,

    /// 样本为有符号整数
    #[clap(long)]
    signed: bool,

    /// 使用大端序 (默认小端序)
    #[clap(long)]
    big_endian: bool,

    /// 采样率 (Hz)
    #[clap(long, default_value_t = 1000.0)]
    sample_rate: f64,

    /// 数值缩放系数
    #[clap(long, default_value_t = 1.0)]
    scale: f64,

    /// 解析模式 (binary 或 ascii)
    #[clap(long, value_enum, default_value_t = ParseModeArg::Ascii)]
    parse_mode: ParseModeArg,

    /// 帧首包含通道号
    #[clap(long, default_value_t = true)]
    frame_has_channel: bool,

    /// 实时窗口长度 (秒)
    #[clap(long, default_value_t = 10)]
    window_size: usize,
}

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
enum ParseModeArg {
    Binary,
    Ascii,
}

struct SerialController {
    handle: SerialThreadHandle,
}

impl SerialController {
    fn stop(&mut self) {
        self.handle.stop();
    }

    fn status_text(&self) -> String {
        self.handle.status_text.lock().unwrap().clone()
    }
}

impl Drop for SerialController {
    fn drop(&mut self) {
        self.stop();
    }
}

struct MonitorApp {
    port_input: String,
    available_ports: Vec<String>,
    baud_rate: u32,
    enabled_channels: u8,
    bytes_per_sample: u8,
    signed_samples: bool,
    little_endian: bool,
    value_scale: f64,
    parse_mode: SerialParseMode,
    frame_has_channel: bool,
    look_behind: usize,
    sampling_rate: f64,
    measurements: Arc<Mutex<MeasurementWindow>>,
    channel_names: Vec<String>,
    channel_time_offsets: Vec<f64>,
    serial_controller: Option<SerialController>,
    recorder: Arc<RecordingController>,
    recording_folder: String,
    recording_base: String,
    last_recording: Option<recorder::RecordingInfo>,
    info_message: Option<String>,
    command_input: String,
    command_append_newline: bool,
}

#[derive(Debug, Serialize, Deserialize, Default)]
struct UserConfig {
    /// 每个通道的时间偏移 (秒)
    channel_time_offsets: Vec<f64>,
}

fn load_user_config(channel_count: usize) -> UserConfig {
    let path = std::env::current_dir()
        .unwrap_or_else(|_| ".".into())
        .join(USER_CONFIG_FILE);
    let mut cfg: UserConfig = match fs::read_to_string(&path) {
        Ok(text) => serde_json::from_str(&text).unwrap_or_default(),
        Err(_) => UserConfig::default(),
    };
    // 调整长度以匹配当前通道数
    if cfg.channel_time_offsets.len() != channel_count {
        cfg.channel_time_offsets.resize(channel_count, 0.0);
    }
    cfg
}

fn save_user_config(offsets: &[f64]) -> std::io::Result<()> {
    let path = std::env::current_dir()
        .unwrap_or_else(|_| ".".into())
        .join(USER_CONFIG_FILE);
    let cfg = UserConfig {
        channel_time_offsets: offsets.to_vec(),
    };
    let json = serde_json::to_string_pretty(&cfg).unwrap_or_else(|_| "{}".into());
    fs::write(path, json)
}

fn pick_default_port(ports: &[String]) -> Option<String> {
    for port in ports {
        if port.to_ascii_lowercase().contains("usb") {
            return Some(port.clone());
        }
    }
    ports.first().cloned()
}

impl MonitorApp {
    fn new(args: &Args) -> Self {
        let channel_count = args.channels.max(1) as usize;
        let channel_names = (1..=channel_count)
            .map(|idx| format!("Channel {idx}"))
            .collect::<Vec<_>>();

        let sample_rate = args.sample_rate.max(1.0);
        let max_points = calc_max_points_for(args.window_size, sample_rate);

        let measurements = Arc::new(Mutex::new(MeasurementWindow::new_with_channels(
            args.window_size,
            channel_names.clone(),
            max_points,
        )));

        let default_dir = std::env::current_dir().unwrap_or_else(|_| ".".into());
        let default_recording_dir = default_dir.join("recordings");

        let available_ports = list_serial_ports();
        let port_input = if !args.port.trim().is_empty() {
            args.port.trim().to_string()
        } else {
            pick_default_port(&available_ports).unwrap_or_default()
        };

        let user_cfg = load_user_config(channel_count);
        let parse_mode = match args.parse_mode {
            ParseModeArg::Binary => SerialParseMode::Binary,
            ParseModeArg::Ascii => SerialParseMode::AsciiFrames,
        };

        Self {
            port_input,
            available_ports,
            baud_rate: args.baud,
            enabled_channels: args.channels.max(1),
            bytes_per_sample: args.bytes_per_sample.clamp(1, 4),
            signed_samples: args.signed,
            little_endian: !args.big_endian,
            value_scale: args.scale,
            parse_mode,
            frame_has_channel: args.frame_has_channel,
            look_behind: args.window_size,
            sampling_rate: sample_rate,
            measurements,
            channel_names,
            channel_time_offsets: user_cfg.channel_time_offsets,
            serial_controller: None,
            recorder: Arc::new(RecordingController::new()),
            recording_folder: default_recording_dir.to_string_lossy().to_string(),
            recording_base: "measurement".to_string(),
            last_recording: None,
            info_message: None,
            command_input: String::new(),
            command_append_newline: false,
        }
    }

    fn calc_max_points(&self, sample_rate: f64) -> usize {
        calc_max_points_for(self.look_behind, sample_rate)
    }

    fn set_info(&mut self, text: String) {
        self.info_message = Some(text);
    }

    fn refresh_ports(&mut self) {
        self.available_ports = list_serial_ports();
        if self.port_input.trim().is_empty() {
            if let Some(default_port) = pick_default_port(&self.available_ports) {
                self.port_input = default_port;
            }
        }
    }

    fn rebuild_measurements(&mut self) {
        let channel_count = self.enabled_channels.max(1) as usize;
        self.channel_names = (1..=channel_count)
            .map(|idx| format!("Channel {idx}"))
            .collect::<Vec<_>>();
        self.channel_time_offsets.resize(channel_count, 0.0);
        if let Ok(mut guard) = self.measurements.lock() {
            let max_points = self.calc_max_points(self.sampling_rate);
            *guard = MeasurementWindow::new_with_channels(
                self.look_behind,
                self.channel_names.clone(),
                max_points,
            );
        }
    }

    fn format_hint(&self) -> String {
        match self.parse_mode {
            SerialParseMode::Binary => {
                let bits = self.bytes_per_sample as u16 * 8;
                let signed = if self.signed_samples { "i" } else { "u" };
                let endian = if self.little_endian { "le" } else { "be" };
                format!("{signed}{bits}-{endian}, scale={}", self.value_scale)
            }
            SerialParseMode::AsciiFrames => {
                let flag = if self.frame_has_channel {
                    "frame_has_channel"
                } else {
                    "frame_no_channel"
                };
                format!("ascii-frames ({flag}), scale={}", self.value_scale)
            }
        }
    }

    fn source_label(&self) -> String {
        let port = self.port_input.trim();
        if port.is_empty() {
            format!("(未选择串口) @ {}", self.baud_rate)
        } else {
            format!("{port} @ {}", self.baud_rate)
        }
    }

    fn try_connect_and_start(&mut self) {
        if self.serial_controller.is_some() {
            self.set_info("采集中, 请先停止".to_string());
            return;
        }

        if self.port_input.trim().is_empty() {
            self.refresh_ports();
        }

        if self.port_input.trim().is_empty() {
            self.set_info("请先选择串口路径".to_string());
            return;
        }

        let recorder = self.recorder.clone();
        let config = SerialConfig {
            port_name: self.port_input.trim().to_string(),
            baud_rate: self.baud_rate,
            channels: self.enabled_channels.max(1),
            bytes_per_sample: self.bytes_per_sample.clamp(1, 4),
            signed: self.signed_samples,
            little_endian: self.little_endian,
            sample_rate_hz: self.sampling_rate.max(1.0),
            scale: self.value_scale,
            parse_mode: self.parse_mode,
            frame_has_channel: self.frame_has_channel,
        };

        self.rebuild_measurements();

        match spawn_serial_thread(self.measurements.clone(), config, recorder) {
            Ok(handle) => {
                self.serial_controller = Some(SerialController { handle });
                self.set_info("已启动采集".to_string());
            }
            Err(err) => {
                self.set_info(format!("启动采集失败: {err}"));
            }
        }
    }

    fn stop_acquisition(&mut self) {
        if let Some(mut controller) = self.serial_controller.take() {
            controller.stop();
            self.set_info("采集已停止".to_string());
        } else {
            self.set_info("当前未在采集".to_string());
        }
    }

    fn start_recording(&mut self) {
        if self.recorder.is_active() {
            self.set_info("正在保存数据, 请先停止".to_string());
            return;
        }

        let output_dir = std::path::PathBuf::from(self.recording_folder.trim());
        let channel_names = self.channel_names.clone();
        let source_label = self.source_label();
        let format_hint = self.format_hint();
        let info = match self.recorder.start(
            &output_dir,
            &self.recording_base,
            1,
            self.sampling_rate,
            Some(source_label.as_str()),
            &channel_names,
            Some(format_hint.as_str()),
        ) {
            Ok(info) => info,
            Err(err) => {
                self.set_info(format!("开始保存失败: {err}"));
                return;
            }
        };

        self.last_recording = Some(info.clone());
        self.set_info(format!("已开始保存: {}", info.data_path.display()));
    }

    fn stop_recording(&mut self) {
        match self.recorder.stop() {
            Ok(Some(info)) => {
                self.last_recording = Some(info.clone());
                self.set_info(format!("保存完成: {}", info.data_path.display()));
            }
            Ok(None) => {
                self.set_info("当前未在保存数据".to_string());
            }
            Err(err) => {
                self.set_info(format!("停止保存失败: {err}"));
            }
        }
    }
}

impl eframe::App for MonitorApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        egui::TopBottomPanel::top("top_panel").show(ctx, |ui| {
            let can_edit = self.serial_controller.is_none();
            ui.horizontal(|ui| {
                ui.label("串口:");
                ui.add_enabled_ui(can_edit, |ui| {
                    ui.text_edit_singleline(&mut self.port_input);
                    let combo_label = if self.port_input.trim().is_empty() {
                        "选择".to_string()
                    } else {
                        self.port_input.clone()
                    };
                    egui::ComboBox::from_id_source("serial_port_picker")
                        .selected_text(combo_label)
                        .show_ui(ui, |ui| {
                            for port in &self.available_ports {
                                if ui.selectable_label(false, port).clicked() {
                                    self.port_input = port.clone();
                                }
                            }
                        });
                    if ui.button("刷新").clicked() {
                        self.refresh_ports();
                    }
                    ui.label("波特率:");
                    ui.add(
                        egui::DragValue::new(&mut self.baud_rate)
                            .clamp_range(1_200..=3_000_000)
                            .speed(1_000),
                    );
                });

                if ui
                    .add_enabled(can_edit, egui::Button::new("开始采集"))
                    .clicked()
                {
                    self.try_connect_and_start();
                }
                if ui
                    .add_enabled(!can_edit, egui::Button::new("停止采集"))
                    .clicked()
                {
                    self.stop_acquisition();
                }
            });

            ui.horizontal(|ui| {
                ui.label("窗口长度 (秒):");
                if ui
                    .add(
                        egui::DragValue::new(&mut self.look_behind)
                            .clamp_range(1..=600)
                            .speed(1),
                    )
                    .changed()
                {
                    self.rebuild_measurements();
                }
            });

            if let Some(controller) = self.serial_controller.as_ref() {
                let text = controller.status_text();
                let bytes_per_sec = controller.handle.bytes_per_sec.load(Ordering::Relaxed);
                let samples_per_sec = controller.handle.samples_per_sec.load(Ordering::Relaxed);
                let last_rx = controller.handle.last_rx_ms.load(Ordering::Relaxed);
                let idle_ms = if last_rx == 0 {
                    0
                } else {
                    epoch_ms().saturating_sub(last_rx)
                };
                ui.colored_label(
                    Color32::LIGHT_GREEN,
                    format!(
                        "{} | {} B/s, {} samples/s, 最近 {} ms",
                        text, bytes_per_sec, samples_per_sec, idle_ms
                    ),
                );
            } else if let Some(msg) = &self.info_message {
                ui.colored_label(Color32::YELLOW, msg);
            }
        });

        egui::SidePanel::left("left_panel")
            .resizable(true)
            .default_width(260.0)
            .show(ctx, |ui| {
                let can_edit = self.serial_controller.is_none();
                ui.heading("解析设置");
                ui.add_enabled_ui(can_edit, |ui| {
                    ui.horizontal(|ui| {
                        ui.label("解析模式:");
                        let mut changed = false;
                        egui::ComboBox::from_id_source("parse_mode")
                            .selected_text(match self.parse_mode {
                                SerialParseMode::Binary => "二进制",
                                SerialParseMode::AsciiFrames => "ASCII(#帧)",
                            })
                            .show_ui(ui, |ui| {
                                if ui
                                    .selectable_label(
                                        self.parse_mode == SerialParseMode::AsciiFrames,
                                        "ASCII(#帧)",
                                    )
                                    .clicked()
                                {
                                    self.parse_mode = SerialParseMode::AsciiFrames;
                                    changed = true;
                                }
                                if ui
                                    .selectable_label(
                                        self.parse_mode == SerialParseMode::Binary,
                                        "二进制",
                                    )
                                    .clicked()
                                {
                                    self.parse_mode = SerialParseMode::Binary;
                                    changed = true;
                                }
                            });
                        if changed {
                            self.rebuild_measurements();
                        }
                    });
                    if self.parse_mode == SerialParseMode::AsciiFrames {
                        ui.checkbox(&mut self.frame_has_channel, "帧首包含通道号");
                    }
                    ui.label("采样率 (Hz):");
                    let resp = ui.add(
                        egui::DragValue::new(&mut self.sampling_rate)
                            .clamp_range(1.0..=50_000.0)
                            .speed(10.0),
                    );
                    if resp.changed() {
                        self.sampling_rate = self.sampling_rate.max(1.0);
                        self.rebuild_measurements();
                        self.set_info(format!(
                            "采样率设置为 {:.0} Hz (下次开始采集生效)",
                            self.sampling_rate
                        ));
                    }

                    ui.label("通道数:");
                    let resp = ui.add(
                        egui::DragValue::new(&mut self.enabled_channels)
                            .clamp_range(1..=64)
                            .speed(1),
                    );
                    if resp.changed() {
                        self.rebuild_measurements();
                    }

                    if self.parse_mode == SerialParseMode::Binary {
                        ui.label("每样本字节数:");
                        let resp = ui.add(
                            egui::DragValue::new(&mut self.bytes_per_sample)
                                .clamp_range(1..=4)
                                .speed(1),
                        );
                        if resp.changed() {
                            self.bytes_per_sample = self.bytes_per_sample.clamp(1, 4);
                        }

                        ui.horizontal(|ui| {
                            ui.checkbox(&mut self.signed_samples, "有符号");
                            ui.checkbox(&mut self.little_endian, "小端序");
                        });
                    }

                    ui.label("数值缩放:");
                    ui.add(egui::DragValue::new(&mut self.value_scale).speed(0.1));
                });
                if !can_edit {
                    ui.label("采集中，停止后可修改解析参数");
                }

                ui.separator();
                ui.heading("原始字节");
                if let Some(controller) = self.serial_controller.as_ref() {
                    let mut bytes = Vec::new();
                    let mut raw_len = 0usize;
                    if let Ok(buf) = controller.handle.raw_bytes.lock() {
                        raw_len = buf.len();
                        bytes.extend(buf.iter().copied());
                    }
                    ui.label(format!("缓冲区: {} 字节", raw_len));
                    let mut hex_preview = format_hex_preview(&bytes, 256);
                    ui.add(
                        egui::TextEdit::multiline(&mut hex_preview)
                            .desired_rows(6)
                            .font(egui::TextStyle::Monospace)
                            .interactive(false),
                    );
                    let mut ascii_preview = format_ascii_preview(&bytes, 256);
                    ui.add(
                        egui::TextEdit::multiline(&mut ascii_preview)
                            .desired_rows(2)
                            .font(egui::TextStyle::Monospace)
                            .interactive(false),
                    );
                    let mut last_frame = String::new();
                    if let Ok(frame) = controller.handle.last_frame.lock() {
                        last_frame = frame.clone();
                    }
                    ui.label("最近帧:");
                    ui.add(
                        egui::TextEdit::multiline(&mut last_frame)
                            .desired_rows(2)
                            .font(egui::TextStyle::Monospace)
                            .interactive(false),
                    );
                    ui.horizontal(|ui| {
                        if ui.button("复制 Hex").clicked() {
                            ctx.output().copied_text = hex_preview.clone();
                        }
                        if ui.button("复制 ASCII").clicked() {
                            ctx.output().copied_text = ascii_preview.clone();
                        }
                        if ui.button("复制帧").clicked() {
                            ctx.output().copied_text = last_frame.clone();
                        }
                    });
                    if ui.button("清空缓冲").clicked() {
                        if let Ok(mut buf) = controller.handle.raw_bytes.lock() {
                            buf.clear();
                        }
                    }
                } else {
                    ui.label("未连接串口");
                }

                ui.separator();
                ui.heading("发送命令");
                if let Some(command_tx) = self
                    .serial_controller
                    .as_ref()
                    .map(|controller| controller.handle.command_tx.clone())
                {
                    ui.text_edit_singleline(&mut self.command_input);
                    let mut send_clicked = false;
                    let mut clear_clicked = false;
                    ui.horizontal(|ui| {
                        ui.checkbox(&mut self.command_append_newline, "追加换行");
                        if ui.button("发送").clicked() {
                            send_clicked = true;
                        }
                        if ui.button("清空").clicked() {
                            clear_clicked = true;
                        }
                    });
                    if clear_clicked {
                        self.command_input.clear();
                    }
                    if send_clicked {
                        let mut payload = self.command_input.clone().into_bytes();
                        if self.command_append_newline {
                            payload.push(b'\n');
                        }
                        if command_tx.send(payload).is_err() {
                            self.set_info("发送失败: 串口线程已退出".to_string());
                        } else {
                            self.set_info("已发送命令".to_string());
                        }
                    }
                } else {
                    ui.label("未连接串口");
                }

                ui.separator();
                ui.heading("保存数据");
                ui.label("输出目录:");
                ui.text_edit_singleline(&mut self.recording_folder);
                ui.label("文件前缀:");
                ui.text_edit_singleline(&mut self.recording_base);

                let is_recording = self.recorder.is_active();
                ui.horizontal(|ui| {
                    if ui
                        .add_enabled(
                            !is_recording,
                            egui::Button::new("开始保存"),
                        )
                        .clicked()
                    {
                        self.start_recording();
                    }
                    if ui
                        .add_enabled(
                            is_recording,
                            egui::Button::new("停止保存"),
                        )
                        .clicked()
                    {
                        self.stop_recording();
                    }
                });

                if let Some(info) = &self.last_recording {
                    ui.label(format!("最近数据: {}", info.data_path.display()));
                }

                ui.separator();
                ui.heading("时间对齐");
                ui.label("通道时间偏移 (秒, 正值向右延迟)");
                let ch_count = self.channel_names.len();
                // 确保偏移向量长度与通道数一致
                if self.channel_time_offsets.len() != ch_count {
                    self.channel_time_offsets
                        .resize(ch_count, 0.0);
                }
                let mut offsets_changed = false;
                for idx in 0..ch_count {
                    ui.horizontal(|ui| {
                        ui.label(format!("Channel {}:", idx + 1));
                        let resp = ui.add(
                            egui::DragValue::new(
                                &mut self.channel_time_offsets[idx],
                            )
                            .speed(0.000_1),
                        );
                        if resp.changed() {
                            offsets_changed = true;
                        }
                    });
                }
                if offsets_changed {
                    if let Err(err) = save_user_config(&self.channel_time_offsets) {
                        self.set_info(format!("保存时间偏移失败: {err}"));
                    }
                }
            });

        egui::CentralPanel::default().show(ctx, |ui| {
            egui::Frame::none()
                .fill(egui::Color32::BLACK)
                .inner_margin(egui::style::Margin::symmetric(8.0, 8.0))
                .show(ui, |ui| {
                    let plot = egui::plot::Plot::new("serial_plot")
                        .allow_drag(true)
                        .allow_scroll(true)
                        .allow_zoom(true)
                        .legend(egui::plot::Legend::default());

                    plot.show(ui, |plot_ui| {
                        if let Ok(guard) = self.measurements.lock() {
                            let series =
                                guard.plot_series_with_channel_offsets(
                                    &self.channel_time_offsets,
                                );
                            for (idx, (name, points)) in series.into_iter().enumerate() {
                                let color = match idx {
                                    0 => Color32::LIGHT_GREEN,
                                    1 => Color32::LIGHT_BLUE,
                                    2 => Color32::LIGHT_RED,
                                    3 => Color32::YELLOW,
                                    _ => Color32::WHITE,
                                };
                                let line =
                                    egui::plot::Line::new(points).name(name).color(color);
                                plot_ui.line(line);
                            }
                        }
                    });
                });
        });

        ctx.request_repaint_after(Duration::from_millis(16));
    }
}

fn calc_max_points_for(window_secs: usize, sampling_rate: f64) -> usize {
    let sr = sampling_rate.max(1.0);
    let desired = (window_secs as f64 * sr).ceil() as usize;
    desired.max(MIN_POINTS_PER_CHANNEL)
}

fn epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn format_hex_preview(bytes: &[u8], max: usize) -> String {
    let start = bytes.len().saturating_sub(max);
    let slice = &bytes[start..];
    let mut out = String::new();
    for (idx, b) in slice.iter().enumerate() {
        if idx > 0 {
            if idx % 16 == 0 {
                out.push('\n');
            } else {
                out.push(' ');
            }
        }
        let _ = write!(&mut out, "{:02X}", b);
    }
    out
}

fn format_ascii_preview(bytes: &[u8], max: usize) -> String {
    let start = bytes.len().saturating_sub(max);
    let slice = &bytes[start..];
    let mut out = String::new();
    for (idx, b) in slice.iter().enumerate() {
        if idx > 0 && idx % 64 == 0 {
            out.push('\n');
        }
        let ch = if (0x20..=0x7E).contains(b) {
            *b as char
        } else {
            '.'
        };
        out.push(ch);
    }
    out
}

fn configure_fonts(ctx: &egui::Context) {
    let mut font_defs = egui::FontDefinitions::default();

    let (_font_name, font_data) = match load_system_cjk_font() {
        Some((label, bytes)) => {
            info!("加载系统中文字体: {}", label);
            (label, egui::FontData::from_owned(bytes))
        }
        None => {
            warn!("未找到系统中文字体, 回退到内置 Unifont");
            (
                "bundled_unifont".to_string(),
                egui::FontData::from_static(include_bytes!("../assets/fonts/unifont.otf")),
            )
        }
    };

    font_defs.font_data.insert("lanxi_cjk".into(), font_data);
    font_defs
        .families
        .entry(egui::FontFamily::Proportional)
        .or_default()
        .insert(0, "lanxi_cjk".into());
    font_defs
        .families
        .entry(egui::FontFamily::Monospace)
        .or_default()
        .insert(0, "lanxi_cjk".into());

    ctx.set_fonts(font_defs);
}

fn load_system_cjk_font() -> Option<(String, Vec<u8>)> {
    #[cfg(target_os = "macos")]
    let candidates = [
        (
            "/System/Library/Fonts/Hiragino Sans GB.ttc",
            "Hiragino Sans GB",
        ),
        ("/System/Library/Fonts/STHeiti Light.ttc", "STHeiti"),
        ("/System/Library/Fonts/Songti.ttc", "Songti"),
    ];

    #[cfg(target_os = "windows")]
    let candidates = [
        ("C:/Windows/Fonts/msyh.ttc", "Microsoft YaHei"),
        ("C:/Windows/Fonts/msyhbd.ttc", "Microsoft YaHei Bold"),
        ("C:/Windows/Fonts/simhei.ttf", "SimHei"),
        ("C:/Windows/Fonts/simsun.ttc", "SimSun"),
    ];

    #[cfg(target_os = "linux")]
    let candidates = [
        (
            "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
            "Noto Sans CJK",
        ),
        (
            "/usr/share/fonts/opentype/noto/NotoSansSC-Regular.otf",
            "Noto Sans SC",
        ),
        (
            "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
            "WenQuanYi Micro Hei",
        ),
        ("/usr/share/fonts/truetype/arphic/ukai.ttc", "AR PL UKai"),
    ];

    #[cfg(not(any(target_os = "macos", target_os = "windows", target_os = "linux")))]
    let candidates: [(&str, &str); 0] = [];

    for (path, label) in candidates.iter() {
        if let Ok(bytes) = fs::read(path) {
            return Some(((*label).to_string(), bytes));
        }
    }
    None
}

fn main() {
    let args = Args::parse();

    let subscriber = tracing_subscriber::FmtSubscriber::builder()
        .with_max_level(tracing::Level::INFO)
        .finish();
    tracing::subscriber::set_global_default(subscriber)
        .expect("setting default subscriber failed");

    let app = MonitorApp::new(&args);

    let native_options = eframe::NativeOptions::default();
    let mut initial_app = Some(app);
    eframe::run_native(
        "肌电传感器串口采集",
        native_options,
        Box::new(move |cc| {
            configure_fonts(&cc.egui_ctx);
            Box::new(
                initial_app
                    .take()
                    .expect("MonitorApp should only be constructed once"),
            )
        }),
    );
}
