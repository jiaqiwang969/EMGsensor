use anyhow::{anyhow, Context, Result};
use chrono::Local;
use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

pub struct RecordingController {
    active: AtomicBool,
    inner: Mutex<RecordingInner>,
}

struct RecordingInner {
    session: Option<RecordingSession>,
}

struct RecordingSession {
    data_writer: BufWriter<File>,
    info: RecordingInfo,
}

#[derive(Clone, Debug)]
pub struct RecordingInfo {
    pub data_path: PathBuf,
    pub config_path: PathBuf,
    pub started_at: chrono::DateTime<Local>,
}

impl RecordingController {
    pub fn new() -> Self {
        Self {
            active: AtomicBool::new(false),
            inner: Mutex::new(RecordingInner { session: None }),
        }
    }

    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Relaxed)
    }

    pub fn start(
        &self,
        output_dir: &Path,
        base_name: &str,
        measurement_id: u16,
        sampling_rate: f64,
        source_label: Option<&str>,
        channel_names: &[String],
        format_hint: Option<&str>,
    ) -> Result<RecordingInfo> {
        if base_name.trim().is_empty() {
            return Err(anyhow!("文件名不能为空"));
        }

        let timestamp = Local::now();
        let safe_base = sanitize_base_name(base_name);
        let file_stem = format!("{}-{}", safe_base, timestamp.format("%Y%m%d-%H%M%S"));

        {
            let guard = self.inner.lock().unwrap();
            if guard.session.is_some() {
                return Err(anyhow!("正在保存数据，请先停止当前会话"));
            }
        }

        fs::create_dir_all(output_dir)
            .with_context(|| format!("创建目录 {} 失败", output_dir.display()))?;

        let data_path = output_dir.join(format!("{file_stem}.txt"));
        let config_path = output_dir.join(format!("{file_stem}-config.txt"));

        let data_file = File::create(&data_path)
            .with_context(|| format!("无法创建数据文件 {}", data_path.display()))?;
        let mut config_file = File::create(&config_path)
            .with_context(|| format!("无法创建配置文件 {}", config_path.display()))?;

        write_config_log(
            &mut config_file,
            timestamp,
            measurement_id,
            sampling_rate,
            source_label,
            channel_names,
            format_hint,
        )?;

        let info = RecordingInfo {
            data_path,
            config_path,
            started_at: timestamp,
        };

        let session = RecordingSession {
            data_writer: BufWriter::new(data_file),
            info: info.clone(),
        };

        {
            let mut guard = self.inner.lock().unwrap();
            guard.session = Some(session);
        }

        self.active.store(true, Ordering::Relaxed);
        Ok(info)
    }

    pub fn stop(&self) -> Result<Option<RecordingInfo>> {
        self.active.store(false, Ordering::Relaxed);
        let mut guard = self.inner.lock().unwrap();
        if let Some(mut session) = guard.session.take() {
            session.data_writer.flush()?;
            Ok(Some(session.info))
        } else {
            Ok(None)
        }
    }

    pub fn append_lines(&self, lines: &[String]) -> Result<()> {
        if lines.is_empty() || !self.is_active() {
            return Ok(());
        }

        let mut guard = self.inner.lock().unwrap();
        if let Some(session) = guard.session.as_mut() {
            for line in lines {
                writeln!(session.data_writer, "{line}")?;
            }
            session.data_writer.flush()?;
        }
        Ok(())
    }
}

fn sanitize_base_name(input: &str) -> String {
    let mut result = String::with_capacity(input.len());
    for ch in input.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' {
            result.push(ch);
        } else if ch.is_whitespace() {
            result.push('_');
        }
    }
    if result.is_empty() {
        "measurement".to_string()
    } else {
        result
    }
}

fn write_config_log(
    writer: &mut File,
    timestamp: chrono::DateTime<Local>,
    measurement_id: u16,
    sampling_rate: f64,
    source_label: Option<&str>,
    channel_names: &[String],
    format_hint: Option<&str>,
) -> Result<()> {
    writeln!(
        writer,
        "开始记录时间: {}",
        timestamp.format("%Y-%m-%d %H:%M:%S")
    )?;
    if let Some(label) = source_label {
        writeln!(writer, "数据源: {}", label)?;
    }
    writeln!(writer, "测量 ID: {}", measurement_id)?;
    writeln!(writer, "采样率: {} Hz", sampling_rate)?;
    if let Some(format) = format_hint {
        writeln!(writer, "数据格式: {}", format)?;
    }
    writeln!(writer, "通道配置:")?;
    for (idx, name) in channel_names.iter().enumerate() {
        writeln!(writer, "  - 通道 {}: {}", idx + 1, name.trim())?;
    }

    Ok(())
}
