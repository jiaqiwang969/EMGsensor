# EMGsensor

## 肌电传感器串口采集 (Rust + egui)

macOS/Linux 下直接通过串口读取肌电传感器数据并实时绘图。

## 快速开始 (macOS)

1. 安装 Rust（建议 Rust 1.70+）。
2. 插上设备，确认串口路径：
   - GUI：点击「刷新」下拉选择
   - 终端：`ls /dev/cu.usbmodem*` 或 `ls /dev/cu.usbserial*`
3. 运行：

```bash
cargo run --bin value_plot -- --port /dev/cu.usbmodemXXXX
```

4. 在 GUI 点击「开始采集」，波形应出现。

## 推荐参数 (已验证设备)

- 波特率：`921600`
- 解析模式：`ASCII(#帧)`
- 帧首包含通道号：开启
- 通道数：`1`（当前设备每帧通道号为 1）
- 采样率：`1000 Hz`（实测约 970~1000 Hz）

## GUI 使用说明

- 顶部：选择串口/波特率，点击「开始采集」或「停止采集」。
- 左侧：
  - 解析设置（ASCII 或二进制）
  - 原始字节预览（Hex/ASCII）与最近一帧
  - 串口命令发送（输入连接码/激活码）
  - 保存数据（输出目录与文件前缀）

## 数据格式

- ASCII 模式：数据以 `#` 分隔，每帧包含若干整数。
- 本设备实测：每帧 33 个整数，首位为通道号，后面为采样值。

示例帧：

```
#,1,-110,-104,-65,-22,-10,29,59,...#
```

## 数据保存

- 默认输出目录：`./recordings`
- 输出文件：
  - 数据：`measurement-YYYYMMDD-HHMMSS.txt`（每行一个采样点，空格分隔通道）
  - 配置：`measurement-YYYYMMDD-HHMMSS-config.txt`
- 通道时间偏移会保存到 `serial_value_plot.json`。

## 命令行参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--port` | 空 | 串口设备路径（如 `/dev/cu.usbmodemXXXX`），为空时自动选择第一个 USB 串口 |
| `--baud` | `921600` | 波特率 |
| `--channels` | `1` | 通道数量 |
| `--bytes-per-sample` | `2` | 单通道样本字节数（1-4，仅二进制模式使用） |
| `--signed` | 关闭 | 按有符号整数解析（仅二进制模式） |
| `--big-endian` | 关闭 | 大端序（默认小端，仅二进制模式） |
| `--sample-rate` | `1000` | 采样率（Hz，用于绘图时间轴） |
| `--scale` | `1.0` | 数值缩放系数 |
| `--parse-mode` | `ascii` | 解析模式（`ascii` 或 `binary`） |
| `--frame-has-channel` | `true` | ASCII 帧首是否包含通道号 |
| `--window-size` | `10` | 实时窗口长度（秒） |

## 常见问题

- 没有波形：确认串口选择正确、波特率 921600、解析模式为 ASCII(#帧)。
- 数据异常：检查 `frame_has_channel` 与通道数是否匹配。
- 需要连接码：在 GUI 的「发送命令」输入连接码并发送即可（首次购买通常不需要）。
- 保存失败：检查输出目录权限或目录路径是否有效。

## 项目结构

- `src/main.rs`：GUI 与应用入口
- `src/serial_stream.rs`：串口读取与解析
- `read_emg.py`：最小串口读取脚本
- `get_machine_id.bat`：Windows 机器码工具（用于官方软件）

## 开发

```bash
cargo run --bin value_plot -- --port /dev/cu.usbmodemXXXX
cargo build --release
```
