#!/usr/bin/env python3
"""
快速诊断肌电传感器串口数据格式
"""

import serial
import sys
import time

def diagnose_serial(port: str, baud: int = 921600):
    """诊断串口数据格式"""
    print(f"打开串口: {port} @ {baud} baud")

    try:
        ser = serial.Serial(
            port=port,
            baudrate=baud,
            bytesize=serial.EIGHTBITS,
            parity=serial.PARITY_NONE,
            stopbits=serial.STOPBITS_ONE,
            timeout=1
        )

        print("开始读取数据 (5秒)...\n")
        print("=" * 60)

        start_time = time.time()
        total_bytes = 0
        samples = []

        while time.time() - start_time < 5:
            data = ser.read(1024)
            if data:
                total_bytes += len(data)

                # 显示前几次数据
                if len(samples) < 3:
                    hex_str = ' '.join(f'{b:02x}' for b in data[:64])
                    print(f"[{len(data):4d} bytes] {hex_str}")

                    # 尝试解析为 int16
                    if len(data) >= 16:
                        values = []
                        for i in range(0, min(16, len(data)), 2):
                            if i + 1 < len(data):
                                val_le = int.from_bytes(data[i:i+2], 'little', signed=True)
                                val_be = int.from_bytes(data[i:i+2], 'big', signed=True)
                                values.append((val_le, val_be))

                        print("  解析为 int16 (前8个样本):")
                        print("    小端序:", [v[0] for v in values])
                        print("    大端序:", [v[1] for v in values])

                    # 检查是否是 ASCII
                    try:
                        text = data[:64].decode('ascii', errors='ignore')
                        if text.isprintable():
                            print(f"  ASCII: {text}")
                    except:
                        pass

                    print()
                    samples.append(data)

        elapsed = time.time() - start_time
        print("=" * 60)
        print(f"\n统计:")
        print(f"  总字节数: {total_bytes}")
        print(f"  时间: {elapsed:.2f} 秒")
        print(f"  速率: {total_bytes / elapsed:.0f} B/s")

        # 推断格式
        print(f"\n推断:")
        if total_bytes == 0:
            print("  ❌ 没有收到数据！请检查:")
            print("     - 串口是否正确")
            print("     - 设备是否已连接并上电")
            print("     - 波特率是否正确")
        else:
            # 检查是否是 ASCII
            is_ascii = False
            if samples:
                first_sample = samples[0]
                try:
                    text = first_sample.decode('ascii', errors='strict')
                    if sum(c.isprintable() or c in '\r\n\t' for c in text) > len(text) * 0.8:
                        is_ascii = True
                except:
                    pass

            if is_ascii:
                print("  ✓ 数据格式: ASCII 文本")
                print("  建议参数: --parse-mode ascii")
            else:
                print("  ✓ 数据格式: 二进制")
                print("  建议参数: --parse-mode binary")

                # 推断通道数
                bytes_per_sec = total_bytes / elapsed
                sample_rate = 1000  # 假设
                bytes_per_sample = 2  # int16

                estimated_channels = bytes_per_sec / (sample_rate * bytes_per_sample)
                print(f"  推断通道数: {estimated_channels:.1f} (假设采样率 {sample_rate} Hz, int16)")

        ser.close()

    except serial.SerialException as e:
        print(f"❌ 串口错误: {e}")
        sys.exit(1)
    except KeyboardInterrupt:
        print("\n已中断")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("用法: python diagnose_emg.py <串口路径> [波特率]")
        print("示例: python diagnose_emg.py /dev/cu.usbmodem59590927281 921600")
        sys.exit(1)

    port = sys.argv[1]
    baud = int(sys.argv[2]) if len(sys.argv) > 2 else 921600

    diagnose_serial(port, baud)
