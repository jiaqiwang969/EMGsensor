#!/usr/bin/env python3
"""
macOS 肌电传感器最小读取脚本
串口参数: 921600 baud, 8N1
"""

import serial
import serial.tools.list_ports
import sys


def list_ports():
    """列出可用串口"""
    ports = serial.tools.list_ports.comports()
    if not ports:
        print("未找到串口设备")
        return []
    print("可用串口:")
    for p in ports:
        print(f"  {p.device} - {p.description}")
    return ports


def read_serial(port: str):
    """读取串口数据"""
    print(f"打开串口: {port} @ 921600 baud")
    try:
        ser = serial.Serial(
            port=port,
            baudrate=921600,
            bytesize=serial.EIGHTBITS,
            parity=serial.PARITY_NONE,
            stopbits=serial.STOPBITS_ONE,
            timeout=1
        )
        # macOS 下 set_buffer_size 可能不生效，但保留以保持兼容
        try:
            ser.set_buffer_size(rx_size=65536, tx_size=65536)
        except Exception:
            pass

        print("开始读取数据 (Ctrl+C 退出)...\n")
        print("-" * 60)

        while True:
            data = ser.read(1024)
            if data:
                # 显示 hex 和可能的 ASCII
                hex_str = data.hex(' ')
                print(f"[{len(data):4d} bytes] {hex_str[:80]}{'...' if len(hex_str) > 80 else ''}")

    except serial.SerialException as e:
        print(f"串口错误: {e}")
        sys.exit(1)
    except KeyboardInterrupt:
        print("\n\n已停止")
    finally:
        if 'ser' in locals() and ser.is_open:
            ser.close()


def main():
    if len(sys.argv) > 1:
        port = sys.argv[1]
    else:
        ports = list_ports()
        if not ports:
            sys.exit(1)
        # 自动选择第一个 USB 串口
        usb_ports = [p for p in ports if 'usb' in p.device.lower() or 'usbserial' in p.device.lower()]
        if usb_ports:
            port = usb_ports[0].device
            print(f"\n自动选择: {port}")
        else:
            port = ports[0].device
            print(f"\n自动选择: {port}")

    read_serial(port)


if __name__ == "__main__":
    main()
