@echo off
REM 获取 LightVista 设备码 (machineId)
REM 逻辑: base64(ProcessorId)

for /f "tokens=2 delims==" %%i in ('wmic cpu get ProcessorId /value 2^>nul ^| find "="') do set CPUID=%%i

REM 使用 PowerShell 进行 base64 编码
for /f "delims=" %%b in ('powershell -command "[Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes('%CPUID%'))"') do set MACHINEID=%%b

echo.
echo ProcessorId: %CPUID%
echo MachineId (base64): %MACHINEID%
echo.
pause
