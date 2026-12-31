@echo off
setlocal DisableDelayedExpansion
cd /d "%~dp0" || exit /b 1
set "HKPARKING_CONFIG=%~dp0config.json"
set "VENV_BIN=%~dp0.venv\Scripts"
if not exist "%VENV_BIN%\pythonw.exe" (echo Run uv sync first. & exit /b 1)

rem Kill this project's process tree and any orphaned HTTP listener, then verify exclusive bind.
powershell.exe -NoProfile -NonInteractive -Command ^
  "$ErrorActionPreference='Stop'; $port=1888;" ^
  "if (Test-Path -LiteralPath $env:HKPARKING_CONFIG) {" ^
  "  $cfg=Get-Content -LiteralPath $env:HKPARKING_CONFIG -Raw -Encoding UTF8 | ConvertFrom-Json;" ^
  "  if ($null -ne $cfg.listen_port) { $port=[int]$cfg.listen_port } };" ^
  "if ($port -lt 1 -or $port -gt 65535) { throw 'Invalid listen_port' };" ^
  "$exe='^\s*\x22?'+[regex]::Escape($env:VENV_BIN)+'\\pythonw?\.exe\x22?\s+';" ^
  "$owners=@(Get-NetTCPConnection -State Listen | Where-Object LocalPort -eq $port).OwningProcess;" ^
  "$targets=@(Get-CimInstance Win32_Process | Where-Object {" ^
  "  $_.CommandLine -match ($exe+'-m\s+bdzc_parking\s*$') -or" ^
  "  ($_.ProcessId -in $owners -and $_.CommandLine -match ($exe+'-c\s+.*multiprocessing\.spawn.*--multiprocessing-fork')) });" ^
  "foreach ($p in $targets) { if (Get-Process -Id $p.ProcessId -ErrorAction Ignore) { taskkill.exe /F /T /PID $p.ProcessId } };" ^
  "$end=[DateTime]::UtcNow.AddSeconds(30); $addr=[Net.IPEndPoint]::new([Net.IPAddress]::Any,$port);" ^
  "do { if (!$targets.Count -or !(Get-Process -Id $targets.ProcessId -ErrorAction Ignore)) {" ^
  "  $s=[Net.Sockets.Socket]::new('InterNetwork','Stream','Tcp'); $s.ExclusiveAddressUse=$true;" ^
  "  try { $s.Bind($addr); exit 0 } catch [Net.Sockets.SocketException] { } finally { $s.Dispose() } };" ^
  "  Start-Sleep -Milliseconds 250 } while ([DateTime]::UtcNow -lt $end);" ^
  "throw ('Old process still running or port unavailable: '+$port)"
if errorlevel 1 exit /b 1

start "" "%VENV_BIN%\pythonw.exe" -m bdzc_parking
