# Running on a Schedule

RPA Core has no built-in scheduler: it runs from the operating system's
scheduler. There are two shapes: a *scheduled run*, which starts, runs once and
exits, and a *long-running worker* the scheduler keeps alive and restarts.

## What every scheduler must provide

`rpacore run` finds `rpacore.toml` from the working directory, so the scheduler
must start it in the project directory. On Windows, `schtasks /Create` has no
option that sets that directory; the task XML below sets it through the Exec
action's `WorkingDirectory`.

## Windows Task Scheduler

### Scheduled run

Copy `run-scheduled.cmd` next to `rpacore.toml` in the project directory. It
takes the project directory from its own location, changes into it, appends the
run's output to `logs\scheduled-YYYY-MM-DD.log`, and exits with the exit code of
`rpacore run`. It exits `10` without starting `rpacore run` when `rpacore.toml`
is not beside it.

<!-- recipe: run-scheduled.cmd -->

```bat
@echo off
setlocal
rem Keep this file in the project directory, next to rpacore.toml.
rem Keep secrets out of this file.
set "PROJECT=%~dp0"
set "PROJECT=%PROJECT:~0,-1%"
set "RPACORE=%PROJECT%\.venv\Scripts\rpacore.exe"
rem Non-secret configuration overrides, for example:
rem set "RPACORE__LOG_FORMAT=json"
set "PYTHONIOENCODING=utf-8"
set "PYTHONUNBUFFERED=1"
if not exist "%PROJECT%\rpacore.toml" exit /b 10
cd /d "%PROJECT%"
if not exist logs mkdir logs
for /f %%d in ('powershell -NoProfile -Command "Get-Date -Format yyyy-MM-dd"') do set "TODAY=%%d"
call "%RPACORE%" run >> "logs\scheduled-%TODAY%.log" 2>&1
exit /b %ERRORLEVEL%
```

`rpacore-scheduled.xml` runs the wrapper once a day at 06:00. Replace
`C:\Robots\invoices` with the project directory, and change `StartBoundary` for
another time.

<!-- recipe: rpacore-scheduled.xml -->

```xml
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>Runs rpacore run for this project.</Description>
  </RegistrationInfo>
  <Triggers>
    <CalendarTrigger>
      <StartBoundary>2026-01-01T06:00:00</StartBoundary>
      <Enabled>true</Enabled>
      <ScheduleByDay>
        <DaysInterval>1</DaysInterval>
      </ScheduleByDay>
    </CalendarTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <LogonType>InteractiveToken</LogonType>
      <RunLevel>LeastPrivilege</RunLevel>
    </Principal>
  </Principals>
  <Settings>
    <MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy>
    <DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries>
    <StopIfGoingOnBatteries>false</StopIfGoingOnBatteries>
    <AllowHardTerminate>true</AllowHardTerminate>
    <StartWhenAvailable>true</StartWhenAvailable>
    <RunOnlyIfNetworkAvailable>false</RunOnlyIfNetworkAvailable>
    <IdleSettings>
      <StopOnIdleEnd>false</StopOnIdleEnd>
      <RestartOnIdle>false</RestartOnIdle>
    </IdleSettings>
    <AllowStartOnDemand>true</AllowStartOnDemand>
    <Enabled>true</Enabled>
    <Hidden>false</Hidden>
    <RunOnlyIfIdle>false</RunOnlyIfIdle>
    <WakeToRun>false</WakeToRun>
    <ExecutionTimeLimit>PT2H</ExecutionTimeLimit>
    <Priority>7</Priority>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>cmd.exe</Command>
      <Arguments>/c call "C:\Robots\invoices\run-scheduled.cmd"</Arguments>
      <WorkingDirectory>C:\Robots\invoices</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
```
