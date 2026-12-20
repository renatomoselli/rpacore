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

### Register and check a task

Save the XML as UTF-16 LE with a BOM, or as plain ASCII with no encoding
declaration. `schtasks` refuses a UTF-8 file that declares its encoding
("unable to switch the encoding"), and a UTF-8 BOM is refused too. Then register
it, replacing the file and task names:

```powershell
schtasks /Create /XML rpacore-scheduled.xml /TN "\rpacore\invoices\scheduled"
```

A headless task is registered with `/RU <user>` and no `/RP`. `schtasks` then
prompts for the password, so it never appears on a command line or in a file:

```powershell
schtasks /Create /XML rpacore-worker-headless.xml /TN "\rpacore\invoices\worker" /RU robot
```

Run the task now and read the result:

```powershell
schtasks /Run /TN "\rpacore\invoices\scheduled"
"0x{0:X}" -f (Get-ScheduledTaskInfo -TaskPath "\rpacore\invoices\" -TaskName scheduled).LastTaskResult
```

`LastTaskResult` is a number, so it reads the same on every Windows language;
the command above prints it in hexadecimal, matching this table and the Task
Scheduler GUI:

| Last Run Result | Meaning |
| --- | --- |
| `0x0` | `rpacore run` succeeded (exit code 0). |
| `0x1` | The entrypoint raised an exception (exit code 1). |
| `0x2` | The manifest `rpacore.toml` was invalid (exit code 2). |
| `0x7` | Any other integer an entrypoint returns appears as itself in hexadecimal: a return of `7` reads `0x7`. |
| `0x4B` | The worker recycled after `--max-duration` (exit code 75). |
| `0xA` | No `rpacore.toml` beside the wrapper (the wrapper's exit code 10). |
| `0x41301` | The task is still running. |
| `0x41303` | The task has not run yet. |
| `0x41306` | The task ended by the operator, or reached its time limit. |
