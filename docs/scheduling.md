# Running on a Schedule

RPA Core has no built-in scheduler: it runs from the operating system's
scheduler. There are two shapes: a *scheduled run*, which starts, runs once and
exits, and a *long-running worker* the scheduler keeps alive and restarts.

## What every scheduler must provide

`rpacore run` finds `rpacore.toml` from the working directory, so the scheduler
must start it in the project directory. On Windows, `schtasks /Create` has no
option that sets that directory; the task XML below sets it through the Exec
action's `WorkingDirectory`.

Beyond the working directory, every scheduler needs a time limit, an
environment, a place for secrets, and, for some steps, a desktop:

- **Time limits.** Reaching the limit kills the program. On Windows,
  `ExecutionTimeLimit` kills the run mid-step (see
  [When Task Scheduler stops a task](#when-task-scheduler-stops-a-task)). The
  scheduled task's limit must exceed the longest run the project expects;
  `PT2H` in the example XML is an example, not a recommendation. The worker
  task's limit must exceed the worker's `--max-duration` plus the longest item
  it may process: the defaults leave one hour (23 hours of worker under a
  24-hour limit), so lower `--max-duration` for longer items.
- **Environment.** Task Scheduler sets no per-task environment, so non-secret
  `RPACORE__` overrides go in the wrapper with `set`, as the comment in
  `run-scheduled.cmd` shows; see
  [Environment overrides](config.md#environment-overrides).
- **Secrets.** No secret goes in a wrapper, task XML, crontab or unit file.
  Use the `keyring` credential provider, or environment variables set outside
  those files; the headless task registration prompts for the password instead
  of reading it from a file (see [Choose how the task logs on](#choose-how-the-task-logs-on)).
- **Desktop.** RPA Core itself needs no desktop. Steps that drive a UI need the
  logged-on mode and an unlocked interactive session (see
  [Choose how the task logs on](#choose-how-the-task-logs-on)).

## Windows Task Scheduler

### Choose how the task logs on

The General tab's logon option decides whether the task can use a desktop:

| Option | `LogonType` | When to use it |
| --- | --- | --- |
| Run only when user is logged on | `InteractiveToken` | The only mode that runs in the user's desktop session, required by steps that drive a UI. The user must be logged on and the session unlocked. |
| Run whether user is logged on or not, with the password stored | `Password` | Runs headless, with no desktop. Recommended when the project uses the `keyring` credential provider. |
| Run whether user is logged on or not, with "Do not store password" | `S4U` | Stores no password, but the task has no access to the network or to encrypted files, and registering it needs an elevated prompt. |

"Run with highest privileges" is not needed by RPA Core; turn it on only if a
step of the project itself needs administrator rights.

The example XML uses `InteractiveToken`; the headless worker task uses
`Password` (see [Register and check a task](#register-and-check-a-task)).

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

### Long-running worker

`worker.py` keeps one queue worker running: it processes items as they fall due,
waits for items added later, and stops after the item in flight when `worker.stop`
appears in the project directory or it receives `SIGINT`, `SIGTERM` or (on
Windows) `CTRL_BREAK_EVENT`. It recycles after `--max-duration` seconds so the
scheduler can start it fresh. Keep it next to `rpacore.toml` and `config.toml`;
it takes the project directory from its own location. Its exit codes are `0`
stopped on purpose, `75` recycled after `--max-duration`, and `1` crashed.
Replace `build_transaction` with the project's own steps.

<!-- recipe: worker.py -->

```python
"""Run this project's queue until stopped: keep it next to rpacore.toml.

Exit codes: 0 stopped on purpose (worker.stop or a signal), 75 recycled after
--max-duration (start it again), 1 crashed (an exception escaped main).
"""

from __future__ import annotations

import argparse
import logging
import os
import signal
import socket
import threading
from pathlib import Path

from rpacore import (
    Engine,
    QueueItem,
    QueueWorkerStopReason,
    SqliteQueue,
    Transaction,
    build_credential_provider,
    configure_logger,
    load_config,
    load_project_manifest,
    run_queue_worker,
)
from steps.greeting import WriteGreeting

PROJECT_DIR = Path(__file__).resolve().parent
STOP_FILE = PROJECT_DIR / "worker.stop"
EXIT_STOPPED, EXIT_RECYCLE = 0, 75


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run this project's queue worker.")
    parser.add_argument(
        "--max-duration",
        type=float,
        default=82800.0,
        help="recycle after this many seconds (default: 82800, 23 hours)",
    )
    parser.add_argument(
        "--worker-id",
        default=f"{socket.gethostname()}-worker",
        help="worker identifier recorded on every claim",
    )
    return parser.parse_args(argv)


def _watch_stop_file(stop: threading.Event, log: logging.Logger) -> None:
    while not stop.wait(2.0):
        if STOP_FILE.exists():
            stop.set()
            log.info("stop file found, stopping after the current item: %s", STOP_FILE)


def build_transaction(item: QueueItem) -> Transaction:
    # Replace this with the project's own steps.
    return Transaction(
        reference=item.reference,
        definition_identity="scheduled-worker/v1",
        steps=[
            WriteGreeting(
                name="write_greeting",
                execution_order=1,
                arguments={
                    "name": item.reference,
                    "output_path": str(PROJECT_DIR / "out" / f"{item.id}.txt"),
                },
            ),
        ],
    )


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    os.chdir(PROJECT_DIR)
    config = load_config(PROJECT_DIR / "config.toml")
    log_level = str(config["log_level"])
    log = configure_logger(
        level="DEBUG" if log_level == "NOTSET" else log_level,
        fmt=str(config["log_format"]),
    )
    stop = threading.Event()
    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        number = getattr(signal, name, None)
        if number is not None:
            signal.signal(number, lambda signum, frame: stop.set())
    if STOP_FILE.exists():
        log.warning("stop file present, not starting: %s", STOP_FILE)
        return EXIT_STOPPED

    threading.Thread(target=_watch_stop_file, args=(stop, log), daemon=True).start()
    (PROJECT_DIR / "out").mkdir(exist_ok=True)

    manifest = load_project_manifest(PROJECT_DIR)
    credentials = build_credential_provider(str(config["credential_provider"]))
    engine = Engine(
        max_retries=int(config["max_retries"]),
        retry_delay=float(config["retry_delay"]),
        retry_backoff=float(config["retry_backoff"]),
        screenshot_dir=str(config["screenshot_dir"]),
    )
    summary = run_queue_worker(
        SqliteQueue(config.get("queue") or {}),
        engine,
        build_transaction,
        config,
        credentials,
        worker_id=args.worker_id,
        stop_event=stop,
        max_duration=args.max_duration,
        max_poll_interval=5.0,
        transaction_db_path=manifest.transaction_db_path,
    )
    reason = summary.stop_reason.value if summary.stop_reason is not None else "unknown"
    log.info("worker stopped: %s", reason)
    return (
        EXIT_RECYCLE
        if summary.stop_reason is QueueWorkerStopReason.MAX_DURATION
        else EXIT_STOPPED
    )


if __name__ == "__main__":
    raise SystemExit(main())
```

Copy `run-worker.cmd` next to `worker.py`. It starts `worker.py` with the
project's virtual environment from its own directory, passes `--worker-id` from
`WORKER_ID`, appends both streams to `logs\worker-<WORKER_ID>-YYYY-MM-DD.log`,
and exits with the worker's exit code. Like `run-scheduled.cmd`, it exits `10`
without starting the worker when `rpacore.toml` is not beside it.

<!-- recipe: run-worker.cmd -->

```bat
@echo off
setlocal
rem Keep this file in the project directory, next to rpacore.toml.
rem Keep secrets out of this file.
set "PROJECT=%~dp0"
set "PROJECT=%PROJECT:~0,-1%"
set "PYTHON=%PROJECT%\.venv\Scripts\python.exe"
if not defined WORKER_ID set "WORKER_ID=%COMPUTERNAME%-worker"
rem Non-secret configuration overrides, for example:
rem set "RPACORE__LOG_FORMAT=json"
set "PYTHONIOENCODING=utf-8"
set "PYTHONUNBUFFERED=1"
if not exist "%PROJECT%\rpacore.toml" exit /b 10
cd /d "%PROJECT%"
if not exist logs mkdir logs
for /f %%d in ('powershell -NoProfile -Command "Get-Date -Format yyyy-MM-dd"') do set "TODAY=%%d"
set "LOG=logs\worker-%WORKER_ID%-%TODAY%.log"
echo [%TODAY%] starting worker %WORKER_ID% >> "%LOG%"
"%PYTHON%" worker.py --worker-id "%WORKER_ID%" --max-duration 82800 >> "%LOG%" 2>&1
exit /b %ERRORLEVEL%
```

`WORKER_ID` defaults to `%COMPUTERNAME%-worker`. Each copy of `run-worker.cmd`
needs its own `WORKER_ID`, because it names the log file and the worker
identifier recorded on every claim: set it in each copy, with a
`set "WORKER_ID=..."` line above the `if not defined WORKER_ID` line. A
`WORKER_ID` set in the user's or the machine's environment applies to every
copy.

`rpacore-worker.xml` runs the wrapper at logon and repeats every five minutes
with no end. Replace `DOMAIN\user` in its logon trigger with your account: a
trigger scoped to one user registers without elevation, while an unscoped one is
treated as "any user" and refused. `IgnoreNew` keeps one worker per task: a
repetition while the worker runs starts nothing.

<!-- recipe: rpacore-worker.xml -->

```xml
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>Keeps one rpacore queue worker running for this project.</Description>
  </RegistrationInfo>
  <Triggers>
    <LogonTrigger>
      <Repetition>
        <Interval>PT5M</Interval>
      </Repetition>
      <Enabled>true</Enabled>
      <UserId>DOMAIN\user</UserId>
    </LogonTrigger>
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
    <ExecutionTimeLimit>PT24H</ExecutionTimeLimit>
    <Priority>7</Priority>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>cmd.exe</Command>
      <Arguments>/c call "C:\Robots\invoices\run-worker.cmd"</Arguments>
      <WorkingDirectory>C:\Robots\invoices</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
```

For a robot nobody logs on to, use `rpacore-worker-headless.xml`: a boot
trigger, the same repetition, and the `Password` logon type. Register it from an
elevated prompt with `/RU <user>`; `schtasks` then prompts for the password (see
[Register and check a task](#register-and-check-a-task)):

<!-- recipe: rpacore-worker-headless.xml -->

```xml
<Task version="1.2" xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <RegistrationInfo>
    <Description>Keeps one rpacore queue worker running for this project.</Description>
  </RegistrationInfo>
  <Triggers>
    <BootTrigger>
      <Repetition>
        <Interval>PT5M</Interval>
      </Repetition>
      <Enabled>true</Enabled>
    </BootTrigger>
  </Triggers>
  <Principals>
    <Principal id="Author">
      <LogonType>Password</LogonType>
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
    <ExecutionTimeLimit>PT24H</ExecutionTimeLimit>
    <Priority>7</Priority>
  </Settings>
  <Actions Context="Author">
    <Exec>
      <Command>cmd.exe</Command>
      <Arguments>/c call "C:\Robots\invoices\run-worker.cmd"</Arguments>
      <WorkingDirectory>C:\Robots\invoices</WorkingDirectory>
    </Exec>
  </Actions>
</Task>
```

The worker's exit codes and what each supervisor does with them:

- `0` - stopped on purpose (`worker.stop` or a signal). Leave it stopped:
  systemd's `Restart=on-failure` does not restart it. Task Scheduler's
  repetition starts the task again, but while `worker.stop` exists it exits at
  once.
- `75` - recycled after `--max-duration`. Start it again: systemd restarts the
  failed unit, and the next repetition starts the task again.
- `1` - crashed. Start it again, the same as `75`.

`worker.stop` stops every worker of the project after the item in flight, and
while it exists each start exits `0` at once without claiming an item. Remove it
to let the workers run again.

Ending the task kills the worker without running any Python handler; see
[When Task Scheduler stops a task](#when-task-scheduler-stops-a-task).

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
Scheduler GUI. It is the result of the last start, not the task's state: to see
whether the task is running now, read its state, which prints `Running` or
`Ready`:

```powershell
(Get-ScheduledTask -TaskPath "\rpacore\invoices\" -TaskName worker).State
```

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
| `0x800710E0` | A start was refused because the task was already running (`IgnoreNew`), for example a second `schtasks /Run`; the running instance carries on. |

### Create the task in the GUI

Task Scheduler's **Create Task** (not **Create Basic Task**) produces the same
task as the XML:

1. **General**: name the task, choose the logon option from
   [Choose how the task logs on](#choose-how-the-task-logs-on), and leave "Run
   with highest privileges" cleared.
2. **Triggers → New**: "Daily" at 06:00 for the scheduled run. The worker uses
   "At log on" with "Specific user" set to your account, and "Repeat task every"
   5 minutes for an indefinite duration.
3. **Actions → New**: "Start a program"; Program/script `cmd.exe`; Start in
   `C:\Robots\invoices`; Add arguments:
   - scheduled run: `/c call "C:\Robots\invoices\run-scheduled.cmd"`
   - worker: `/c call "C:\Robots\invoices\run-worker.cmd"`
4. **Conditions**: clear "Start the task only if the computer is on AC power"
   and "Stop if the computer switches to battery power".
5. **Settings**: check "Run task as soon as possible after a scheduled
   start is missed"; check "Stop the task if it runs longer than" and give it 2
   hours for the scheduled run or 1 day for the worker; set "If the task is
   already running, then the following rule applies" to "Do not start a new
   instance".
6. Click OK.

Right-clicking the task and choosing **Export** writes the same XML as
`rpacore-scheduled.xml`, and **Import** reads that XML back, so the GUI and the
file exchange the same task.

### When Task Scheduler stops a task

Ending a task (the GUI's **End** or `schtasks /End`), or reaching its time
limit, terminates the process without running any Python handler: `SIGTERM`,
`SIGBREAK` and `SIGINT` handlers are not called, and the Last Run Result reads
`0x41306`. It is a hard kill, not a request the program can refuse.

After that:

- A generated entrypoint run again starts a new transaction; it does not resume
  the interrupted one.
- A queue runner configured with `transaction_db_path` resumes the bound
  transaction after the item's lease expires, so a step that had already started
  may run again. Delivery is at least once, so make steps idempotent.

See [Durability and Storage](durability.md) for transaction and lease recovery.

## Linux

The same two shapes run with cron and systemd. Use the project's virtual
environment, keep one instance at a time, and write the logs inside the project.

### cron

`crontab -e` opens the user's crontab. This line runs `rpacore run` every 15
minutes:

<!-- recipe: crontab -->

```crontab
*/15 * * * * cd /opt/robots/invoices && mkdir -p logs && flock -n .rpacore-scheduled.lock .venv/bin/rpacore run >> logs/scheduled.log 2>&1
```

Replace `/opt/robots/invoices` with the project directory. `cd` makes
`rpacore.toml` and the log path resolve in the project, `flock -n` takes the lock
`.rpacore-scheduled.lock` in the project and exits at once when another copy
holds it, so a slow run is never overlapped, and `>> ... 2>&1` appends both
streams to the log. The line has no `%`: cron reads an unescaped `%` as a
newline. `logs/scheduled.log` grows forever; rotate it yourself, for example
with `logrotate`.

### systemd

Put these units in `/etc/systemd/system/`, replace `/opt/robots/invoices` and
`robot`, then run `systemctl daemon-reload`.

`rpacore-scheduled.service` runs `rpacore run` once, and its timer starts it
every day:

<!-- recipe: rpacore-scheduled.service -->

```ini
[Unit]
Description=Run rpacore for this project

[Service]
Type=oneshot
WorkingDirectory=/opt/robots/invoices
User=robot
ExecStart=/opt/robots/invoices/.venv/bin/rpacore run
```

<!-- recipe: rpacore-scheduled.timer -->

```ini
[Unit]
Description=Run rpacore for this project on a schedule

[Timer]
OnCalendar=*-*-* 06:00:00
Persistent=true

[Install]
WantedBy=timers.target
```

`OnCalendar` sets the schedule and `Persistent=true` runs a firing missed while
the machine was off at the next boot. A timer does not start the service again
while it is still running. Enable it with
`systemctl enable --now rpacore-scheduled.timer`.

`rpacore-worker.service` keeps one worker alive. `Restart=on-failure` restarts
it after a recycle (`75`) or a crash (`1`), and leaves a deliberate stop (`0`)
stopped:

<!-- recipe: rpacore-worker.service -->

```ini
[Unit]
Description=Keep one rpacore queue worker running for this project

[Service]
WorkingDirectory=/opt/robots/invoices
User=robot
ExecStart=/opt/robots/invoices/.venv/bin/python worker.py --max-duration 82800
Restart=on-failure
RestartSec=60
TimeoutStopSec=1h

[Install]
WantedBy=multi-user.target
```

`RestartSec` is the pause before a restart. `TimeoutStopSec` is how long systemd
waits after `SIGTERM` before it sends `SIGKILL`: it must exceed the longest item
the worker may process, or an item in flight is killed mid-step when you stop or
restart the unit. The worker stops after its current item on `SIGTERM`; raise
`TimeoutStopSec` when an item can run longer than an hour. Enable it with
`systemctl enable --now rpacore-worker.service`.
