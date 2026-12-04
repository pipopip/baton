# Support matrix

| Component | Status |
| --- | --- |
| Python 3.12+ and Git | Required for the CLI |
| Windows | Supported: PowerShell 7 launcher (`bt.ps1`), Windows Terminal tabs, Job Object workers. Covered by CI; individual CLI integrations and terminal behavior still need local verification |
| macOS | Supported with Python 3.12+ installed separately (the system `python3` is older): zsh or bash launcher (`bt.sh`), iTerm2 tabs or Terminal.app windows, LaunchAgents for the startup tabs and the evening run, Claude logins held in the Keychain, a local process-tree job executor. The maintainer's current development environment. Not covered by CI |
| Linux | Queue unit checks and Linux workers; the complete desktop coordinator is not supported |
| Claude Code and Codex | Optional integrations; hook and plugin interfaces depend on the installed CLI version |
| Remote compute | Optional; a user-configured host and separate setup are required |
| Followers and role routing (`bt follow`, `bt routing`) | Need a `routing.toml` beside `bt.py` with a `[roles.<name>]` section for each role. None is included in this snapshot, so followers do not run as shipped |
| session-workflow, usage monitoring and LANE | External optional integrations; not included in this snapshot |

CI runs the queue unit suite and selected core process/status/pickup checks on
Windows and Linux. It does not run on macOS, install a coding client or reach a
remote host. The maintainer's native checks for the first release used Claude
Code 2.1.322 and Codex CLI 0.167.0; compatibility with other versions requires
checking their hook/plugin interfaces.

## How current this snapshot is

This repository is generated from the maintainer's working tree by an export
that selects files, replaces deployment details and scans the result. It does
not carry that tree's history, and it is not updated on a schedule.

- The code here was exported on 23 November 2026.
- The documentation was revised on 4 December 2026 to describe that code,
  macOS included.
- Two small files that the macOS and Linux installation depends on were added
  at the same time, because the earlier exports had left them out: `bt.sh`, the
  zsh and bash launcher that the profile line sources, and `inbox_check.py`,
  the entry point of the prompt hook. Without `inbox_check.py` the installed
  prompt hook failed on every prompt, and Claude Code discards a prompt whose
  hook fails in that way. If you installed the hooks on macOS or Linux from an
  earlier snapshot, update the checkout; nothing needs reinstalling.
- The working tree has moved on since. Later work is published when it has been
  separated from integrations that are specific to the maintainer's own
  deployment, so a newer snapshot may take some time.

## Limits worth knowing

Remote fleet identities, foreground reserves and overnight windows are configurable.
New artifact jobs default to 256 MiB per file and 1 GiB per job; split artifact jobs
are unsupported. New local artifact jobs require the contained fleet backend;
legacy laptop jobs still use an external helper. Fresh Windows fleet jobs use the bundled
pool. Core tests for Windows junctions, terminals and account integration are
not an assurance of equivalent Linux desktop behavior.

On macOS a local job is contained as a process tree, not by a kernel limit. Its
memory cap is enforced by a watchdog, and only while the system reports memory
pressure; nothing caps a running job's CPU time. A process that double-forks
and loses its parent before the fork is observed can escape the tree. Jobs keep
the Mac awake while they run, but closing the lid still sleeps it.

Stopping ordinary Linux host processes requires pidfd support and matching
inherited job metadata. Unverifiable processes are not signalled. Cancellation
and timeout remain pending until shutdown is confirmed; a stop request does not
release reservations or authorize replay.
