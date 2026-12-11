# Support matrix

| Component | Status |
| --- | --- |
| Python 3.12+ and Git | Required for the CLI |
| Windows | Supported: PowerShell 7 launcher (`bt.ps1`), Windows Terminal tabs, Job Object workers. Covered by CI; individual CLI integrations and terminal behavior still need local verification |
| macOS | Supported with Python 3.12+ installed separately (the system `python3` is older): zsh or bash launcher (`bt.sh`), iTerm2 tabs or Terminal.app windows, LaunchAgents for the startup tabs and the evening run, Claude logins held in the Keychain, a local process-tree job executor. CI checks both shell launchers and the presence of the hook entry points |
| Linux | Queue unit checks and Linux workers; the complete desktop coordinator is not supported |
| Claude Code and Codex | Optional integrations; hook and plugin interfaces depend on the installed CLI version |
| Remote compute | Optional; a user-configured host and separate setup are required |
| Followers and role routing (`bt follow`, `bt routing`) | Need a `routing.toml` beside `bt.py` with a `[roles.<name>]` section for each role. None is included in this snapshot, so followers do not run as shipped |
| session-workflow, usage monitoring and LANE | External optional integrations; not included in this snapshot |

Draft pull requests run a Linux smoke test. Ready pull requests and changes
on master also run queue and selected core tests on Windows and Linux, plus
launcher checks on macOS. The Mac check sources `bt.sh` in bash and zsh and
runs `bt help` in each. Terminal windows, client sign-in, hooks inside live
clients and remote hosts still need local verification.

## Which version is published?

The application code comes from the 23 November 2026 snapshot. The launcher
`bt.sh` and prompt hook `inbox_check.py` were restored on 4 December. If you
installed from an earlier snapshot on macOS or Linux, update the checkout to
restore those files. The existing hooks will pick them up automatically.

Documentation and CI can change independently of the application. The
`source_head` in `PUBLIC-MANIFEST.json` identifies the application revision.
The manifest also lists a SHA-256 digest for each published file other than
itself. The export excludes local configuration, deployment history and
integrations specific to the maintainer's machines.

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
