# Baton

Baton keeps Claude Code and Codex work moving across sessions, worktrees and machines. A small worktree capsule restores the task after a handoff; owned job receipts bring compute results back to the workstream that submitted them.

This is an experimental public snapshot of a tool its maintainer uses daily. It contains the Python CLI and the optional compute queue. The desktop side runs on Windows and macOS; Linux is supported for queue workers. Python 3.12+, Git and your own installed, signed-in coding clients are required. See the [support matrix](SUPPORT.md) for the limits and for how current this snapshot is.

## What it does

- Claims one worktree per live session and carries a bounded task capsule through supported lifecycle hooks.
- Starts either client in an isolated worktree, in the current terminal or a new tab (`-NewTab`), with explicit resume/fresh behavior.
- Shows every workstream in one table (`bt status`) and can reopen the live ones as tabs at logon (`bt startup`).
- Records job source, owner and worktree identity so late results cannot silently attach to a recreated directory.
- Schedules compatible jobs using separate CPU and RAM budgets and declared tool requirements, contained by Windows Job Objects, Linux systemd limits or a tracked process tree on macOS.
- Supports remotely registered spare-time/overnight jobs, returned artifacts and explicit result review.
- Exposes cached fleet status without a model polling continuously.
- Checks its own installation for drift (`bt doctor`) and carries a setup to another machine (`bt migrate`).

Codex uses its native compaction. Claude's optional process cycling is disabled in this distribution. The supplied configuration has one account per client and no automatic account switching. No model subscription or API access is included.

## Start with the CLI

On Windows, clone into a path without spaces. PowerShell 7 and Windows Terminal are used by the launcher:

```powershell
git clone https://github.com/pipopip/baton.git C:\Work\baton
cd C:\Work\baton
python bt.py help
python bt.py install --claude --codex --profile --dry-run
```

On macOS, zsh or bash is used, with iTerm2 when it is installed and Terminal.app otherwise. The `python3` that ships with macOS is older than 3.12 and cannot run Baton; install a current Python (Homebrew's, for example) and use that interpreter in these commands:

```sh
git clone https://github.com/pipopip/baton.git ~/work/baton
cd ~/work/baton
python3 bt.py help
python3 bt.py install --claude --codex --profile --dry-run
```

Inspect the proposed hooks and profile change. On Windows the profile part edits your PowerShell profile. On macOS it adds one line to `~/.zshrc` (or `~/.bashrc`) that sources `bt.sh`; when iTerm2 is installed it also writes an iTerm2 dynamic profile for Baton's tabs and installs the `iterm2` Python package into a virtual environment under Baton's state directory. To install those components, rerun the last command without `--dry-run`, then approve Codex hooks through the client's normal `/hooks` flow. Keep this checkout in place: installed hooks point to it. Sign in to the clients through their own normal flows; Baton does not need your credentials copied into its repository.

In a new shell, use an existing repository (the commands are the same in PowerShell, zsh and bash; only the paths differ):

```powershell
bt wt new feature --repo C:\Work\my-project --exit pr --purpose "Describe the task"
bt my-project/feature -Vendor codex
# Or: bt my-project/feature -Vendor claude
```

Run `bt doctor` to check the installed hooks, profile and accounts. Start
the session with `bt` so it claims the worktree and loads its context. Use
`bt status` to see who owns each worktree.

When you pause or hand off the work, put the objective, key decisions and next
action in `.baton/now.md`. Keep a PR worktree until the change is merged.
Run `bt help wt` for worktree and retirement options.

## Optional compute queue

Read [compute setup and operation](mods/compute-queue/README.md). No remote destination is preconfigured. `bt fleet --details` distinguishes usable slots from foreground reserves; idle output is a cached observation, not a live probe. GPU jobs require a separately qualified backend. The local executor differs by platform: Windows limits a job with a Job Object, while macOS has no kernel memory limit for a process tree, so a memory cap there is enforced by a watchdog and only under memory pressure.

Images, video and other artifacts are files, not merely console text. Consumers must open and inspect creative results and iterate; a completed job is not automatically an approved result. New artifact jobs default to 256 MiB per file and 1 GiB per job, with bounded streaming, SHA-256 verification and explicit missing-file notices. Existing legacy jobs retain their original limits.

Session-workflow notices, usage widgets and LANE-specific integrations are optional external integrations. Their private deployment assets, creative skill bundles and operational history are absent from this distribution.

## Development

```sh
python -m unittest discover -s tests -p test_procs.py
python -m unittest discover -s tests -p test_compute_status.py
python -m unittest discover -s tests -p test_compute_pickup.py
python -m unittest discover -s mods/compute-queue/bin -p "test_*.py"
```

Use `python3` where that is the interpreter's name. These tests use temporary state and mocks where appropriate; they do not certify every client version or remote deployment. Client hooks and the native Claude plugin API can change. Compatibility problems should include the client version and a minimal reproduction, with private session data removed.

This repository is generated from the maintainer's working tree and does not carry that tree's history; see [Contributing](CONTRIBUTING.md) for what that means for a pull request.

[Support matrix](SUPPORT.md) · [Design references and roadmap](ROADMAP.md) · [MIT license](LICENSE) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)
