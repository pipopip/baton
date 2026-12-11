# Security

[Report a vulnerability privately](https://github.com/pipopip/baton/security/advisories/new).
Include the commit, operating system, affected command and a minimal example.
Remove credentials, private paths, session transcripts and job output containing
personal data. Keep security reports out of public issues and pull requests.

## Verifying an export

CI compares the tracked paths and file contents with `PUBLIC-MANIFEST.json`
on snapshot pull requests and on master. This catches missing or changed files.
Anyone able to change the export can also change its manifest. Check the source
of your checkout and review scripts before running them.

## Running Baton

Jobs and hooks execute with your account's privileges. Worktree ownership,
resource limits and the command classifier prevent coordination mistakes; they
do not isolate malicious code from your files or network. Use trusted source,
least-privilege SSH accounts and verified host keys. Never expose the local
queue state as a public network service. Review hooks before installation and
approve them through the client's normal controls.
