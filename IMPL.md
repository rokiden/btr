# Implementation Notes

Implementation has not started. Append notes here as each `PLAN.md` step is implemented, independently reviewed, and committed. The user instructed us to skip user review and commit after each step; this supersedes the earlier review gate. Do not edit `PLAN.md` after Step 1 starts.

## Baseline

- Scope: VPS-side Go application in `go/`; the home controller is outside this repository.
- `go/main.go` is currently a hash-on-handshake prototype. It creates torrents from incoming plaintext handshakes, disables upload/download and public discovery, and does not implement the current brief's API, lease, storage, class, scheduler, or metrics behavior.
- The local `../anacrolix-torrent` fork is on `doc/per-class-seeding-plan` and was reported clean, with per-class controls implemented. `go/go.mod` currently uses upstream v1.66.2 and does not yet select that fork.
- Baseline test: `cd go && go test ./...` passed. Run Go commands from `go/`; the repository root is not a Go module.
- Existing Git worktree has pre-existing staged/unstaged/untracked project changes. Do not reset or discard them or include unrelated staged files in step commits. Current `go/` staged prototype files predate Step 1.

## Step Log

For each step, append:

- Step number and summary
- Implementer and reviewer agent identifiers
- Files changed
- Tests/commands and results
- Review findings and their resolution
- User review outcome and commit hash, once committed
