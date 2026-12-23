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

## Step 1 — Wire Go app to local modified library

- Implementer: `coder` agent `01a2a4d6-9c69-7128-8610-f1fe60d0c348`.
- Reviewer: independent `coder` agent session `01a2a4d8-5929-7128-8610-f20199950d81` (different from implementer; reviewer re-used its session for follow-up).
- Changes: `go/go.mod` now replaces the upstream module with `../../anacrolix-torrent` and records expected fork commit `792ec9ae15dd5aea4946fc4ed32831f64fb0da22`; `go/go.sum` was tidied; `go/peer_class_test.go` verifies fork peer-class APIs/config validation; `go/README.md` documents the exact fork revision and Go requirement.
- The current `go/main.go`, `go/main_test.go`, and `go/run.sh` were not changed during Step 1, but must be committed from the worktree along with the module changes. `HEAD` contains no Go app, and the index contains older handshake-inspector files; committing only the dependency/test changes would leave an unbuildable tree. This commit therefore includes the pre-existing hash-handshake prototype as the app baseline. Unrelated paths outside `go/` remain untouched.
- Replaced staged inspector blob IDs, retained here for recovery: `go/README.md` `83717a9e7139dc501609927a1b2e6026e883baf6`; `go/go.mod` `a93d7600760d97e133666ca60c75ec53a9a1c4a6`; `go/main.go` `cbaedacd9762b9cfc4c8ded2d3110664d3027271`; `go/main_test.go` `f48e28980c632ef3f45bc8ec489103f9363353f7`; `go/run.sh` `9e27688b90ec13291eb3eb6df30c7b7eb9bc2b7b`.
- Tests passed from `go/`: `go test -count=1 ./...`, `go vet ./...`, `go mod tidy -diff`, `go mod verify`. `go list -m -json github.com/anacrolix/torrent` resolves the replacement to `/wd/DenWorkspace/anacrolix-torrent`. The README's revision check and test commands also passed.
- Review: initial commit-tree simulation failed because the index held old inspector files; resolved by committing current worktree versions of all `go/` files. Reviewer also requested exact fork revision and Go version in setup docs; added both and chained verification/test commands. Reviewer approved the intended tree; no blocking findings remain.
- The fork contains changes beyond upstream v1.66.2 (current expected checkout is `v1.66.2-9`); integration is intentionally against that modified revision.
- User review: skipped per the user's explicit instruction. Implementation commit: `c73648d` (`build(go): wire prototype to local anacrolix fork`).
