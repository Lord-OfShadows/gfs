# Contributing to gfs

Thanks for your interest! gfs is a small GFS-inspired distributed file system, kept small on purpose so the whole design can be read and explained. These rules keep it that way.

## Before you start

- **Find or open an issue first.** Bug fixes for an existing issue are welcome. For a new feature or a design change, open an issue and wait for a reply before writing code, because some ideas are out of scope (see below).
- **One change per pull request.** A PR that fixes one issue gets reviewed and merged quickly; a PR that mixes several fixes or refactors doesn't.
- **Out of scope:** multi-coordinator setups or consensus, FUSE mounting, access control, and cloud deployment.

## Setup

You need Go 1.27+. Docker with Compose v2 is only needed to run the cluster, and `protoc` only if you change a `.proto` file (see [Prerequisites](README.md#prerequisites)).

```
go build ./...
go test ./...
```

On Windows without `make`, use `.\make.ps1 build` / `.\make.ps1 test`. The tests need neither Docker nor the network.

## Rules for code

These follow from the design. A PR that breaks one will be asked to change.

1. **The coordinator is the only metadata authority.** It assigns chunk IDs and chooses where replicas go. Clients and chunkservers never decide placement.
2. **Never hold a lock during network or disk I/O.** Copy what you need under the lock, release it, then make the call.
3. **Every RPC has a deadline.** Use a `context` with a timeout; never call another node with `context.Background()` alone.
4. **Metadata methods return copies**, never pointers into the coordinator's internal maps.
5. **Disk writes are atomic:** write a temp file, `Sync`, `Close`, then `Rename`. Never leave a half-written file under its final name.
6. **Errors are sentinel values** checked with `errors.Is`, and each server maps them to gRPC status codes in `toStatus()`. Don't compare error strings.
7. **Verify data with SHA-256 checksums** where it is read or written. A client trusts the checksum recorded by the coordinator, never one reported by a chunkserver.
8. **Log with `log/slog`.** Don't use `fmt.Println` or the old `log` package in server code.
9. **Don't edit generated code** in `proto/gfspb/`. Change the `.proto` file, run `make proto` (or `.\make.ps1 proto`), and commit both.

## Tests

- **Every bug fix comes with a test that fails without the fix.** Say in the PR that you checked this.
- **New behaviour comes with tests** in the package's `_test.go` file. Follow the existing style: table-driven tests, in-memory `bufconn` gRPC instead of real ports, and fake clocks instead of `time.Sleep`.
- Before opening a PR, all of these must pass:
  ```
  gofmt -w <files you changed>
  go vet ./...
  go test ./...
  ```
  (Run `gofmt -w` on your files rather than `gofmt -l .`: on Windows with `core.autocrlf=true`, `gofmt -l` flags every file because of CRLF line endings.)
  If you have a C compiler, also run `go test -race ./...`.
- If you change failure detection, repair or the write path, also run the Docker demo (`scripts/demo.ps1`, see [Demo](README.md#demo-kill-a-node-and-watch-it-heal)) and say in the PR that it still heals.

## Documentation

- **Every claim in the README needs a test or benchmark in this repo to back it.** Don't add performance numbers or features without one.
- If your change makes something in the README wrong (a limitation removed, a flag added), update the README in the same PR.

## Commits and pull requests

- Branch from `main` in your fork. Keep the branch up to date with `main` rather than merging `main` into it repeatedly.
- Write commit messages as a short imperative summary, e.g. `Exclude temporary files from chunk statistics`. Add a body if the *why* isn't obvious.
- Link the issue in the PR description with `Fixes #<number>`.
- Use these sections in the PR description:
  - **What changed:** what the change does, and why, in a few sentences.
  - **Testing:** the commands you ran and what each showed.
  - **Known limitations:** anything the PR doesn't handle, or "None".
- AI-assisted code is fine, but you are responsible for it: read it, understand it, and be ready to explain any line in review.
- **Opening a PR does not mean it will be merged.** The maintainer reads the code and runs the tests locally, then decides: merge it, ask for changes, or close it with a reason.
- Accepted PRs are **squash-merged**, so your PR becomes one commit on `main`, with you as its author.

## Reporting bugs

Open an issue with:
- what you ran (commands, flags, file size),
- what you expected and what happened instead,
- relevant log lines (servers log JSON to stderr),
- your OS and Go version.
