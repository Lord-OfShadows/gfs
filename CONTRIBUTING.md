# Contributing to gfs

Thanks for your interest! gfs is a small GFS-inspired distributed file system, kept small on purpose so the whole design can be read and explained. We want contributing to be easy and transparent, and these rules keep the project that way.

gfs is maintained by one person in their spare time. Every issue and pull request gets read, but a reply may take a few days.

## Before you open an issue: common problems

Check whether one of these explains what you're seeing.

**`go test -race ./...` fails on Windows.**
The race detector needs cgo, which needs a C compiler (for example, MinGW-w64). Plain `go test ./...` works without one.

**`gofmt -l .` lists every file on Windows.**
With `core.autocrlf=true`, git checks files out with CRLF line endings, and gofmt flags them all. The committed code is formatted. Run `gofmt -w` on the files you changed instead.

**`gfs upload /path/to/file` says the file doesn't exist (Docker).**
The CLI runs in a container and only sees the `./transfer` folder, mounted at `/transfer`. Put the file in `./transfer` and use `/transfer/<name>`.

**A very large upload fails after about 60 seconds.**
Known limitation: the CLI has one 60 s timeout for the whole operation (see [Known limitations](README.md#known-limitations--future-work)).

**Right after a chunkserver stops, downloads pause for about 4 s, or uploads fail.**
Expected: the coordinator needs up to about 3 s to mark a silent node Unavailable. Retry after a few seconds.

**Old files show up after restarting the cluster.**
`docker compose down` keeps the chunkservers' volumes. Use `docker compose down -v` to delete all stored data.

## Reporting an issue

Search the [existing issues](https://github.com/Lord-OfShadows/gfs/issues) first. When you open one, GitHub offers a template for bug reports and one for feature requests. For a bug, include:

1. what you ran (commands, flags, file size),
2. what you expected and what happened instead,
3. relevant log lines (servers log JSON to stdout; with Docker, `docker compose logs <service>`),
4. your OS and Go version, and whether you used Docker.

**Out of scope:** multi-coordinator setups or consensus, FUSE mounting, access control, and cloud deployment. Feature requests in these areas will be closed.

## Guidelines for contributors

### First-time contributors

Start with an issue labelled [`good first issue`](https://github.com/Lord-OfShadows/gfs/labels/good%20first%20issue). Comment on it first so two people don't work on the same thing. Keep your first PRs small and focused, and avoid large refactors or changes that touch many files; they are hard to review and likely to be declined.

For a new feature or a design change, open an issue and wait for a reply before writing code.

### AI usage

AI tools are welcome for writing, debugging or understanding code. Submit a pull request only if:

1. you fully understand what your changes do, and
2. you can explain every line you changed.

Don't submit AI-generated code you cannot explain or debug. You are responsible for the correctness of what you submit, and review questions are addressed to you.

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

## Coding style

- Format with `gofmt`, and follow [Effective Go](https://go.dev/doc/effective_go) and the [Go Code Review Comments](https://go.dev/wiki/CodeReviewComments).
- Error strings start lowercase, have no trailing punctuation and no space before a colon, because they get wrapped into longer messages: `fmt.Errorf("write chunk %s: %w", id, err)`, not `"Write Chunk %s : %w"`.
- Comments explain *why*, not what the next line does.
- Keep the change minimal: don't reformat, rename or reorganise code your change doesn't need.

## Tests

- **Every bug fix comes with a test that fails without the fix.** Say in the PR that you checked this.
- **New behaviour comes with tests.**
- Before opening a PR, all of these must pass:
  ```
  gofmt -w <files you changed>
  go vet ./...
  go test ./...
  ```
  If you have a C compiler, also run `go test -race ./...`.
- If you change failure detection, repair or the write path, also run the Docker demo (`scripts/demo.ps1`, see [Demo](README.md#demo-kill-a-node-and-watch-it-heal)) and say in the PR that it still heals.

### Adding a test

Tests live next to the code they cover, one `_test.go` file per source file:

```
internal/chunkserver/  store_test.go, server_test.go, heartbeat_test.go
internal/coordinator/  metadata_test.go, nodes_test.go, repair_test.go, server_test.go
internal/client/       client_test.go
```

- Put your test in the file for the code you changed, and reuse the helpers already there (for example, `newTestStore` in `store_test.go`).
- Prefer table-driven tests with `t.Run` subtests.
- Keep tests hermetic: use `t.TempDir()` for files, in-memory `bufconn` listeners for gRPC instead of real ports, and fake clocks instead of `time.Sleep`. No test may need Docker or the network.

## Documentation

- **Every claim in the README needs a test or benchmark in this repo to back it.** Don't add performance numbers or features without one.
- If your change makes something in the README wrong (a limitation removed, a flag added), update the README in the same PR.

## Pull requests

1. Fork the repo, create a branch from `main`, and open your PR against `main`.
2. Keep one change per PR, and link the issue in the description with `Fixes #<number>`.
3. Fill in the PR template: **What changed**, **Testing** (the commands you ran and what each showed) and **Known limitations** (or "None").
4. Write commit messages as a short imperative summary, e.g. `Exclude temporary files from chunk statistics`. Add a body if the *why* isn't obvious.
5. To respond to review, push more commits to the same branch; don't open a new PR.
6. All PRs must pass CI: `.github/workflows/ci.yml` runs `gofmt -l .`, `go vet ./...` and `go test -race ./...` on every pull request.

**Opening a PR does not mean it will be merged.** The maintainer reads the code and runs the tests locally, then decides: merge it, ask for changes, or close it with a reason. Accepted PRs are **squash-merged**, so your PR becomes one commit on `main`, with you as its author.

## License

By contributing to gfs, you agree that your contributions will be licensed under the [MIT License](LICENSE) in the root of this repository.
