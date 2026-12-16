# Contributing to shove

Thanks for contributing! This guide covers how to build, test, and lint the
crate locally so your change passes CI on the first try.

## Prerequisites

- **Rust 1.91+** (edition 2024). The repo pins a toolchain via
  `rust-toolchain.toml`; matching the pinned floor guarantees your build matches
  the documented MSRV.
- **Docker**, running — the integration tests spin up real brokers
  (RabbitMQ, Kafka, NATS, Redis, and the official AWS Emulator for SNS/SQS) via
  [`testcontainers`](https://docs.rs/testcontainers).
- **`cargo-nextest`** — this repo runs tests with `cargo nextest run`, not
  `cargo test`. Install with `cargo install cargo-nextest --locked`.
- **`dotenvx`** — used to load `.env` for the MSK-IAM integration test.
  Install from https://dotenvx.com.

## Fast feedback loop (no Docker, no secrets)

The lib unit tests run without any features:

```sh
cargo nextest run --no-default-features
```

This runs the unit tests plus the Docker-free integration targets, among
them `tests/chartgen.rs` — the benchmark chart generator, including the
byte-compare of the committed SVGs in `docs/public/bench/` against
`benches/results/bench-results.json` (regenerating either is the
`scripts/bench.sh` runbook in `benches/README.md`). The crate's `default` feature set is
empty and the in-memory test files are all gated on the `inmemory` feature, so
under `--no-default-features` the backend test binaries compile to zero tests
and report green without having run anything.

The in-memory-backed tests are also Docker-free and secret-free — run them
with the `inmemory` row of the feature-set table below:

```sh
cargo nextest run --features inmemory,metrics,sbe,env-config
```

(CI runs the equivalent `cargo test --no-default-features` in the `check` job —
the same set — and covers the in-memory suite via the `coverage` matrix's
`inmemory` entry. This repo's convention is `cargo nextest run`.)

## Running integration tests

Integration tests require **Docker**. The SNS/SQS tests run against the
official AWS Emulator, built on first use from the pinned, checksummed
`tests/support/aws-emulator.Dockerfile`; they need no AWS account and no
token. Each test points `SSL_CERT_FILE` at its own emulator's certificate, so
run them under `cargo nextest run`, which gives every test its own process:
under `cargo test` the tests of one binary would overwrite each other's
certificate. The emulator holds at most 10 000 messages per queue and drops
what SNS delivers past about 8 MiB per queue, so keep a test's corpus well
under both.

The MSK-IAM test is documented with `dotenvx`:

```sh
cp .env.example .env
dotenvx run -- cargo nextest run --features <backend-feature-set>
```

Per-backend feature sets (matching the CI matrix):

| Backend | Feature set |
|---|---|
| inmemory | `inmemory,metrics,sbe,env-config` |
| rabbitmq | `rabbitmq,audit,rabbitmq-transactional,metrics,sbe` |
| aws-sns-sqs | `pub-aws-sns,aws-sns-sqs,audit,metrics,sbe` |
| nats | `nats,audit,metrics,sbe,env-config` |
| kafka | `kafka,kafka-ssl,kafka-gssapi,kafka-msk-iam,test-support,audit,metrics,sbe,env-config` |
| kafka (schema registry) | `kafka,kafka-schema-registry,protobuf,metrics,test-support` |
| redis-streams | `redis-streams,metrics,sbe` |

Take these verbatim. `metrics` in particular is load-bearing: the
`tests/metrics_*.rs` binaries are gated on it, so a set that leaves it out
compiles them to zero tests and reports green without having run any of them.
The authoritative copy is the `coverage` matrix in
[`.github/workflows/ci.yml`](.github/workflows/ci.yml).

The Kafka feature sets need no `librdkafka` package: `rdkafka-sys` compiles the
librdkafka source it bundles and links it statically. The prerequisites are a C
toolchain, the OpenSSL headers (`libssl-dev` on Debian/Ubuntu) for `kafka-ssl`,
and `libsasl2-dev` for `kafka-gssapi` (Cyrus SASL). `kafka-ssl` alone links
OpenSSL only, and CI asserts that by checking that `sasl2-sys` is absent from
its `cargo tree -e features` output and present under `kafka-gssapi`.

Backends that need no secrets (inmemory, rabbitmq, nats, kafka, redis-streams,
aws-sns-sqs) can be run without `dotenvx`:

```sh
cargo nextest run --features <backend-feature-set>
```

The Kafka suites start one broker container per test.
On a small Docker host the default parallelism starves those brokers into startup and coordinator timeouts that look like test failures.
A 2-CPU, 4 GiB VM is typical for a laptop.
There, run one Kafka test binary at a time, and cap the largest:

```sh
cargo nextest run --features <kafka-feature-set> --test kafka_integration --test-threads 4
```

CI runs on larger hosts and needs neither.

Nextest may print `LEAK` beside a passed Kafka test.
The runner marks a test leaky when its stdout or stderr pipe is still open 100 ms after the test process exited.
One Kafka test spawns a child process.
`shutdown_exits_the_process_while_the_broker_is_frozen` in `tests/kafka_integration.rs` runs the test executable again as a child, waits for it to exit, and `kill_on_drop` kills it if that wait fails.
No other Kafka test starts a process of its own.
The mark lands on a different test from run to run, on unit tests with no broker as well.
It appears only while several test processes are starting at once.
It does not reproduce with `--test-threads 1`, and nextest counts a leaky test as passed.

## Before opening a PR — the gates CI enforces

```sh
cargo fmt -- --check
cargo clippy --all-features --all-targets -- -D warnings
cargo clippy --no-default-features --all-targets -- -D warnings
cargo publish --dry-run --all-features
```

Clippy is also gated per backend, because `--all-features` and
`--no-default-features` can both be clean while a single-backend build is not:
an item whose only callers sit behind a feature gate that set does not enable
is dead code there and nowhere else. The `feature-lint` job runs this over each
row of the table above, plus the two publisher-only SNS builds (`pub-aws-sns`
and `pub-aws-sns,metrics`) that no coverage entry compiles on their own:

```sh
cargo clippy --lib --no-default-features --features <backend-feature-set> -- -D warnings
```

`--lib` rather than `--all-targets`: the `coverage` matrix already builds every
other target for these same feature sets, so a test that fails to compile under
one of them fails there. What this job adds is the lint pass over the library,
which is where a feature-gated item goes dead.

CI also runs `cargo audit --deny warnings`.

## Rehearsing a release

Releases run through the **Publish** workflow
([`.github/workflows/publish.yml`](.github/workflows/publish.yml)), dispatched
manually with a `bump` of `patch`/`minor`/`major` (or `none` to re-run a
release whose version commit already landed).

### The commit being released must have a green CI run

Before anything else, the workflow resolves the `ci.yml` run for the commit it
is about to release and refuses to go on unless every leg — `check`,
`feature-lint`, `msrv`, `audit` and all seven `coverage` entries — completed
successfully
([`.github/scripts/require-green-ci.sh`](.github/scripts/require-green-ci.sh)).

**A missing run fails the gate.** `ci.yml` has a `paths:` filter, so a commit
that touches only workflows, docs, bench charts or the bench results document
gets no run at all (charts and the results document get `charts.yml`, which
runs only the chartgen byte-compare) — which is how v0.13.0
came to be published from a commit no test job ever saw. The checks that were
green on it (CodeQL, the docs Workers build) say nothing about the crate, so
the gate names the `ci.yml` legs it wants rather than accepting "all checks
passed". An unfinished run is not a pass either.

The practical consequence: **cut a release from a commit that actually ran
CI**. If `main`'s head is a docs- or workflow-only commit, the gate will stop
the release; release from before it, or land a change under one of `ci.yml`'s
`paths:` entries first. The same holds for a chart-only or results-only commit. On a `bump: <x>` dispatch the release commit is created
by the job and has no CI of its own by construction, so the gate checks its
parent and a follow-up step asserts the release commit differs from that parent
by nothing but the version bump.

The gate is an ordinary script, so you can ask it for the same verdict from a
terminal — the quickest way to find out why a release stopped:

```sh
GITHUB_REPOSITORY=<owner>/<repo> .github/scripts/require-green-ci.sh <commit-ish>
```

The argument is resolved to a full SHA first, so an abbreviated SHA, a tag or a
branch name all work.

### Rehearsing with `dry_run`

Because a crate version cannot be unpublished, the workflow takes a `dry_run`
input that rehearses the whole job without shipping anything:

```sh
gh workflow run publish.yml --ref <branch> -f bump=patch -f dry_run=true
```

A rehearsal runs every step of the real release — the version bump, the
`package.json`/`pnpm-lock.yaml` sync, the GPG-signed release commit and
annotated tag, the pure-version-bump assertion, the changelog generation and
the working-tree guard — and withholds only the three effects that cannot be
taken back:

| Step | Real release | `dry_run: true` |
|---|---|---|
| Push the release commit and tag | pushed with `--follow-tags` | verified locally with `git log --show-signature` and `git tag -v`, not pushed |
| Publish to crates.io | `cargo publish` | `cargo publish --dry-run` (no auth token minted) |
| Create GitHub release | `gh release create` | asserts the notes file exists, prints the command |

Two steps are downgraded rather than withheld, both for the same reason: a
rehearsal is normally dispatched from the branch that changes `publish.yml`,
and such a branch touches no path in `ci.yml`'s filter and carries only `ci:`
commits.

- **Empty release notes** fail a real release and only **warn** on a rehearsal
  — every commit in the branch's range is a `ci:` one, which `cliff.toml`
  skips. The rehearsal substitutes a stand-in file and carries on.
- **The CI gate** fails a real release and only **warns** on a rehearsal — such
  a branch has no `ci.yml` run to be green, so hard-failing would make the
  rehearsal useless for the one change it exists to validate. The verdict is
  still resolved and printed in full.

In both cases stopping would leave the later steps untested, and a rehearsal
publishes nothing, so there is no bad release to prevent.

Run one on a branch after changing `publish.yml`; the `bump: <x>` path is
otherwise only ever exercised by a real release.

## Conventions

- **Commit messages** follow [Conventional Commits](https://www.conventionalcommits.org)
  (e.g. `feat(nats): ...`, `fix(kafka): ...`, `docs(readme): ...`).
- There is **no CHANGELOG** — releases are cut with `release: vX.Y.Z` commits.
- The crate is licensed **MIT**.

### Third-party actions are pinned to a commit SHA

Every `uses:` in `.github/workflows/` names a full 40-character commit SHA with
the release it corresponds to in a trailing comment:

```yaml
- uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803 # v6.1.0
```

A tag or a branch is a ref its owner can repoint at any commit, so an action
reviewed once can execute something else on the next run — including a tag that
carries a version number, which is a label rather than an immutability
guarantee. `publish.yml` is the sharpest case, because it holds `contents:write`
and `id-token:write`, imports the release signing key and mints a crates.io
token. `ci.yml` and `docs-build.yml` hold only `contents: read`, but they are
not exempt: they write the `Swatinem/rust-cache` entries that the publish job
later restores, so an action compromised there reaches the release path through
the cache.

When adding or upgrading an action, resolve the ref to its commit and pin that:

```sh
gh api repos/<owner>/<repo>/git/ref/tags/<tag> --jq '.object.sha'   # deref via
gh api repos/<owner>/<repo>/git/tags/<sha> --jq '.object.sha'       # if annotated
```

Update the trailing comment in the same edit — a SHA whose comment names the
wrong release is worse than no comment.
