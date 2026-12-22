# dacfy | Data as Code for ClickHouse

[![Test](https://github.com/nicola-strappazzon/dacfy/actions/workflows/test.yaml/badge.svg?branch=main)](https://github.com/nicola-strappazzon/dacfy/actions/workflows/test.yaml)
[![Latest Release](https://img.shields.io/github/release/nicola-strappazzon/dacfy)](https://github.com/nicola-strappazzon/dacfy/releases)

A simple way to use pipelines for data transformation: define your databases, tables, materialized views, and **populate** or **backfill** them, all in a single step using a YAML file. Then, deploy everything from the terminal and rollback just as easily, without effort or added complexity. Of course, with this tool you can use it to versioning code, integrate it into a CI/CD, and maybe more.

To understand exactly what this tool does, I’ve included a series of curated [examples](https://github.com/nicola-strappazzon/cht/tree/main/examples) that have been reorganized to help you grasp how it works much more clearly.

## ClickHouse connection

Configure the ClickHouse connection with environment variables:

```bash
export DACFY_HOST=clickhouse.example.com:9000
export DACFY_USER=analytics
export DACFY_PASSWORD=secret
export DACFY_TLS=true
export DACFY_TLS_INSECURE=false
```

The corresponding flags (`--host`, `--user`, `--password`, `--tls`, and
`--tls-insecure`) take precedence over these variables.

Verify the connection with:

```bash
dacfy ping
```

## Main pipelines file

See the [main pipelines file documentation](docs/pipelines.md) to run create
and backfill steps in order from one file.

## Table indexes

See the [table indexes documentation](docs/indexes.md) to create data skipping
indexes inside `CREATE TABLE`, together with the columns.

## Tasks

See the [tasks documentation](docs/tasks.md) to keep named queries in a
manifest, list them with `dacfy tasks foo.yaml`, run one with
`dacfy task sync foo.yaml`, or keep one running on a cron schedule with
`--cron "*/5 * * * *"`. Scheduled runs print one log line with a timestamp
and fresh metrics per run.

## Test existing data

See the [testing documentation](docs/tests.md) to validate transformations,
uniqueness, field rules, and query row counts and durations against existing
data.

## Installation

### macOS

Using [Homebrew](https://brew.sh/):

```bash
brew install nicola-strappazzon/tap/dacfy
```

The Homebrew cask automatically removes the macOS quarantine attribute from the
installed binary. No manual `xattr` command is needed. This applies only on macOS.

### From source

If you have Go installed, you can install the dacfy binary like this:

```bash
go install github.com/nicola-strappazzon/dacfy@latest
```

The binary will be placed in your `GOBIN` directory, which defaults to `~/go/bin`. Depending on how Go is installed, this directory may or may not be in your `PATH`.

### Linux (DEB)

This method works on Debian, Ubuntu, and related distributions. The example below is for Intel/AMD systems. For ARM architectures, replace "amd64" with "arm64" in both commands.

```bash
curl -LO https://github.com/nicola-strappazzon/dacfy/releases/latest/download/dacfy_amd64.deb
sudo apt install ./dacfy_amd64.deb
```

### Linux (RPM)

This method works on RHEL, CentOS, Fedora, Amazon Linux, SUSE, Mandriva, Oracle Linux, and similar distributions. The example below is for Intel/AMD systems. For ARM architectures, replace "amd64" with "arm64" in both commands.

```bash
curl -LO https://github.com/nicola-strappazzon/dacfy/releases/latest/download/dacfy_amd64.rpm
sudo rpm -Uvh dacfy_amd64.rpm
```

### Windows

A Windows build is currently unavailable, but the Linux build works fine under WSL.

> [!WARNING]
> This project is under active development and may be unstable. Use at your own risk.

## Release validation

The [Release Check workflow](.github/workflows/release-check.yml) validates the
GoReleaser configuration, builds a snapshot, and installs its generated cask in a
temporary Homebrew prefix on macOS. It checks that quarantine is removed and the
CLI starts successfully, without publishing a release or changing existing
Homebrew installations.
