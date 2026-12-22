# Releasing the print-bmp* example binaries

The `BMP examples` workflow (`.github/workflows/bmp-examples.yml`) builds
`print-bmp`, `print-bmp-stats` and `print-bmp-time` for `x86_64-unknown-linux-gnu` on
Ubuntu
24.04, verifies each binary starts inside an Ubuntu 24.04 container, and
publishes them as workflow artifacts named
`netgauze-<example>-<version>-g<sha>-x86_64-unknown-linux-gnu`.

## Shipping the latest binaries as a release

`scripts/create-bmp-release.sh` takes a tag, finds the most recent successful
`BMP examples` run, downloads its binaries and cuts the release:

```bash
scripts/create-bmp-release.sh v0.15.0 --dry-run   # inspect first
scripts/create-bmp-release.sh v0.15.0
```

Useful flags: `--run-id ID` to pin a run, `--branch`/`--target` to change where
the run and tag come from, `--stable` to cut a normal release.

The script marks the release a **prerelease**, which makes `release.yml` skip
its artifact upload, so the binaries attached here are the release's only
assets. Pass `--stable` for a normal release; `release.yml` then builds the
examples again and uploads its own copies alongside the script's.

Binaries carry the commit SHA they were built from, and the script warns when
that SHA is not the tagged commit — an artifact from `main` is not necessarily
the code behind the tag.

Pushes and pull requests no longer build these binaries, so there is no fresh
run on `main` to pick up. Either trigger the workflow manually and pass
`--run-id`, or just publish the release and let `release.yml` build and attach
its own binaries.

## Cutting a full release

Publishing a GitHub release runs `.github/workflows/release.yml`, which calls
`ci.yml` and `bmp-examples.yml` and attaches everything matching `netgauze-*`
in one upload. The RPM/DEB, `pcap-decoder` and crates.io publishing steps were
removed, so the example binaries are all a release carries.

`ci.yml` no longer triggers on tags, so nothing here depends on the tag being
resolvable by `git describe`.