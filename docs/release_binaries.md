# Releasing the print-bmp* example binaries

The `BMP examples` workflow (`.github/workflows/bmp-examples.yml`) builds
`print-bmp` and `print-bmp-stats` for `x86_64-unknown-linux-gnu` on Ubuntu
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
both crates.io publishing and its own artifact upload, so the binaries attached
here are the release's only assets. Pass `--stable` to cut a normal release instead; that re-enables the full
release path, including crates.io publishing.

Binaries carry the commit SHA they were built from, and the script warns when
that SHA is not the tagged commit — an artifact from `main` is not necessarily
the code behind the tag.

## Cutting a full release

Publishing a GitHub release runs `.github/workflows/release.yml`, which builds
via `ci.yml` and `bmp-examples.yml` and attaches everything matching
`netgauze-*` in one upload. The `ci.yml` RPM/DEB and `pcap-decoder` builds were
removed, so the example binaries are the only artifacts a release carries.
The release also publishes the crates to crates.io.

Because that workflow is tag-driven (`git describe --tags` in `ci.yml`), the
tag must exist on the GitHub remote before the release is published.