# Releasing the print-bmp* example binaries

The `BMP examples` workflow (`.github/workflows/bmp-examples.yml`) builds
`print-bmp` and `print-bmp-stats` for `x86_64-unknown-linux-gnu` on Ubuntu
24.04, verifies each binary starts inside an Ubuntu 24.04 container, and
publishes them as workflow artifacts named
`netgauze-<example>-<version>-g<sha>-x86_64-unknown-linux-gnu`.

## Attaching binaries from a workflow run

Use this to ship the binaries without cutting a full release:

```bash
# Most recent run on main; confirm it is successful before downloading.
RID=$(gh run list --workflow bmp-examples.yml --branch main --status success \
  --limit 1 --json databaseId -q '.[0].databaseId')
mkdir -p art && gh run download "$RID" -D art
gh release create vX.Y.Z art/*/netgauze-print-bmp* --generate-notes
```

The binaries carry the commit SHA they were built from, so check that SHA
matches the release tag: an artifact from `main` is not necessarily the code
behind the tag.

## Cutting a full release

Publishing a GitHub release runs `.github/workflows/release.yml`, which builds
via `ci.yml` and `bmp-examples.yml` and attaches everything matching
`netgauze-*` — the example binaries, RPM/DEB packages and `pcap-decoder` — in
one upload. It also publishes the crates to crates.io, so a release cut here
touches crates.io as well.

Because that workflow is tag-driven (`git describe --tags`), the tag must exist
on the GitHub remote before the release is published.