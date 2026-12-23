# Changelog

All notable changes to `pushshift_python` are documented here.

## Unreleased

- CI uploads the wheel and sdist (kept 14 days) when the packaged files change.

### Changed
- CI: jobs are skipped when a change cannot affect them (rules in `ci.yml`).

## 0.1.1 - 2026-10-18

- Replaced the development extra's Git URL with published `dyno-lab` so PyPI
  accepts the distribution metadata.

## 0.1.0 - 2026-10-17

- Packaged the public `pushshift_python` facade and its query, analytics,
  modeling, and utility modules for installation from PyPI.
- Declared runtime dependencies from `requirements.txt` and added a
  release-triggered trusted-publishing workflow.
- Added the portfolio-standard governance, continuity, and contributor baseline files.
