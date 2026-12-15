# Contributing to laravel-go-chunk-upload

Thank you for helping. Every kind of contribution is welcome: bug reports, reproductions, failing tests,
parity cases, docs and typo fixes, and new features. Small pull requests are fine.

The general guide is the kit's
[CONTRIBUTING.md](https://github.com/bowerbird-si/package-kit/blob/9f341458eac10a9f8cda5a7d7efe4f4950c8a3a0/CONTRIBUTING.md), and the rules
are the [package standards](https://github.com/bowerbird-si/package-kit/blob/9f341458eac10a9f8cda5a7d7efe4f4950c8a3a0/STANDARDS.md). This
page adds what is specific to this package.

## AI-assisted contributions

Pull requests written with AI coding agents are welcome, on the same bar as any other: a behaviour change
includes a test, `scripts/kit ci` passes before merge, and the pull request says what you checked and what
happened. A failing test on its own is welcome too.

## Run the checks

```sh
scripts/kit ci          # everything CI runs
scripts/kit ci --list   # the steps; run one with scripts/kit ci <step>
```

You need git, Python 3.11 or newer and Go 1.27 or newer.

## Change behaviour

This package follows pion/laravel-chunk-upload, and PHP is the oracle:

1. Add a case to `conformance/cases/` that shows PHP's behaviour.
2. Regenerate the fixtures with `scripts/kit parity regenerate` (it needs Docker for the pinned PHP image)
   and commit them. CI regenerates them again to check the result. If you can't run Docker, open the pull
   request with the case and ask a maintainer to help.
3. Make the Go change and its tests; mark the ability in `parity.toml`.

Never edit generated fixtures by hand. See [conformance/README.md](conformance/README.md).

## Commits and pull requests

Conventional Commits (`fix: …`, `feat(config): …`, `feat!: …` for a breaking change). Describe what you
changed and how you tested it. A breaking change also adds a **Breaking:** line to `CHANGELOG.md`.

If your first CI run is waiting for approval, a maintainer will review it; you don't need to resubmit. A
maintainer reviews every pull request. If you aren't sure where to start, open an issue first.
