# Contributing to Memoria

Thank you for contributing to Memoria, a dependency-aware cache for Node.js, worker threads, and Valkey/Redis.

## Prerequisites

- Node.js 24.6.0 or later. CI runs on Node.js 24.x and 26.x.
- pnpm, using the version declared in the root `package.json`.
- Docker with Docker Compose for the Valkey integration tests. Core in-memory and worker tests do not require Docker.

## Getting started

```sh
git clone https://github.com/platformatic/memoria.git
cd memoria
pnpm install
pnpm build
```

The repository uses pnpm workspaces:

- `packages/memoria`: the cache interfaces, in-memory cache, and worker transport.
- `packages/memoria-valkey`: the Valkey/Redis cache.

Each package builds into its own `dist` directory. Run the following commands from the repository root unless noted otherwise.

## Development workflow

| Command              | Purpose                                                                  |
| -------------------- | ------------------------------------------------------------------------ |
| `pnpm build`         | Build all packages.                                                      |
| `pnpm typecheck`     | Build the packages and check TypeScript types.                           |
| `pnpm lint`          | Lint package source files and tests.                                     |
| `pnpm format`        | Format package source files and tests. This modifies files.              |
| `pnpm test`          | Build and run all package test suites sequentially.                      |
| `pnpm test:coverage` | Build and run all package test suites sequentially with coverage checks. |

Keep changes focused. Add regression tests for bug fixes, and update documentation when public behavior changes. Follow the surrounding code style and the repository's [agent instructions](AGENTS.md), including its application error conventions.

### Core tests

To run only the core package tests without external services:

```sh
pnpm build
pnpm --filter @platformatic/memoria test
```

These tests include real hosting workers, graceful shutdown, abrupt worker termination, and a runtime shim without `postMessageToThread`.

### Valkey integration tests

The Compose configuration starts Valkey 9 on `127.0.0.1:6379` and three cluster primaries on ports `7001`–`7003`. Check that these ports are available before starting it.

```sh
docker compose up -d --wait
pnpm build
pnpm --filter @platformatic/memoria-valkey test
```

When finished, stop the test services you started:

```sh
docker compose down
```

Use dedicated test instances, not production or shared services. Integration tests write and delete cache data.

To use existing test instances, set `MEMORIA_TEST_SERVER` and `MEMORIA_TEST_CLUSTER` to their endpoint URLs. Defaults are `redis://127.0.0.1:6379` and `redis://127.0.0.1:7001`. See the [Valkey development guide](packages/memoria-valkey/README.md#development) for more details.

### Coverage

Coverage must reach 100% statements, branches, functions, and lines for each source file. Configuration lives in `test/config/c8-config.json`. Reports are written to each package's `coverage/` directory, with an HTML report at `coverage/index.html`.

Name each `*.test.ts` after the source module it covers. Related scenarios can be grouped with `describe`. Integration tests may live under `test/integration/` with the same source basename, so real connections run in a separate process from driver mocks. Support files such as worker fixtures and mock drivers use `.ts` without `.test`.

Run package test suites sequentially to avoid conflicts between integration tests.

## Pull requests

Before submitting a pull request:

1. Run `pnpm typecheck` and `pnpm lint`.
2. Start the Valkey test services and run `pnpm test:coverage`.
3. Check that relevant documentation and examples reflect the change.
4. Sign off your commits as described below.

Explain what changed and why. Include `Fixes #<issue-number>.` in the description when the pull request fixes an issue. Ensure required checks pass and obtain maintainer approval before merging. Use squash and merge.

## Developer Certificate of Origin

All contributions must include a Developer Certificate of Origin (DCO) sign-off. Use the `-s` flag when committing:

```sh
git commit -s -m "docs: Updated the contribution guide."
```

This adds a `Signed-off-by` line to the commit message. Signing off certifies that you have the right to submit the contribution under the project's license.

```
Developer Certificate of Origin
Version 1.1

Copyright (C) 2004, 2006 The Linux Foundation and its contributors.
1 Letterman Drive
Suite D4700
San Francisco, CA, 94129

Everyone is permitted to copy and distribute verbatim copies of this
license document, but changing it is not allowed.


Developer's Certificate of Origin 1.1

By making a contribution to this project, I certify that:

(a) The contribution was created in whole or in part by me and I
    have the right to submit it under the open source license
    indicated in the file; or

(b) The contribution is based upon previous work that, to the best
    of my knowledge, is covered under an appropriate open source
    license and I have the right under that license to submit that
    work with modifications, whether created in whole or in part
    by me, under the same open source license (unless I am
    permitted to submit under a different license), as indicated
    in the file; or

(c) The contribution was provided directly to me by some other
    person who certified (a), (b) or (c) and I have not modified
    it.

(d) I understand and agree that this project and the contribution
    are public and that a record of the contribution (including all
    personal information I submit with it, including my sign-off) is
    maintained indefinitely and may be redistributed consistent with
    this project or the open source license(s) involved.
```

If you want to know how to retroactively add the DCO to your commits,
check out [this guide](https://github.com/src-d/guide/blob/master/developer-community/fix-DCO.md).

## Documentation and help

- [README](README.md): installation and usage examples.
- [API reference](packages/memoria/README.md): methods, lifecycle, workers, and cache contracts.
- [Design](docs/design.md): dependency semantics and implementation decisions.
- [Valkey/Redis cache](packages/memoria-valkey/README.md): backend configuration and limitations.
- [GitHub issues](https://github.com/platformatic/memoria/issues): bug reports and questions.

Contributions are licensed under the [Apache License, Version 2.0](LICENSE.md).
