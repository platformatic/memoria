# Development

See [CONTRIBUTING.md](../CONTRIBUTING.md) for prerequisites, test service setup, pull requests, and DCO sign-off.

This repository uses pnpm workspaces. Run these commands from the repository root:

```sh
pnpm install
pnpm build
```

Each package builds into its own `dist` directory.

## Checks

```sh
pnpm typecheck
pnpm lint
pnpm test
pnpm test:coverage
```

Backend service requirements and integration-test configuration are documented in the [Valkey package](../packages/memoria-providers-valkey/README.md#development). Package test suites run sequentially.

Coverage checks require 100% statements, branches, functions, and lines for each source file. Configuration lives in `test/config/c8-config.json`. Each package writes its reports into its own `coverage/` directory. Core tests include real hosting workers, graceful shutdown, abrupt worker termination, and a runtime shim without `postMessageToThread`.

See [design.md](design.md) for dependency semantics, worker topology, and the rationale behind the public contracts.
