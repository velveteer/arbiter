# Installation

Arbiter needs PostgreSQL 13 or later. CI tests 17 and 19.

`cabal.project`:

```text
source-repository-package
  type: git
  location: https://github.com/velveteer/arbiter.git
  tag: <commit-sha>
  subdir:
    arbiter-core
    arbiter-worker
    arbiter-migrations
    arbiter-simple
    arbiter-libpq
```

`stack.yaml`:

```yaml
extra-deps:
  - git: https://github.com/velveteer/arbiter.git
    commit: <commit-sha>
    subdirs:
      - arbiter-core
      - arbiter-worker
      - arbiter-migrations
      - arbiter-simple
      - arbiter-libpq
```

- Orville: `arbiter-orville` in place of `arbiter-simple`
- hasql: `arbiter-hasql` in place of `arbiter-simple` and `arbiter-libpq`, plus `pqi-ffi` or `pqi-native` in `build-depends`
- REST API and admin UI: `arbiter-servant` and `arbiter-servant-ui`, plus `arbiter-servant-openapi` for `/openapi.json`
- OpenTelemetry: `arbiter-otel`

## GHC 9.14

Until `postgresql-simple` and `insert-ordered-containers` widen their bounds:

```text
allow-newer:
  insert-ordered-containers:base,
  postgresql-simple:base,
  postgresql-simple:template-haskell
```
