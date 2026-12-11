# Installation

Add the repository to your project. Replace `arbiter-simple` with
`arbiter-orville` or `arbiter-hasql` in the lists below to use that backend.
Orville also needs `arbiter-libpq` for the listener. Hasql needs a `pqi`
adapter: `pqi-ffi` or `pqi-native`.

**Cabal:** Add this source repository to `cabal.project`:

```text
source-repository-package
  type: git
  location: https://github.com/velveteer/arbiter.git
  tag: <commit-sha>
  subdir:
    arbiter-core
    arbiter-worker
    arbiter-simple
    arbiter-libpq
    arbiter-migrations
```

**Stack:** Add this source repository to `stack.yaml`:

```yaml
extra-deps:
  - git: https://github.com/velveteer/arbiter.git
    commit: <commit-sha>
    subdirs:
      - arbiter-core
      - arbiter-worker
      - arbiter-simple
      - arbiter-libpq
      - arbiter-migrations
```

## GHC 9.14

Until `postgresql-simple` and `insert-ordered-containers` widen their bounds,
add this to `cabal.project`:

```text
allow-newer:
  insert-ordered-containers:base,
  postgresql-simple:base,
  postgresql-simple:template-haskell
```
