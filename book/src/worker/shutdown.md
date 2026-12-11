# Graceful Shutdown

Install signal handlers after the worker configurations exist. Pass the same
pools to `shutdownWorkerPools` and `runWorkerPoolsIn`:

```haskell
import System.Posix.Signals qualified as Signals

emailConfig <- Worker.transactionalWorkerConfig 3 processEmail
imageConfig <- Worker.transactionalWorkerConfig 2 processImage

let workers = (emailConfig, imageConfig)
    shutdown = Signals.Catch $ Worker.shutdownWorkerPools workers
void $ Signals.installHandler Signals.sigTERM shutdown Nothing
void $ Signals.installHandler Signals.sigINT shutdown Nothing

Worker.runWorkerPoolsIn (ArbS.withSimpleDb (Proxy @AppRegistry) connStr "arbiter") workers
```

The dispatcher stops claiming and waits for in-flight jobs. `runWorkerPoolsIn`
returns when they finish or after `gracefulShutdownTimeout` (default 30
seconds, `Nothing` waits indefinitely). A job still
running at the timeout is left unfinalized and redelivered after its
lease expires.
