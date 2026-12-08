{-# LANGUAGE OverloadedStrings #-}

-- | Cross-process coordination for database gauge scans.
module Arbiter.Otel.Gauges.Coordination
  ( RefreshSource (..)
  , ScanAbandoned
  , prepareRefreshSource
  ) where

import Arbiter.Core.Job.Schema (SchemaName, TableName)
import Arbiter.Core.MonadArbiter (MonadArbiter)
import Arbiter.Core.Operations (Shared (..), gateNameFor, runGatedShared)
import Arbiter.Core.Threads (micros)
import Arbiter.Worker.Logger (LogConfig, LogLevel (Warning), tryLog)
import Control.Exception (Exception (..), SomeException)
import Data.IORef (newIORef, readIORef, writeIORef)
import Data.Text (Text)
import Data.Time (NominalDiffTime)
import System.Timeout (timeout)
import UnliftIO.Exception (tryAny)

import Arbiter.Otel.Gauges.Cache (Snapshot)
import Arbiter.Otel.Gauges.Scan (scanSnapshot)

-- | Prepared refresh operation and timing values. An abandoned scan yields
-- 'ScanAbandoned'. @Right Nothing@ means the round took no reading and the cache keeps
-- its last one.
data RefreshSource = RefreshSource
  { runRefresh :: IO (Either SomeException (Maybe (Shared Snapshot)))
  , minimumDelay :: NominalDiffTime
  }

-- | A scan that outlived the freshness window while a fresh reading stood in for it.
data ScanAbandoned = ScanAbandoned
  deriving stock (Show)

instance Exception ScanAbandoned where
  displayException _ = "Gauge scan outlived the freshness window, abandoned"

-- | Gate interval as a fraction of the refresh interval. Below one for
-- consecutive gate acquisitions by the same replica.
gateIntervalFactor :: NominalDiffTime
gateIntervalFactor = 0.9

-- | Prepare a coordinated refresh operation for one queue set.
prepareRefreshSource
  :: (MonadArbiter m)
  => LogConfig
  -> (forall a. m a -> IO a)
  -> SchemaName
  -> [(TableName, [Text])]
  -> NominalDiffTime
  -> NominalDiffTime
  -- ^ How old a reading may be before it is stale.
  -> IO Bool
  -- ^ Whether the local cache is stale.
  -> IO RefreshSource
prepareRefreshSource logCfg runDb schema queueKinds refreshInterval freshnessWindow cacheIsStale = do
  gateCache <- newIORef Nothing
  pure
    RefreshSource
      { runRefresh = refresh gateCache
      , minimumDelay = gateInterval
      }
  where
    gateInterval = gateIntervalFactor * refreshInterval
    queueTables = map fst queueKinds
    scan = scanSnapshot freshnessWindow schema queueKinds

    refresh gateCache = tryAny (resolveGate gateCache) >>= either (pure . Left) sharedScan

    sharedScan gate =
      bounded (runDb (runGatedShared schema gate gateInterval freshnessWindow scan)) >>= \case
        Right (Just (Unreadable why)) -> localScan why
        outcome -> pure outcome

    -- Fixed for the registration. A long name takes a query of its own.
    resolveGate gateCache =
      readIORef gateCache
        >>= maybe (runDb (gateNameFor "refresh-gauges" queueTables) >>= \gate -> gate <$ writeIORef gateCache (Just gate)) pure

    -- A scan that outlives the freshness window is abandoned when a fresh reading
    -- stands in for it. Only unblocks a driver that yields to the runtime.
    bounded :: IO (Maybe (Shared Snapshot)) -> IO (Either SomeException (Maybe (Shared Snapshot)))
    bounded act = do
      stale <- cacheIsStale
      if stale
        then tryAny act
        else (>>= maybe (Left (toException ScanAbandoned)) Right) <$> tryAny (timeout (micros freshnessWindow) act)

    -- An unreadable payload falls back to a local scan when the cache is stale.
    localScan why = do
      tryLog logCfg Warning ("Shared gauge payload unreadable, scanning locally: " <> why)
      stale <- cacheIsStale
      if stale then tryAny (Just . Ran <$> runDb scan) else pure (Right Nothing)
