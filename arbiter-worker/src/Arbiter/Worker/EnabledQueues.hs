{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RequiredTypeArguments #-}

-- | Worker queue selection from @ARBITER_ENABLED_QUEUES@.
module Arbiter.Worker.EnabledQueues
  ( getEnabledQueues
  , requestedQueues
  , WorkerPoolSelectionException (..)
  ) where

import Arbiter.Core.QueueRegistry (RegistryTables, registryTableNames)
import Control.Exception (Exception, throwIO)
import Data.Maybe (fromMaybe)
import Data.Text (Text)
import Data.Text qualified as T
import System.Environment (lookupEnv)

-- | A requested queue has no configured pool, or selection is empty.
newtype WorkerPoolSelectionException = WorkerPoolSelectionException Text
  deriving stock (Eq, Show)
  deriving anyclass (Exception)

-- | The environment variable naming the queues a worker process should run.
enabledQueuesEnvVar :: String
enabledQueuesEnvVar = "ARBITER_ENABLED_QUEUES"

-- | Validated, comma-separated queue names from @ARBITER_ENABLED_QUEUES@.
-- Unset or blank selects all registered queues. Unknown names, or a value that names
-- no queues, throw 'WorkerPoolSelectionException'.
getEnabledQueues :: forall registry -> (RegistryTables registry) => IO [Text]
getEnabledQueues registry =
  fromMaybe (registryTableNames registry) <$> requestedQueues registry

-- | Validated names from @ARBITER_ENABLED_QUEUES@, or 'Nothing' when unset or blank.
requestedQueues :: forall registry -> (RegistryTables registry) => IO (Maybe [Text])
requestedQueues registry = do
  rawValue <- lookupEnv enabledQueuesEnvVar
  case T.strip . T.pack <$> rawValue of
    Just trimmed | not (T.null trimmed) -> Just <$> validate trimmed
    _ -> pure Nothing
  where
    validate trimmed =
      let allQueues = registryTableNames registry
          requested = filter (not . T.null) . map T.strip $ T.splitOn "," trimmed
          invalid = filter (`notElem` allQueues) requested
       in case (requested, invalid) of
            ([], _) -> selectionError $ T.pack enabledQueuesEnvVar <> " is set but names no queues"
            (_, []) -> pure requested
            _ ->
              selectionError $
                "Unknown queue names in " <> T.pack enabledQueuesEnvVar <> ": " <> T.intercalate ", " invalid
    selectionError = throwIO . WorkerPoolSelectionException
