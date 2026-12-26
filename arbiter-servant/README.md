# arbiter-servant

REST API for managing and monitoring Arbiter job queues, built on Servant.

```haskell
{-# LANGUAGE DataKinds #-}
{-# LANGUAGE DeriveGeneric #-}
{-# LANGUAGE DerivingStrategies #-}
{-# LANGUAGE DerivingVia #-}
{-# LANGUAGE OverloadedStrings #-}

import Arbiter.Core (QueuePayload (..))
import Arbiter.Servant (JobPayloadRegistry (..), Queue, createArbiterServer, runArbiterAPI)
import Arbiter.Simple (createSimpleEnv, runSimpleDb)
import Data.Aeson (FromJSON, ToJSON)
import Data.ByteString (ByteString)
import Data.Text (Text)
import GHC.Generics (Generic, Generically (..))

data EmailPayload = SendEmail {to :: Text, subject :: Text, body :: Text}
  deriving stock (Generic)
  deriving (FromJSON, ToJSON) via (Generically EmailPayload)

instance QueuePayload EmailPayload

type AppRegistry = Registry "arbiter" '[ Queue "email_queue" EmailPayload ]

connStr :: ByteString
connStr = "host=localhost dbname=arbiter"

main :: IO ()
main = do
  -- Run the Arbiter migrations first.
  -- Live SSE updates also need enableEventStreaming = True.
  env <- createSimpleEnv AppRegistry connStr
  config <- createArbiterServer (runSimpleDb env)
  runArbiterAPI 8080 config
```

`createArbiterServer` takes any backend runner, so a hasql application passes
`runHasqlDb env` and the server shares that env's pool and listener.

A queue with a handler result is `QueueWithResult "email_queue" EmailPayload
Report`. Import `QueueSpec (..)` for the constructor.

See the [Arbiter guide](https://arbiterq.dev/docs/) for installation, setup, and examples.
