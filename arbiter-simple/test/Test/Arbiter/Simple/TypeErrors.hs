{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE DerivingVia #-}
{-# LANGUAGE OverloadedStrings #-}
{-# OPTIONS_GHC -fdefer-type-errors -Wno-deferred-type-errors -Wno-missing-methods #-}

-- | The compile errors registry mistakes produce. Each case compiles with its type
-- error deferred, then runs and checks the message GHC recorded.
module Test.Arbiter.Simple.TypeErrors (spec) where

import Arbiter.Core.Admin qualified as Admin
import Arbiter.Core.Concurrency.Spec (HasConcurrency (..))
import Arbiter.Core.Cron (HasCron (..))
import Arbiter.Core.Defaults (Defaults (..))
import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Kind (HasKind (..))
import Arbiter.Core.Job.Types (defaultJob)
import Arbiter.Core.QueueRegistry (Queue)
import Arbiter.Core.RateLimit.Spec (HasRateLimit (..))
import Control.Exception (TypeError (..), evaluate, try)
import Control.Monad (void)
import Data.Aeson (FromJSON, ToJSON)
import Data.ByteString (ByteString)
import Data.Proxy (Proxy (..))
import Data.Text (Text)
import GHC.Generics (Generic)
import Test.Hspec (Expectation, Spec, describe, expectationFailure, it, shouldContain)
import UnliftIO (bracket)

import Arbiter.Simple (SimpleDb, createSimpleEnv, destroySimpleEnv, runSimpleDb)

newtype EmailPayload = SendEmail Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasConcurrency, HasCron, HasKind, HasRateLimit) via (Defaults EmailPayload)

newtype SmsPayload = SendSms Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)
  deriving (HasConcurrency, HasCron, HasKind, HasRateLimit) via (Defaults SmsPayload)

-- | Empty instances, which skip the required methods.
newtype EmptyPayload = EmptyPayload Text

instance HasKind EmptyPayload

instance HasRateLimit EmptyPayload

instance HasConcurrency EmptyPayload

instance HasCron EmptyPayload

type Registry = '[Queue "type_errors_email" EmailPayload]

type DuplicatePayload = '[Queue "type_errors_a" EmailPayload, Queue "type_errors_b" EmailPayload]

type DuplicateTable = '[Queue "type_errors_same" EmailPayload, Queue "type_errors_same" SmsPayload]

spec :: ByteString -> Spec
spec connStr = describe "registry mistakes" $ do
  it "names a payload type missing from the registry" $
    inRegistry (Proxy @Registry) (void (HL.insertJob (defaultJob (SendSms "hi"))))
      `failsWith` "Payload type SmsPayload not found in registry"

  it "names a payload type registered twice" $
    inRegistry (Proxy @DuplicatePayload) (void (HL.insertJob (defaultJob (SendEmail "hi"))))
      `failsWith` "Duplicate payload type in registry: EmailPayload"

  it "names a table registered twice" $
    inRegistry (Proxy @DuplicateTable) (void (HL.insertJob (defaultJob (SendEmail "hi"))))
      `failsWith` "Duplicate table name in registry: \"type_errors_same\""

  it "rejects an empty HasKind instance" $
    void (evaluate (kindOf (EmptyPayload "x")))
      `failsWith` "Write kindOf and kindsFor, or derive HasKind through Generically or Defaults"

  it "rejects an empty HasRateLimit instance" $
    void (evaluate (rateLimitFor @EmptyPayload))
      `failsWith` "Write rateLimitFor or derive HasRateLimit through Defaults"

  it "rejects an empty HasConcurrency instance" $
    void (evaluate (concurrencyFor @EmptyPayload))
      `failsWith` "Write concurrencyFor or derive HasConcurrency through Defaults"

  it "rejects an empty HasCron instance" $
    void (evaluate (cronSchedules @EmptyPayload))
      `failsWith` "Write cronSchedules or derive HasCron through Defaults"

  it "asks for the payload type a call can't infer" $
    inRegistry (Proxy @Registry) (void (Admin.listDLQJobs 50 0))
      `failsWith` "Name its payload type with a type application"

  it "names a monad that can't run arbiter operations" $
    void (HL.insertJob @EmailPayload @IO (defaultJob (SendEmail "hi")))
      `failsWith` "Can't run an arbiter operation in IO."
  where
    inRegistry :: Proxy registry -> SimpleDb registry IO () -> IO ()
    inRegistry proxy action =
      bracket (createSimpleEnv proxy connStr "arbiter_type_errors") destroySimpleEnv (`runSimpleDb` action)

failsWith :: IO () -> String -> Expectation
failsWith action expected = do
  result <- try action
  case result of
    Left (TypeError message) -> message `shouldContain` expected
    Right () -> expectationFailure ("Compiled without the error: " <> expected)
