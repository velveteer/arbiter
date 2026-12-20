{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}
{-# OPTIONS_GHC -fdefer-type-errors -Wno-deferred-type-errors #-}

-- | The compile errors registry mistakes produce. Each case compiles with its type
-- error deferred, then runs and checks the message GHC recorded.
module Test.Arbiter.Simple.TypeErrors (spec) where

import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types (defaultJob)
import Arbiter.Core.QueueRegistry (CronSpec (..), OverlapPolicy (..), Queue, QueueSpec (..), RegistryTables (..))
import Arbiter.Test.Setup (mkTime)
import Arbiter.Worker.Cron (CronJob (..), TickKind (..), queueCronJobs)
import Control.Exception (TypeError (..), evaluate, try)
import Control.Monad (void)
import Data.Aeson (FromJSON, ToJSON)
import Data.ByteString (ByteString)
import Data.Foldable (traverse_)
import Data.Proxy (Proxy (..))
import Data.Text (Text)
import GHC.Generics (Generic)
import Test.Hspec (Expectation, Spec, describe, expectationFailure, it, shouldContain)
import UnliftIO (bracket)

import Arbiter.Simple (SimpleDb, createSimpleEnv, destroySimpleEnv, runSimpleDb)

newtype EmailPayload = SendEmail Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)

newtype SmsPayload = SendSms Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, ToJSON)

type Registry = '[Queue "type_errors_email" EmailPayload]

type DuplicatePayload = '[Queue "type_errors_a" EmailPayload, Queue "type_errors_b" EmailPayload]

type DuplicateTable = '[Queue "type_errors_same" EmailPayload, Queue "type_errors_same" SmsPayload]

type DuplicateCron =
  '[ Queue "type_errors_a" EmailPayload `WithCron` '[Schedule "nightly" "0 3 * * *" SkipOverlap]
   , Queue "type_errors_b" SmsPayload `WithCron` '[Schedule "nightly" "0 4 * * *" SkipOverlap]
   ]

type UnbuiltCron = '[Queue "type_errors_email" EmailPayload `WithCron` '[Schedule "unbuilt" "0 3 * * *" SkipOverlap]]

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

  it "names a cron schedule declared twice" $
    void (evaluate (length (registryCronSchedules (Proxy @DuplicateCron))))
      `failsWith` "Duplicate cron schedule name in registry: \"nightly\""

  it "names a cron schedule with no builder" $
    traverse_
      (\cron -> evaluate (builder cron Live (mkTime 2026 1 1 0 0 0)))
      (queueCronJobs @EmailPayload @(SimpleDb UnbuiltCron IO))
      `failsWith` "EmailPayload \"unbuilt\""

  it "asks for the payload type a call can't infer" $
    inRegistry (Proxy @Registry) (void (HL.listDLQJobs 50 0))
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
