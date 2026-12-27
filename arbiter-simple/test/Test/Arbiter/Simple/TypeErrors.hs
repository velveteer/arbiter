{-# LANGUAGE DeriveAnyClass #-}
{-# LANGUAGE OverloadedStrings #-}
{-# LANGUAGE RequiredTypeArguments #-}
{-# OPTIONS_GHC -fdefer-type-errors -Wno-deferred-type-errors #-}

-- | The compile errors registry mistakes produce. Each case compiles with its type
-- error deferred, then runs and checks the message GHC recorded.
module Test.Arbiter.Simple.TypeErrors (spec) where

import Arbiter.Core.HighLevel qualified as HL
import Arbiter.Core.Job.Types (JobId (..), defaultJob)
import Arbiter.Core.QueuePayload (QueuePayload, kindOf)
import Arbiter.Core.QueueRegistry (JobPayloadRegistry (..), Queue)
import Control.Exception (TypeError (..), evaluate, try)
import Control.Monad (void)
import Data.Aeson (FromJSON, ToJSON)
import Data.ByteString (ByteString)
import Data.Text (Text)
import GHC.Generics (Generic)
import Test.Hspec (Expectation, Spec, describe, expectationFailure, it, shouldContain)
import UnliftIO (bracket)

import Arbiter.Simple (SimpleDb, createSimpleEnv, destroySimpleEnv, runSimpleDb)

newtype EmailPayload = SendEmail Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, QueuePayload, ToJSON)

newtype SmsPayload = SendSms Text
  deriving stock (Eq, Generic, Show)
  deriving anyclass (FromJSON, QueuePayload, ToJSON)

-- | A payload with no 'QueuePayload' instance.
newtype BarePayload = BarePayload Text

type EmailRegistry =
  Registry
    "arbiter_type_errors"
    '[Queue "type_errors_email" EmailPayload]

type DuplicatePayload =
  Registry
    "arbiter_type_errors"
    '[Queue "type_errors_a" EmailPayload, Queue "type_errors_b" EmailPayload]

type DuplicateTable =
  Registry
    "arbiter_type_errors"
    '[Queue "type_errors_same" EmailPayload, Queue "type_errors_same" SmsPayload]

spec :: ByteString -> Spec
spec connStr = describe "registry mistakes" $ do
  it "names a payload type missing from the registry" $
    inRegistry EmailRegistry (void (HL.insertJob (defaultJob (SendSms "hi"))))
      `failsWith` "Payload type SmsPayload not found in registry"

  it "names a payload type registered twice" $
    inRegistry DuplicatePayload (void (HL.insertJob (defaultJob (SendEmail "hi"))))
      `failsWith` "Duplicate payload type in registry: EmailPayload"

  it "names a table registered twice" $
    inRegistry DuplicateTable (void (HL.insertJob (defaultJob (SendEmail "hi"))))
      `failsWith` "Duplicate table name in registry: \"type_errors_same\""

  it "names a payload type with no QueuePayload instance" $
    void (evaluate (kindOf (BarePayload "x")))
      `failsWith` "QueuePayload BarePayload"

  it "asks for the payload type a call can't infer" $
    inRegistry EmailRegistry (void (HL.cancelJob (JobId 5)))
      `failsWith` "Name its payload type with a type application"

  it "names a monad that can't run arbiter operations" $
    void (HL.insertJob @EmailPayload @IO (defaultJob (SendEmail "hi")))
      `failsWith` "Can't run an arbiter operation in IO."
  where
    inRegistry :: forall registry -> SimpleDb registry IO () -> IO ()
    inRegistry registry action =
      bracket (createSimpleEnv registry connStr) destroySimpleEnv (`runSimpleDb` action)

failsWith :: IO () -> String -> Expectation
failsWith action expected = do
  result <- try action
  case result of
    Left (TypeError message) -> message `shouldContain` expected
    Right () -> expectationFailure ("Compiled without the error: " <> expected)
