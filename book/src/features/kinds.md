# Payload Kinds

A kind labels each job, for admin UI filters and per-kind metrics. Jobs are unlabelled by default.

```haskell
-- Label each job with its constructor name
data EmailPayload
  = SendWelcome Text Text
  | SendReceipt Text Int
  deriving stock (Generic)
  deriving (FromJSON, ToJSON) via (Generically EmailPayload)

instance Arb.QueuePayload EmailPayload where
  jobKinds = Arb.constructorKinds
-- Arb.kindOf (SendReceipt "alice@example.com" 7) == Just "SendReceipt"
-- Arb.kindsFor @EmailPayload                     == ["SendWelcome", "SendReceipt"]
```

## Custom Labels

```haskell
-- Lowercase labels from a separate enum
data EmailKind = Welcome | Receipt | PasswordReset
  deriving stock (Bounded, Enum, Generic, Show)
  deriving (FromJSON, ToJSON) via (Generically EmailKind)

emailKindText :: EmailKind -> Text
emailKindText = T.toLower . T.pack . show

data Notification = Notification {notificationKind :: EmailKind, notificationTo :: Text}
  deriving stock (Generic)
  deriving (FromJSON, ToJSON) via (Generically Notification)

instance Arb.QueuePayload Notification where
  jobKinds = Arb.Kinds
    { Arb.kindLabels = map emailKindText [minBound .. maxBound]
    , Arb.kindLabel = Just . emailKindText . notificationKind
    }
```

> [!IMPORTANT]
> `kindLabels` must list every label `kindLabel` returns. Metrics and stats skip the rest.

## Labels from a Wrapped Payload

```haskell
import Data.Functor.Contravariant (contramap)

data Envelope = Envelope {envelopeTraceId :: Text, envelopePayload :: EmailPayload}
  deriving stock (Generic)
  deriving (FromJSON, ToJSON) via (Generically Envelope)

instance Arb.QueuePayload Envelope where
  jobKinds = contramap envelopePayload Arb.constructorKinds
```

API details: [`Arbiter.Core.Job.Kind`](https://arbiterq.dev/arbiter-core/Arbiter-Core-Job-Kind.html).
