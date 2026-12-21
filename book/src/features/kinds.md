# Payload Kinds

A kind labels each job, for admin UI filters and per-kind metrics. Every payload has a `HasKind` instance.

```haskell
import GHC.Generics (Generically (..))

-- Label each job with its constructor name
data EmailPayload
  = SendWelcome Text Text
  | SendReceipt Text Int
  deriving stock (Generic)
  deriving (Arb.HasKind) via (Generically EmailPayload)
  deriving (Arb.HasRateLimit, Arb.HasConcurrency, Arb.HasCron) via (Arb.Defaults EmailPayload)
-- kindOf (SendReceipt "alice@example.com" 7) == Just "SendReceipt"
-- kindsFor @EmailPayload                     == ["SendWelcome", "SendReceipt"]

-- Leave each job unlabelled
data ImagePayload = ResizeImage Text Int Int
  deriving (Arb.HasKind, Arb.HasRateLimit, Arb.HasConcurrency, Arb.HasCron) via (Arb.Defaults ImagePayload)
```

## Custom Labels

```haskell
-- Lowercase labels from a separate enum
data EmailKind = Welcome | Receipt | PasswordReset
  deriving stock (Bounded, Enum, Show)

emailKindText :: EmailKind -> Text
emailKindText = T.toLower . T.pack . show

data Notification = Notification {notificationKind :: EmailKind, notificationTo :: Text}
  deriving (Arb.HasRateLimit, Arb.HasConcurrency, Arb.HasCron) via (Arb.Defaults Notification)

instance Arb.HasKind Notification where
  kindOf = Just . emailKindText . notificationKind
  kindsFor = map emailKindText [minBound .. maxBound]
```

> [!IMPORTANT]
> `kindsFor` must list every label `kindOf` returns. Metrics and stats skip the rest.

## Labels from a Wrapped Payload

```haskell
data Envelope = Envelope {envelopeTraceId :: Text, envelopePayload :: EmailPayload}
  deriving (Arb.HasRateLimit, Arb.HasConcurrency, Arb.HasCron) via (Arb.Defaults Envelope)

instance Arb.HasKind Envelope where
  kindOf = Just . Arb.constructorKind . envelopePayload
  kindsFor = Arb.constructorKinds @EmailPayload
```

API details: [`Arbiter.Core.Job.Kind`](https://arbiterq.dev/arbiter-core/Arbiter-Core-Job-Kind.html).
