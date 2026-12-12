# Payload Kinds

```haskell
-- Label each job with its constructor name, for admin UI filters and per-kind metrics
data EmailPayload
  = SendWelcome Text Text
  | SendReceipt Text Int
  deriving stock (Generic)

instance Arb.HasKind EmailPayload
-- kindOf (SendReceipt "alice@example.com" 7) == Just "SendReceipt"
-- kindsFor @EmailPayload                     == ["SendWelcome", "SendReceipt"]
```

## Custom Labels

```haskell
-- Lowercase labels from a separate enum
data EmailKind = Welcome | Receipt | PasswordReset
  deriving stock (Bounded, Enum, Show)

emailKindText :: EmailKind -> Text
emailKindText = T.toLower . T.pack . show

data Notification = Notification {notificationKind :: EmailKind, notificationTo :: Text}

instance Arb.HasKind Notification where
  kindOf = Just . emailKindText . notificationKind
  kindsFor = map emailKindText [minBound .. maxBound]
```

> [!IMPORTANT]
> `kindsFor` must list every label `kindOf` returns. Metrics and stats skip the rest.

## Labels from a Wrapped Payload

```haskell
data Envelope = Envelope {envelopeTraceId :: Text, envelopePayload :: EmailPayload}

instance Arb.HasKind Envelope where
  kindOf = Just . Arb.constructorKind . envelopePayload
  kindsFor = Arb.constructorKinds @EmailPayload
```

API details: [`Arbiter.Core.Job.Kind`](https://arbiterq.dev/arbiter-core/Arbiter-Core-Job-Kind.html).
