# Rate Limiting

```haskell
import Arbiter.RateLimit

-- Cap sends per recipient domain, with a tighter budget for bulk mail
transactional, bulk :: RateLimitPolicy
transactional = tokenBucket "transactional" 100 1 -- 100/second, burst 100
bulk          = tokenBucket "bulk" 1000 3600      -- 1000/hour, burst 1000

instance HasRateLimit EmailPayload where
  rateLimitFor =
    chooseWhen isTransactional
      (limitBy transactional recipientDomain)
      (limitBy bulk recipientDomain)
  rateLimitCost p = fromIntegral (length (recipients p))  -- default 1

-- Burst 50, then 10 per second
api = RateLimitPolicy {policyPrefix = "api", policyMax = 50, policyRefill = 10, policyInterval = 1}

-- Daily quota: no refill, reset by a cron at midnight
daily = RateLimitPolicy {policyPrefix = "daily", policyMax = 1000, policyRefill = 0, policyInterval = 86400}
void $ resetRateLimitBuckets (policyPrefixOf daily)

-- Buckets survive a crash (unlogged by default, slower when durable)
result <- Mig.runMigrationsForRegistry (Proxy @AppRegistry) connStr "arbiter"
  Mig.defaultMigrationConfig {Mig.rateLimitDurability = Mig.Durable}
```

> [!IMPORTANT]
> Tokens are spent at claim. Retries and redeliveries spend them again.

## Vendor Returns HTTP 429

```haskell
processEmail job cbs = do
  outcome <- liftIO $ postToVendor (Arb.payload job)
  case outcome of
    TooManyRequests retryAfter -> do
      -- Empty this key's bucket. Tokens stop at zero.
      traverse_ (\key -> addRateLimitTokens key (-1000)) (Arb.jobRateLimitKey (Arb.payloadKeys job))
      Worker.nackAfter cbs job retryAfter
    Sent -> Worker.ack cbs job

-- The whole vendor is throttled: halve the refill, restore it later
void $ setRateLimit transactional {policyRefill = policyRefill transactional / 2}
void $ clearRateLimit transactional
```

> [!IMPORTANT]
> In a `transactionalWorkerConfig` handler the bucket update rolls back with
> the retry.
