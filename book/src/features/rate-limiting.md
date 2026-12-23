# Rate Limiting

```haskell
import Arbiter.RateLimit

-- Cap sends per recipient domain, with a tighter budget for bulk mail
standard, bulk :: RateLimitPolicy
standard = tokenBucket "standard" 100 1  -- 100/second, burst 100
bulk     = tokenBucket "bulk" 1000 3600  -- 1000/hour, burst 1000

data EmailPayload = EmailPayload {recipients :: [Text], bulkMail :: Bool}
  deriving (Arb.HasKind, Arb.HasConcurrency, Arb.HasCron) via (Arb.Defaults EmailPayload)

instance HasRateLimit EmailPayload where
  rateLimitFor =
    chooseWhen bulkMail
      (limitBy bulk recipientDomain)
      (limitBy standard recipientDomain)
  rateLimitCost p = fromIntegral (length (recipients p))  -- default 1

-- A payload with no limit derives HasRateLimit through Arb.Defaults

-- Burst 50, then 10 per second
api = RateLimitPolicy {policyPrefix = "api", policyMax = 50, policyRefill = 10, policyInterval = 1}

-- Daily quota: no refill, reset by a cron at midnight
daily = RateLimitPolicy {policyPrefix = "daily", policyMax = 1000, policyRefill = 0, policyInterval = 86400}
void $ resetRateLimitBuckets (policyPrefixOf daily)

-- Buckets survive a crash (unlogged by default, slower when durable)
Mig.runMigrationsForRegistryOrThrow (Proxy @AppRegistry) connStr "arbiter"
  Mig.defaultMigrationConfig {Mig.rateLimitDurability = Mig.Durable}
```

> [!IMPORTANT]
> Tokens are spent at claim. Retries and redeliveries spend them again.

## Vendor Returns HTTP 429

```haskell
processEmail job = do
  response <- liftIO $ postToVendor (Arb.payload job)
  case response of
    TooManyRequests retryAfter -> do
      -- Empty this key's bucket. Tokens stop at zero.
      traverse_ (\key -> addRateLimitTokens key (-1000)) (Arb.jobRateLimitKey (Arb.payloadKeys job))
      -- For a grouped job, RetryAfter keeps the group's order
      pure (Worker.ReleaseAfter retryAfter)
    Sent -> pure Worker.done

-- The whole vendor is throttled: halve the refill, restore it later
void $ setRateLimit standard {policyRefill = policyRefill standard / 2}
void $ clearRateLimit standard
```

> [!IMPORTANT]
> In a `transactionalWorkerConfig` handler the bucket update rolls back with
> the retry.
