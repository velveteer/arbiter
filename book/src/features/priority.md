# Priority

```haskell
-- password resets jump ahead of a newsletter backlog
reset = Arb.defaultJob (SendPasswordReset userId)                      -- priority 0, the default
digest = Arb.defaultJob (SendNewsletter userId) & Arb.setPriority 10  -- lower numbers claim first

-- a few levels per queue: each distinct one adds to the cost of a claim
urgent = Arb.setPriority 0
normal = Arb.setPriority 5
bulk = Arb.setPriority 10
```

- Equal priorities run in insertion order.
- A running job is never preempted.
- A retrying job stays first in its [group](../architecture.md#group-ordering) at any priority.
