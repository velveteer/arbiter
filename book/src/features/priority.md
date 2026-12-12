# Priority

```haskell
-- password resets jump ahead of a newsletter backlog
reset = Arb.defaultJob (SendPasswordReset userId)                      -- priority 0, the default
digest = Arb.defaultJob (SendNewsletter userId) & Arb.setPriority 10  -- lower numbers claim first
```

- Equal priorities run in insertion order.
- A running job is never preempted.
- A retrying job stays first in its [group](../architecture.md#group-ordering) at any priority.
