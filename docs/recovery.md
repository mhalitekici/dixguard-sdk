# Inline recovery

`Supervisor` negotiates `recovery_v1` when given a separately issued agent
recovery credential. The normal telemetry key continues to register agents
and send telemetry. Administrators issue a time-limited `dgr_` credential
for an existing agent and configure approved operations, categories and
strategies. Store both credentials in the application's secret store. A
legacy server or an absent recovery key leaves the operation passive.

Run a recovery-enabled operation inside a registered agent. Supply callbacks
that accept a remaining timeout in seconds and enforce it on their provider
and tool calls. The default `retry_safe=False` refuses automatic attempts.
Set it to true when repeating the operation is safe or its side effects are
covered by an application idempotency key.

```python
import os

from dixguard import Fallback, RecoveryOptions, Supervisor

sdk = Supervisor(recovery_key=os.environ["DIXGUARD_RECOVERY_KEY"])
limits = RecoveryOptions(retry_safe=True, max_attempts=2, budget_seconds=4)


@sdk.agent(name="answer-worker")
def answer(prompt):
    return sdk.recover(
        "answer",
        lambda timeout: primary.generate(prompt, timeout=timeout),
        options=limits,
        fallback=Fallback(
            "approved-backup",
            lambda timeout: backup.generate(prompt, timeout=timeout),
            cost_units=2,
        ),
        verify=lambda result: result.schema_is_valid(),
    )


@sdk.agent(name="summary-worker")
async def summarize(page):
    original = assemble_context(page)

    async def primary_call(timeout):
        return await primary.generate_async(original, timeout=timeout)

    async def reduced_call(timeout):
        reduced = remove_optional_cache_entries(original)
        assert reduced.required_items == original.required_items
        return await primary.generate_async(reduced, timeout=timeout)

    return await sdk.recover_async(
        "summarize",
        primary_call,
        options=limits,
        reduce_context=reduced_call,
        verify=lambda result: result.schema_is_valid(),
    )
```

The adapters and context builder in these examples belong to the application.
Use one scope-matched recovery credential per agent and Supervisor. Standard
HTTPX status and timeout exceptions map to supported failure categories.
Wrap other provider errors with a recognized `RecoveryFailure` category.
HTTPX numeric and HTTP-date Retry-After hints influence backoff within the
budget. `sdk.recovery_stats` reports local outcomes and separately counts
unconfirmed control responses. `sdk.disable_recovery()` immediately stops
new attempts for that Supervisor.

Each call gets a distinct invocation UUID, including when concurrent or
sequential calls share an operation label inside the same agent execution.
Use the label for policy matching and the invocation UUID for identity.
The SDK caps the lease and the server's reported remaining budget with
monotonic deadlines anchored before the corresponding request. A delayed
claim response or a subsequent grant cannot extend either deadline.

Python cannot forcibly cancel arbitrary synchronous callbacks safely.
Synchronous adapters must honor the supplied timeout. Async attempts use
cooperative cancellation, so adapters must propagate cancellation. A
callback that ignores cancellation or deadlines can overrun its budget.
The SDK executes callbacks inline and leaves no worker replaying a customer
function after its caller returns. Already-running side effects may complete
after a policy change or lost acknowledgment. Use application-level
idempotency and reconcile uncertain external outcomes in the application.
