# SDK framework integrations

Install the base wheel for telemetry and inline recovery. Choose an extra
for each framework you use. Importing the SDK or adapter classes leaves the
framework libraries unloaded until a native wrapper needs them.
See [semantic contracts and handoff policy](semantic.md) for scoped repairs
and application-owned checkpoint verification.

| Extra | Compatibility | Tested |
|---|---|---|
| `langchain` | `langchain-core>=0.3.79,<0.4` | 0.3.86 |
| `langgraph` | `langgraph>=0.6.10,<0.7` with that Core range | 0.6.11 |
| `openai` | `openai>=1.109.1,<2` | 1.109.1 |

```powershell
python -m pip install "dixguard[langchain,langgraph,openai] @ file:///absolute/path/dixguard-0.7.0.dev1-py3-none-any.whl"
```

The platform issues the normal project telemetry key and, separately, an
expiring recovery credential scoped to one agent. Obtain the provider
credential from the application environment or secret store and pass it
only to the provider SDK. Set `DIXGUARD_API_KEY` and `DIXGUARD_BASE_URL`
for telemetry. Pass the recovery key explicitly to `Supervisor`.

```python
import os

from dixguard import RecoveryOptions, Supervisor
from dixguard.adapters.langchain import LangChainAdapter
from dixguard.adapters.openai import OpenAIAdapter
from langchain_core.runnables import RunnableLambda
from openai import OpenAI

with (
    OpenAI(api_key=os.environ["OPENAI_API_KEY"]) as provider,
    Supervisor(recovery_key=os.environ["DIXGUARD_RECOVERY_KEY"]) as sdk,
):
    models = OpenAIAdapter(sdk, provider)
    chain = LangChainAdapter(sdk)
    options = RecoveryOptions(retry_safe=True, max_attempts=2, budget_seconds=12)

    def generate(prompt):
        return models.chat(
            model="your-model",
            operation="summarize",
            messages=[{"role": "user", "content": prompt}],
            recovery=options,
            verify=lambda result: bool(result.choices[0].message.content),
        )

    runnable = chain.wrap(RunnableLambda(generate), name="summary-chain")
    summarize = sdk.agent(runnable.invoke, name="summary-agent", framework="langchain")
    result = summarize("Summarize the relevant document")
```

For asynchronous calls, use `AsyncOpenAI`, `OpenAIAdapter.achat` and
`Runnable.ainvoke`. `LangGraphAdapter.node(name, node)` wraps native sync
or async nodes without changing their signatures. Call the compiled graph
with `adapter.invoke(graph, state, name="workflow", config=config)` or
`adapter.ainvoke`. Use a deadline-aware `adapter.operation` or
`operation_async` inside an explicitly approved node to recover one leaf
call. Checkpointing, resume data, and intentional interrupts remain under
LangGraph's control.

The LangChain wrapper covers `invoke` and `ainvoke` and nested instrumented
runnables. Use the native framework entry points for streaming or custom
batch behavior. The OpenAI wrapper covers non-streaming Chat Completions.
Provider-native retries remain available in monitoring-only mode. When
DixGuard recovery is configured on the wrapper, it sets native
`max_retries=0` for the primary and retries of the primary operation.
Customer-supplied fallback and context callbacks must also honor the same
budget and avoid hidden provider retries. The API accepts configured local
`Fallback` and context callbacks. The SDK forwards no prompts, graph state,
credentials, provider error messages, or raw results to the platform.

New platforms advertise `recovery_approval_v1`. When policy requires approval
the SDK polls the specific proposed action with bounded backoff. The
original local invocation, deadline, and verified single-use claim still
apply. A missing, stale or denied approval preserves the original
application exception. A Phase 4 platform continues to support ordinary
inline recovery through the existing capability.

With recovery enabled, operation IDs must start with an ASCII letter or
digit and use up to 64 ASCII letters, digits, underscores, dots, or hyphens.
Platform credential patterns are rejected. Invalid IDs raise `ValueError`
before the adapter calls the application or opens a recovery run. Monitoring
still uses bounded telemetry labels.
