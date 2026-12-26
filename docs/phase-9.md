# DixGuard · developer quickstart

Use Python 3.10+ and a project telemetry key from API keys. Public
`python -m pip install dixguard==0.8.1` supports monitoring, semantic checks,
and combined-budget recovery. For the new CLI and separate review window,
install the private wheel in a virtual environment from its directory.

```sh
python -m pip install "./dixguard-0.9.0.dev1-py3-none-any.whl[langgraph]"
dixguard --version
dixguard init --non-interactive --framework langgraph --base-url http://127.0.0.1:8000
```

Set DIXGUARD_BASE_URL and DIXGUARD_API_KEY in your process environment.
Use a secret manager or hidden prompt. Never share administrative passwords
with agents. Interactive `dixguard init --check-key` checks once without
saving the key. Review dixguard.json before opting into its origin via
`--use-config`. Explicit options override environment then file. Applications
continue to use environment variables by default.

```sh
dixguard doctor
dixguard demo
```

Doctor returns 2 for connection/configuration issues, 3 for missing or
incorrect access, 0 for a validated telemetry connection. A configured
DIXGUARD_RECOVERY_KEY also requires the Phase 9 scoped check. Demo returns
4 on detected telemetry loss. It never uses a paid model.

```python
from dixguard import Supervisor

with Supervisor() as sdk:

    @sdk.agent
    def parse(text):
        return text.split()

    print(parse("Ada lives in Paris."))
```

Async callables use the same decorator. LangGraphAdapter(sdk).node(name, fn)
wraps a node, LangChainAdapter(sdk).wrap(runnable, name="parse") supports
invoke and ainvoke, and OpenAIAdapter(sdk, client).chat(model=model,
messages=messages) uses your own non-streaming application client.
Use the corresponding extra and adapter module under dixguard.adapters.

## Rehearsal

From the repository root, run `python examples/phase9/main.py native` and
then replace native with fault, healthy, monitor, validate. Expect a verified
report, KeyError, verified report, monitored KeyError and SemanticFailure.
After registration, create a named Fact Checker credential in API keys and
inject it as DIXGUARD_RECOVERY_KEY. In Self-Healing enable only Fact Checker,
operation fact_input, semantic contract, repair handoff, one attempt, 5000 ms,
zero cooldown for rehearsal. Add exact scope fact_input / 1 / entity_extractor
to fact_checker / recompute on Fact Checker. Run automatic with no matching
approval rule. For review add the all-allowed approval requirement, set the
policy window to 180 seconds, save and run review. Approve once, repeat and
reject, then run timeout and leave it alone. Rejection or timeout propagates
the original validation error. Ctrl+C cancels the caller. Confirm the final
reason in the dashboard. Scenario names do not override the server policy.

decision_seconds is explicit (1–300, zero keeps old behavior), requires
max_attempts=1 and a supporting server. The smaller policy or requested
window applies within credential lifetime and the invocation lease. Claim
within five seconds of approval and before the original decision deadline.
Callback time is still capped by both execution budgets and remaining lease.
Keep the process alive. Sync callbacks must cooperate with timeouts.
