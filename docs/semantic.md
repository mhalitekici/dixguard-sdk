# Semantic checks and handoff repair

Use static, application-owned names and declare the exact types of required
fields. Type checks are exact (for example, a Boolean does not satisfy an
integer field). Callbacks receive application-owned values in-process. They
can validate field formats, constraints, and task-specific invariants.
Return `True` for an accepted value. Exceptions raised by application
validators retain their native behavior.

```python
from dixguard import Contract, Handoff, SemanticMonitor
from dixguard.adapters.langchain import LangChainAdapter
from dixguard.adapters.langgraph import LangGraphAdapter
from langchain_core.runnables import RunnableLambda

request = Contract("document_input", "1", {"document": str})
entities = Contract("fact_input", "2", {"entities": list}, validate=valid_entities)
handoff = Handoff(entities, "entity_extractor", "fact_checker")
chain = LangChainAdapter(sdk)
graph = LangGraphAdapter(sdk)


def extract(value):
    return extract_entities(chain.semantic.check(request, value, stage="input"))


extract_runnable = chain.wrap(RunnableLambda(extract), name="extract")


@sdk.agent(name="Fact Checker", framework="langgraph")
def fact_check(state):
    accepted = graph.semantic.handoff(
        handoff,
        state["extracted"],
        recompute=lambda timeout: recompute_entities(state["document"], timeout=timeout),
        retry_safe=True,
        budget_seconds=12,
    )
    return {"facts": verify_entities(accepted)}


builder.add_node("check", graph.node("check", fact_check))
```

Use `SemanticMonitor(sdk)` directly in an application without a framework.
`handoff_async` accepts an awaitable callback. For both methods, pass exactly
one of `recompute` or `restore`, and set `retry_safe=True` only for a
side-effect-free operation. The application remains responsible for bounding
callback I/O, checking safe reuse of inputs, and handling any local effects
of its callbacks. A synchronous callback must honor its supplied timeout.
The SDK discards a repair result that completes after its deadline.

For checkpoint restoration, pass the current workflow and compatible input
or state revision as `checkpoint_provenance=CheckpointProvenance(workflow, revision)`
to `handoff` or `handoff_async`. Return a `Checkpoint` with the original
contract ID and version, source and target, value, and the provenance recorded
when that checkpoint was created. If the caller omits expected provenance,
the call performs local validation only. After a restore, the SDK checks the
labels and provenance against the current handoff and revalidates the value
against the original contract. A mismatch raises the original
`SemanticFailure`. The application owns checkpoint storage and must
authenticate the stored provenance, identify the input, and establish that it
is still safe to reuse. The SDK keeps checkpoint values and provenance local.

The platform must explicitly allow the agent, contract ID as operation,
`SEMANTIC_CONTRACT` category and `REPAIR_HANDOFF` strategy. Its
`handoff_scopes` must also name the exact consumer agent, contract ID and
version, source, target, and repair method (`checkpoint` or `recompute`). An
existing contract ID grant requires an explicit scope before it can authorize
repair. Only a live
handoff rejection can use this strategy. The SDK caps each such invocation
at one repair, even if project policy allows more. The callback starts only
after a claim. Its replacement passes the same contract before the SDK
returns it. A refused or failed repair raises the original `SemanticFailure`.
`transition` and `quality` record observations and cannot trigger repair.
Quality inputs must use comparable scores on the integer 0–10,000 scale.
A version change alone produces an informational trace.

Set `DIXGUARD_API_KEY` and `DIXGUARD_BASE_URL` as usual and use a separately
scoped recovery credential for the instrumented consumer. Phase 6 servers
negotiate `semantic_v1` for evidence and `handoff_scope_v1` for scoped
repair. Older backends still support local contract checks. If the platform
supports semantic telemetry alone, observations can still be sent. Phase 5
infrastructure recovery uses its existing independent capability.
