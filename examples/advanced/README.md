# Company integration with explicitly monitored agents

The sample uses deterministic application functions and clearly labeled simulated LLM usage. It requires a running Phase 2 platform and a project-scoped SDK key. Install published legacy monitoring with `pip install dixguard`. For Phase 2, install the locally built 0.2.0 wheel in your virtual environment.

```powershell
python -m pip install .\dist\phase2\dixguard-0.2.0-py3-none-any.whl
$env:DIXGUARD_BASE_URL = 'http://127.0.0.1:8000'
$env:DIXGUARD_API_KEY = Read-Host 'Project SDK key' -MaskInput
python -m examples.advanced.main
```

`agents.py` contains the existing business functions. `sh.py` registers and composes them, with explicit LLM and tool contexts around selected calls. The async workflow observes parent relationships across parallel retrieval tasks and incorporates a synchronous research callable. The second execution injects a simulated timeout. No paid service is contacted.

Run `python -m examples.advanced.main --hold 180` in two shells to see replicas share logical agent IDs. Close one shell abruptly to observe stale then offline for its runtime while the other replica keeps the logical agents online. Start a third process for a new runtime ID. While a replica is running, interrupt access to an isolated backend and restore it to observe resumed heartbeats. Use `--heartbeat-interval 1` when testing a deployment with short stale/offline thresholds.
