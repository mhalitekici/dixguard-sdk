"""Register the agents whose calls should produce telemetry."""

from dixguard import Supervisor

from . import agents


def main() -> None:
    with Supervisor() as supervisor:
        research = supervisor.agent(agents.research, name="research")
        retrieval = supervisor.agent(agents.retrieval, name="retrieval", dependencies=["research"])
        report = supervisor.agent(agents.report, name="report", dependencies=["retrieval"])
        with supervisor.workflow("example-workflow"):
            print(report(retrieval(research("Python"))))
        print(agents.local_preview())


if __name__ == "__main__":
    main()
