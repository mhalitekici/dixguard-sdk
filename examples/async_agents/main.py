import asyncio

from dixguard import Supervisor


def main() -> None:
    with Supervisor() as supervisor:

        @supervisor.agent(name="fetch_note")
        async def fetch_note(topic: str) -> str:
            await asyncio.sleep(0)
            return f"Note about {topic}"

        async def run() -> None:
            with supervisor.workflow("async-example"):
                print(await asyncio.gather(fetch_note("asyncio"), fetch_note("contextvars")))

        asyncio.run(run())


if __name__ == "__main__":
    main()
