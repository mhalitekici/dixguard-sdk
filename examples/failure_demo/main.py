from dixguard import Supervisor


def main() -> None:
    with Supervisor() as supervisor:

        @supervisor.agent(name="load_record")
        def load_record() -> None:
            raise LookupError("The demo record is missing")

        try:
            load_record()
        except LookupError as error:
            print(f"Application handled {type(error).__name__}")


if __name__ == "__main__":
    main()
