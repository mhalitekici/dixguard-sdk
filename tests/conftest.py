import pytest

from .fixtures.backend import MockBackend


@pytest.fixture
def backend() -> MockBackend:
    return MockBackend()
