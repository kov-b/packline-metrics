import pytest


@pytest.fixture(scope="session")
def spark():
    from src.packline.spark_warehouse import build_session

    session = build_session()
    yield session
    session.stop()
