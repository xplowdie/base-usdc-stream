"""compose.yaml: what the long-running services promise."""

import pathlib
import re

COMPOSE = (pathlib.Path(__file__).resolve().parents[2] / "compose.yaml").read_text()


def service(name: str) -> str:
    """The text of one service, up to the next service or top-level key."""
    m = re.search(rf"^  {name}:\n(.*?)(?=^  \S|^\S)", COMPOSE, re.M | re.S)
    assert m, name
    return m.group(1)


def test_the_ingester_restarts_after_a_crash():
    # `run` treats network and parsing failures as transient, but a bug still ends the process;
    # on EC2 nobody is watching, so Docker brings it back (and `docker compose stop` still stops it)
    assert re.search(r"^    restart: unless-stopped(\s|$)", service("ingester"), re.M)
