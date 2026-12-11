import json
from pathlib import Path

import pytest

from orders_demo.envelope import InvalidEvent, decode_event, encode_event, event_type
from orders_demo.vectors import build

VECTORS_FILE = Path(__file__).resolve().parent / "../../testdata/envelope_vectors.json"
VECTORS = build()


def test_committed_vectors_are_current():
    assert json.loads(VECTORS_FILE.read_text()) == VECTORS, "run `just vectors` and commit testdata/envelope_vectors.json"


@pytest.mark.parametrize("vector", VECTORS, ids=lambda v: v["name"])
def test_decode_matches_the_vector(vector):
    data = bytes.fromhex(vector["data_hex"])
    if vector["expect"] != "ok":
        with pytest.raises(InvalidEvent) as raised:
            decode_event(data, vector["attributes"])
        assert raised.value.reason == vector["expect"]
        return

    decoded = decode_event(data, vector["attributes"])
    assert event_type(decoded) == vector["expect_type"]
    if vector["expect_type"] is not None:
        wire = encode_event(decoded)
        assert wire.attributes == vector["attributes"]
        assert wire.ordering_key == "ord-1"
