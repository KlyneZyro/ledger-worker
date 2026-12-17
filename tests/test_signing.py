import time

import pytest

from ledgerworker import signing
from ledgerworker.signing import SignatureError

SECRET = "whsec_test"
BODY = b'{"id":"evt_1","type":"charge.refunded"}'


def test_valid_signature_roundtrip():
    header = signing.sign(SECRET, BODY)
    assert signing.verify(SECRET, BODY, header) == int(header.split(",")[0][2:])


@pytest.mark.parametrize("body", [BODY + b" ", BODY.replace(b"evt_1", b"evt_2"), b""])
def test_tampered_body_rejected(body):
    with pytest.raises(SignatureError, match="mismatch"):
        signing.verify(SECRET, body, signing.sign(SECRET, BODY))


def test_wrong_secret_rejected():
    with pytest.raises(SignatureError):
        signing.verify(SECRET, BODY, signing.sign("other", BODY))


def test_replay_outside_tolerance_rejected():
    old = int(time.time()) - 301
    with pytest.raises(SignatureError, match="tolerance"):
        signing.verify(SECRET, BODY, signing.sign(SECRET, BODY, old), tolerance_s=300)


def test_future_timestamp_rejected():
    future = int(time.time()) + 3600
    with pytest.raises(SignatureError, match="tolerance"):
        signing.verify(SECRET, BODY, signing.sign(SECRET, BODY, future))


def test_secret_rotation_accepts_any_v1():
    ts = int(time.time())
    header = f"t={ts},v1={signing.compute('old', ts, BODY)},v1={signing.compute(SECRET, ts, BODY)}"
    signing.verify(SECRET, BODY, header)


@pytest.mark.parametrize("header", [None, "", "garbage", "t=abc,v1=00", "t=123", "v1=deadbeef"])
def test_malformed_headers_rejected(header):
    with pytest.raises(SignatureError):
        signing.verify(SECRET, BODY, header)


def test_twilio_signature_matches_documented_algorithm():
    # Example from Twilio's security docs (auth token 12345).
    url = "https://mycompany.com/myapp.php?foo=1&bar=2"
    params = {"CallSid": "CA1234567890ABCDE", "Caller": "+12349013030", "Digits": "1234",
              "From": "+12349013030", "To": "+18005551212"}
    assert signing.twilio_signature("12345", url, params) == "0/KCTR6DLpKmkAf8muzZqo1nDgQ="
    signing.verify_twilio("12345", url, params, "0/KCTR6DLpKmkAf8muzZqo1nDgQ=")
    with pytest.raises(SignatureError):
        signing.verify_twilio("12345", url, {**params, "Digits": "9999"}, "0/KCTR6DLpKmkAf8muzZqo1nDgQ=")
