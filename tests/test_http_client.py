import requests
import responses
from src.http_client import fetch_with_retry

@responses.activate
def test_retry_on_429_then_success(monkeypatch):
    # Evita esperar segundos reales durante el test
    monkeypatch.setattr("src.http_client.time.sleep", lambda _: None)

    url = "https://api.ejemplo.com/datos"
    responses.add(responses.GET, url, status=429, headers={"Retry-After": "1"})
    responses.add(responses.GET, url, json={"ok": True}, status=200)

    with requests.Session() as session:
        resp = fetch_with_retry(session, url, max_retries=2)

    assert resp.status_code == 200
    assert resp.json() == {"ok": True}
    assert len(responses.calls) == 2