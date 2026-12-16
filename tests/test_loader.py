from elody import loader

instantiate_authentication_policy = getattr(
    loader, "__instantiate_authentication_policy"
)


def build_oauth2_policy(monkeypatch, allowed_client_ids=None):
    monkeypatch.setattr(loader, "__load_token_schema", lambda: {})
    if allowed_client_ids is None:
        monkeypatch.delenv("ALLOWED_CLIENT_IDS", raising=False)
    else:
        monkeypatch.setenv("ALLOWED_CLIENT_IDS", allowed_client_ids)
    captured = {}

    def policy(*args, **kwargs):
        captured.update(kwargs)

    instantiate_authentication_policy(
        "token_based_policies.authlib_flask_oauth2_policy", policy, None
    )
    return captured


def test_passes_the_allowed_client_ids_to_the_token_policy(monkeypatch):
    kwargs = build_oauth2_policy(monkeypatch, "env-frontend,env-service")
    assert kwargs["allowed_client_ids"] == ["env-frontend", "env-service"]


def test_allows_every_client_when_no_client_ids_are_configured(monkeypatch):
    assert build_oauth2_policy(monkeypatch)["allowed_client_ids"] is None
