import sys
from hashlib import sha256
from types import ModuleType, SimpleNamespace
from unittest.mock import MagicMock

import pytest
from inuits_policy_based_auth.contexts import UserContext
from werkzeug.exceptions import Unauthorized

for module_name in ("configuration", "storage", "storage.storagemanager"):
    sys.modules.setdefault(module_name, ModuleType(module_name))
sys.modules["configuration"].get_object_configuration_mapper = MagicMock()
sys.modules["storage.storagemanager"].StorageManager = MagicMock()

from elody.policies.authentication import bearer_api_key_policy  # noqa: E402
from elody.policies.authentication.bearer_api_key_policy import (  # noqa: E402
    BearerApiKeyPolicy,
    new_api_key,
)


@pytest.fixture
def tokens(monkeypatch):
    stored_tokens = {}
    crud = {
        "collection": "tokens_actual",
        "set_last_used_time": MagicMock(),
    }
    token_configuration = MagicMock()
    token_configuration.crud.return_value = crud
    monkeypatch.setattr(
        bearer_api_key_policy,
        "get_object_configuration_mapper",
        lambda: MagicMock(get=lambda _: token_configuration),
    )
    storage_manager = MagicMock()
    storage_manager.return_value.get_db_engine.return_value.get_item_from_collection_by_id.side_effect = (
        lambda collection, id: (
            stored_tokens.get(id) if collection == "tokens_actual" else None
        )
    )
    monkeypatch.setattr(bearer_api_key_policy, "StorageManager", storage_manager)
    return stored_tokens, crud["set_last_used_time"]


def store_token(stored_tokens, status="active"):
    api_key, api_key_hash = new_api_key()
    stored_tokens[api_key_hash] = {
        "_id": api_key_hash,
        "id": "TOK-1",
        "properties": {
            "email": {"value": "Partner@Example.org"},
            "status": {"value": status},
        },
    }
    return api_key


def authenticate(authorization):
    request_context = SimpleNamespace(
        http_request=SimpleNamespace(headers={"Authorization": authorization})
    )
    return BearerApiKeyPolicy().authenticate(UserContext(), request_context)


def test_an_active_api_key_authenticates_as_its_user(tokens):
    stored_tokens, set_last_used_time = tokens
    api_key = store_token(stored_tokens)

    user_context = authenticate(f"Bearer {api_key}")

    assert user_context.id == "Partner@Example.org"
    assert user_context.email == "partner@example.org"
    assert user_context.auth_objects.get("api_key") == "TOK-1"
    set_last_used_time.assert_called_once_with(next(iter(stored_tokens)))


def test_a_revoked_api_key_is_rejected(tokens):
    stored_tokens, _ = tokens
    api_key = store_token(stored_tokens, status="revoked")

    with pytest.raises(Unauthorized):
        authenticate(f"Bearer {api_key}")


def test_an_unknown_api_key_is_rejected(tokens):
    with pytest.raises(Unauthorized):
        authenticate(f"Bearer {new_api_key()[0]}")


def test_a_jwt_is_left_to_the_token_policies(tokens):
    user_context = authenticate("Bearer eyJhbGciOiJSUzI1NiJ9.e30.signature")

    assert user_context.auth_objects.get("api_key") is None
    assert user_context.id == ""


def test_new_api_keys_are_prefixed_and_stored_by_hash():
    api_key, api_key_hash = new_api_key()

    assert api_key.startswith("elk_")
    assert api_key_hash == sha256(api_key.encode()).hexdigest()
