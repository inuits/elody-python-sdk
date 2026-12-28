from hashlib import sha256
from uuid import uuid4

from configuration import get_object_configuration_mapper  # pyright: ignore
from inuits_policy_based_auth.authentication.base_authentication_policy import (
    BaseAuthenticationPolicy,
)
from storage.storagemanager import StorageManager  # pyright: ignore
from werkzeug.exceptions import Unauthorized

API_KEY_PREFIX = "elk_"


def hash_api_key(api_key: str) -> str:
    return sha256(api_key.encode()).hexdigest()


def new_api_key() -> tuple[str, str]:
    api_key = f"{API_KEY_PREFIX}{uuid4()}"
    return api_key, hash_api_key(api_key)


# A key is stored by its hash in the environment's own token collection, so it
# only works there. It authenticates as the user with the token's email; the
# token policies step aside once auth_objects holds "api_key".
class BearerApiKeyPolicy(BaseAuthenticationPolicy):
    def authenticate(self, user_context, request_context):
        authorization = request_context.http_request.headers.get("Authorization", "")
        if not authorization.startswith(f"Bearer {API_KEY_PREFIX}"):
            return user_context

        crud = get_object_configuration_mapper().get("token").crud()
        api_key_hash = hash_api_key(authorization.removeprefix("Bearer ").strip())
        token = (
            StorageManager()
            .get_db_engine()
            .get_item_from_collection_by_id(crud["collection"], api_key_hash)
        )
        if not token:
            raise Unauthorized("Invalid API key")
        properties = token.get("properties", {})
        if properties.get("status", {}).get("value") != "active":
            raise Unauthorized("API key has been revoked")
        email = properties.get("email", {}).get("value")
        if not email:
            raise Unauthorized("API key has no user")

        user_context.id = email
        user_context.email = email.lower()
        user_context.auth_objects.add_key_value_pair("api_key", token["id"])
        if set_last_used_time := crud.get("set_last_used_time"):
            set_last_used_time(token["_id"])
        return user_context
