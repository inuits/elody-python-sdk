import re as regex
from copy import deepcopy
from os import getenv

from elody.error_codes import ErrorCode, get_error_code, get_read
from elody.policies.helpers import (
    generate_filter_key_and_lookup_from_restricted_key,
    get_flat_item_and_object_lists,
    get_item,
)
from elody.util import flatten_dict, interpret_flat_key
from flask import g
from inuits_policy_based_auth.contexts.user_context import UserContext
from logging_elody.log import log  # pyright: ignore
from storage.storagemanager import StorageManager  # pyright: ignore
from werkzeug.exceptions import NotFound


ELEMENT_MARKER = "[]"

_permissions = {}
_placeholders = ["X_TENANT_ID", "TENANT_DEFINING_ENTITY_ID"]


def set_permissions(permissions: dict, placeholders: list[str] = []):
    global _permissions
    _permissions = permissions
    _placeholders.extend(placeholders)


def get_permissions(role: str, user_context: UserContext):
    permissions = deepcopy(_permissions)

    for placeholder_key in _placeholders:
        placeholder_value = user_context.bag.get(placeholder_key.lower())
        permissions = __replace_permission_placeholders(
            permissions, placeholder_key, placeholder_value
        )
    return permissions.get(role, {})  # pyright: ignore


def __replace_permission_placeholders(data, placeholder_key, placeholder_value):
    if isinstance(data, dict):
        for key, value in data.items():
            data[key] = __replace_permission_placeholders(
                value, placeholder_key, placeholder_value
            )
    elif isinstance(data, list):
        data = [
            __replace_permission_placeholders(item, placeholder_key, placeholder_value)
            for item in data
        ]
    elif isinstance(data, str):
        if isinstance(placeholder_value, str):
            data = data.replace(placeholder_key, placeholder_value)
        elif isinstance(placeholder_value, list) and data == placeholder_key:
            data = placeholder_value
    return data


def handle_item_overview_request(schemas, filters):
    restrictions_grouped_by_index = __group_restrictions_by_index(schemas)
    short_circuit = __short_circuit_item_overview_soft_call(
        filters, restrictions_grouped_by_index
    )
    if short_circuit is not None:
        return short_circuit
    return __generate_restriction_filters(restrictions_grouped_by_index)


def __group_restrictions_by_index(schemas):
    restrictions_grouped_by_index = {}
    for schema in schemas.keys():
        restrictions = schemas[schema].get("object_restrictions", {})
        for restricted_key, restricting_value in restrictions.items():
            index, restricted_key = restricted_key.split(":")
            restricted_key, lookup = generate_filter_key_and_lookup_from_restricted_key(
                restricted_key
            )
            key = f"{schema}|{restricted_key}"
            if group := restrictions_grouped_by_index.get(index):
                group["key"].append(key)
            else:
                restrictions_grouped_by_index.update(
                    {
                        index: {
                            "lookup": lookup,
                            "key": [key],
                            "value": restricting_value,
                        }
                    }
                )
    return restrictions_grouped_by_index


def __short_circuit_item_overview_soft_call(filters, restrictions_grouped_by_index):
    for filter in filters:
        key = filter.get("key", "")
        if isinstance(key, list):
            key = ",".join(key)
        for restriction in restrictions_grouped_by_index.values():
            if key not in ",".join(restriction["key"]):
                continue
            values = (
                filter["value"]
                if isinstance(filter["value"], list)
                else [filter["value"]]
            )
            for value in values:
                if value not in restriction["value"] and value not in ["", "*"]:
                    return False
    return None


def __generate_restriction_filters(restrictions_grouped_by_index):
    filters = []
    for restriction in restrictions_grouped_by_index.values():
        try:
            combined_restrictions = [
                value for value in restriction["value"] if isinstance(value, list)
            ][0]
        except IndexError:
            combined_restrictions = []

        filter = {
            "lookup": restriction["lookup"],
            "type": "selection",
            "key": restriction["key"],
            "value": [
                value for value in restriction["value"] if not isinstance(value, list)
            ],
            "match_exact": True,
            "or": [],
            "policy_signature": getenv("STATIC_JWT"),
        }

        for combined_restriction in combined_restrictions:
            combination = []
            for value, combinations in combined_restriction.items():
                combination.append(
                    {
                        "type": "selection",
                        "key": restriction["key"],
                        "value": [value],
                        "match_exact": True,
                        "policy_signature": getenv("STATIC_JWT"),
                    }
                )
                for key, value in combinations.items():
                    key = [f"{restriction['key'][0].split('|')[0]}|{key}"]
                    combination.append(
                        {
                            "lookup": restriction["lookup"],
                            "type": "selection",
                            "key": key,
                            "value": value,
                            "match_exact": True,
                            "policy_signature": getenv("STATIC_JWT"),
                        }
                    )
            filter["or"].extend(combination)

        filters.append(filter)
    return filters


def handle_single_item_request(
    user_context: UserContext,
    item,
    permissions,
    crud,
    request_body: dict = {},
    *,
    key_to_check=None,
    replace=False,
):
    try:
        item, flat_item, object_lists, restrictions_schema = (
            __prepare_item_for_permission_check(item, permissions, crud)
        )

        is_allowed_to_crud_item = (
            __is_allowed_to_crud_item(flat_item, restrictions_schema, user_context)
            if flat_item
            else None
        )
        if not is_allowed_to_crud_item:
            return is_allowed_to_crud_item

        return __is_allowed_to_crud_item_keys(
            user_context,
            item,
            flat_item,
            restrictions_schema,
            crud,
            object_lists,
            flatten_dict(object_lists, request_body),
            key_to_check=key_to_check,
            request_body=request_body,
            replace=replace,
        )
    except Exception as exception:
        log.debug(
            f"{exception.__class__.__name__}: {str(exception)}",
            item,
        )
        if crud != "read":
            log.debug(f"Request body: {request_body}", {})
        raise exception


def mask_protected_content_post_request_hook(user_context: UserContext, permissions):
    def __post_request_hook(response):
        items = []
        for item in response["results"]:
            try:
                (
                    item,
                    flat_item,
                    object_lists,
                    restrictions_schema,
                ) = __prepare_item_for_permission_check(item, permissions, "read")
                if not flat_item:
                    continue

                __is_allowed_to_crud_item_keys(
                    user_context,
                    item,
                    flat_item,
                    restrictions_schema,
                    "read",
                    object_lists,
                )
                items.append(user_context.bag["requested_item"])
            except Exception as exception:
                log.debug(
                    f"{exception.__class__.__name__}: {str(exception)}",
                    item,
                )
                raise exception

        response["results"] = items
        return response

    return __post_request_hook


def __prepare_item_for_permission_check(item, permissions, crud):
    if item.get("type", "") not in permissions[crud].keys():
        return item, None, None, None

    flat_item, object_lists = get_flat_item_and_object_lists(item)
    return (
        item,
        flat_item,
        object_lists,
        __get_restrictions_schema(flat_item, permissions, crud),
    )


def __get_restrictions_schema(flat_item, permissions, crud):
    schema_type = flat_item.get("schema.type", "elody")
    schema_version = flat_item.get("schema.version", "1")
    schema = f"{schema_type}:{schema_version}"

    schemas = permissions[crud][flat_item["type"]]
    if restrictions_schema := schemas.get(schema):
        return restrictions_schema

    for schema in reversed(schemas.keys()):
        if regex.match(f"^{schema_type}:[0-9]{1, 3}?$", schema):
            break
        schema = None
    return schemas[schema] if schemas and schema else {}


def __is_allowed_to_crud_item(
    flat_item, restrictions_schema, user_context: UserContext
):
    restrictions = restrictions_schema.get("object_restrictions", {})

    for raw_restricted_key, restricting_values in restrictions.items():
        restricted_key = raw_restricted_key.split(":")[1]
        item_value_in_restricting_values = __item_value_in_values(
            flat_item, restricted_key, restricting_values, {}, user_context
        )
        if not item_value_in_restricting_values:
            if error_message := restrictions_schema.get("error_messages", {}).get(
                raw_restricted_key
            ):
                g.permission_error_message = error_message

            return None

    return True


def __is_allowed_to_crud_item_keys(
    user_context: UserContext,
    item,
    flat_item,
    restrictions_schema,
    crud,
    object_lists,
    flat_request_body: dict = {},
    *,
    key_to_check=None,
    request_body=None,
    replace=False,
):
    user_context.bag["restricted_keys"] = []
    restrictions = restrictions_schema.get("key_restrictions", {})
    element_identities = restrictions_schema.get("element_identity", {})

    for restricted_key, restricting_conditions in restrictions.items():
        restricted_key = (
            restricted_key.split(":")[1].removeprefix("!").removeprefix("?")
        )
        if ELEMENT_MARKER in restricted_key and crud == "update":
            __restrict_element_keys_on_write(
                user_context,
                item,
                flat_item,
                restricted_key,
                restricting_conditions,
                element_identities.get(restricted_key.partition(ELEMENT_MARKER)[0]),
                object_lists,
                request_body or {},
                replace,
            )
            continue
        if ELEMENT_MARKER in restricted_key:
            restrict_keys_per_element(
                user_context,
                item,
                flat_item,
                restricted_key,
                restricting_conditions,
                crud,
                object_lists,
                flat_request_body,
                key_to_check=key_to_check,
            )
            continue
        condition_match = True
        for condition_key, condition_values in restricting_conditions.items():
            condition_match = __item_value_in_values(
                flat_item,
                condition_key,
                condition_values,
                flat_request_body,
                user_context,
            )
            if not condition_match:
                break

        if condition_match:
            if crud == "read":
                keys_info = interpret_flat_key(restricted_key, object_lists)
                for info in keys_info:
                    if info["object_list"]:
                        element = __get_element_from_object_list_of_item(
                            item,
                            info["key"],
                            info["object_key"],
                            object_lists,
                        )
                        if element:
                            item[info["key"]].remove(element)
                        break
                else:
                    try:
                        if len(keys_info) > 1:
                            del item[keys_info[0]["key"]][keys_info[1]["key"]]
                        else:
                            del item[keys_info[0]["key"]]
                    except KeyError:
                        pass
                if key_to_check and key_to_check == restricted_key:
                    user_context.bag["restricted_keys"].append(restricted_key)
            else:
                value = flat_request_body.get(restricted_key)
                if value is not None and value != flat_item.get(restricted_key):
                    user_context.bag["restricted_keys"].append(restricted_key)

    if crud == "update" and "writable_keys" in restrictions_schema:
        ignored = SERVER_MANAGED_KEYS | set(
            restrictions_schema.get("server_managed_keys", [])
        )
        changes = (
            ["*"]
            if replace == "lists"
            else __changed_keys(
                __comparable(item, ignored),
                __comparable(request_body or {}, ignored),
                "",
                element_identities,
                replace == "document",
            )
        )
        writable_keys = set(restrictions_schema["writable_keys"])
        unwritable = [key for key in changes if key not in writable_keys]
        user_context.bag["restricted_keys"].extend(unwritable if changes else ["*"])

    user_context.bag["requested_item"] = item
    return len(user_context.bag["restricted_keys"]) == 0


def __get_nested(data, dotted_key):
    for key in dotted_key.split("."):
        data = data.get(key) if isinstance(data, dict) else None
        if data is None:
            return None
    return data


def __index_elements(elements, identity):
    indexed = {}
    for element in elements if isinstance(elements, list) else []:
        if isinstance(element, dict):
            indexed.setdefault(element.get(identity), element)
    return indexed


def __restrict_element_keys_on_write(
    user_context: UserContext,
    item,
    flat_item,
    restricted_key,
    restricting_conditions,
    identity,
    object_lists,
    request_body,
    replace,
):
    list_key, _, element_key = restricted_key.partition(f"{ELEMENT_MARKER}.")
    requested = __get_nested(request_body, list_key)
    if requested is None and replace != "document":
        return
    stored_elements = __index_elements(__get_nested(item, list_key), identity)
    requested_elements = __index_elements(requested, identity)
    if (
        not identity
        or None in requested_elements
        or len(requested_elements) != len(requested or [])
    ):
        user_context.bag["restricted_keys"].append(restricted_key)
        return

    for element_id in {*stored_elements, *requested_elements}:
        stored_element = stored_elements.get(element_id)
        requested_element = requested_elements.get(element_id)
        if not replace and (
            requested_element is None or element_key not in requested_element
        ):
            continue
        before = (stored_element or {}).get(element_key)
        after = (requested_element or {}).get(element_key)
        if before == after:
            continue
        if stored_element is None or __element_matches_conditions(
            user_context,
            stored_element,
            flat_item,
            list_key,
            restricting_conditions,
            object_lists,
        ):
            user_context.bag["restricted_keys"].append(restricted_key)
            return


def __element_matches_conditions(
    user_context, element, flat_item, list_key, restricting_conditions, object_lists
):
    flat_element = flatten_dict(object_lists, element)
    for condition_key, condition_values in restricting_conditions.items():
        try:
            condition_match = __item_value_in_values(
                flat_element if ELEMENT_MARKER in condition_key else flat_item,
                __scope_condition_key_to_element(condition_key, list_key),
                deepcopy(condition_values),
                {},
                user_context,
            )
        except Exception:
            condition_match = True
        if not condition_match:
            return False
    return True


SERVER_MANAGED_KEYS = {"_id", "audit", "service_audit", "document_version"}


def __comparable(value, ignored, in_list=False):
    if isinstance(value, dict):
        return {
            key: __comparable(child, ignored, in_list)
            for key, child in value.items()
            if key not in ignored and not (in_list and child in (None, {}))
        }
    if isinstance(value, list):
        return [__comparable(child, ignored, True) for child in value]
    return value


def __changed_keys(stored, requested, path, element_identities, replace=False):
    if requested == {} and stored not in (None, {}):
        return [path]
    if isinstance(requested, dict):
        keys = list(requested)
        if replace and isinstance(stored, dict):
            keys += [key for key in stored if key not in requested]
        changes = []
        for key in keys:
            changes.extend(
                __changed_keys(
                    stored.get(key) if isinstance(stored, dict) else None,
                    requested.get(key),
                    f"{path}.{key}" if path else key,
                    element_identities,
                    replace,
                )
            )
        return changes

    identity = element_identities.get(path)
    if not (identity and isinstance(requested, list)):
        unchanged = requested == stored or (
            requested in (None, {}) and stored in (None, {})
        )
        return [] if unchanged else [path]

    changes = []
    stored_elements = __index_elements(stored, identity)
    requested_elements = __index_elements(requested, identity)
    if len(requested_elements) != len(requested) or (
        replace and set(stored_elements) - set(requested_elements)
    ):
        changes.append(f"{path}{ELEMENT_MARKER}")
    for element_id, element in requested_elements.items():
        stored_element = stored_elements.get(element_id)
        if stored_element is None:
            changes.append(f"{path}{ELEMENT_MARKER}")
            continue
        keys = set(element) | (set(stored_element) if replace else set())
        for key in keys - {identity}:
            if element.get(key) != stored_element.get(key):
                changes.append(f"{path}{ELEMENT_MARKER}.{key}")
    return changes


def restrict_keys_per_element(
    user_context: UserContext,
    item,
    flat_item,
    restricted_key,
    restricting_conditions,
    crud,
    object_lists,
    flat_request_body: dict,
    *,
    key_to_check=None,
):
    if crud != "read":
        raise Exception(
            f"{get_error_code(ErrorCode.INSUFFICIENT_PERMISSIONS, get_read())} | key:{restricted_key} - "
            f"'{ELEMENT_MARKER}' key restrictions are not supported for '{crud}', only for 'read'."
        )

    list_key, _, element_key = restricted_key.partition(f"{ELEMENT_MARKER}.")
    elements = item
    for key in list_key.split("."):
        elements = elements.get(key) if isinstance(elements, dict) else None
        if elements is None:
            return
    if not isinstance(elements, list):
        return

    kept = 0
    for element in elements:
        if not isinstance(element, dict):
            continue
        flat_element = flatten_dict(object_lists, element)
        for condition_key, condition_values in restricting_conditions.items():
            try:
                condition_match = __item_value_in_values(
                    flat_element if ELEMENT_MARKER in condition_key else flat_item,
                    __scope_condition_key_to_element(condition_key, list_key),
                    condition_values,
                    flat_request_body,
                    user_context,
                )
            except Exception:
                condition_match = True
            if not condition_match:
                break
        else:
            element.pop(element_key, None)
            continue
        kept += element_key in element

    if key_to_check and key_to_check == restricted_key and not kept:
        user_context.bag["restricted_keys"].append(restricted_key)


def __scope_condition_key_to_element(condition_key, list_key):
    prefix = ""
    while condition_key[:1] in ["!", "?"]:
        prefix += condition_key[0]
        condition_key = condition_key[1:]
    return f"{prefix}{condition_key.removeprefix(f'{list_key}{ELEMENT_MARKER}.')}"


def __item_value_in_values(
    flat_item,
    key,
    values: list,
    flat_request_body,
    user_context: UserContext,
    *,
    root_flat_item=None,
):
    if __matches_combined_expected_values(
        flat_item, key, values, flat_request_body, user_context
    ):
        return True

    negate_condition = False
    is_optional = False
    key_of_relation = None
    if key[0] == "!":
        key = key[1:]
        negate_condition = True
    if key[0] == "?":
        key = key[1:]
        is_optional = True
    if (keys := key.split("@", 1)) and len(keys) == 2:
        key = keys[0]
        key_of_relation = keys[1].split("-", 1)[1]

    try:
        item_value = flat_request_body.get(key, flat_item[key])
        if is_optional:
            negate_condition = False
    except KeyError:
        if not is_optional:
            raise Exception(
                f"{get_error_code(ErrorCode.METADATA_KEY_UNDEFINED, get_read())} | key:{key} | document:{flat_item.get('_id', flat_item['type'])} - Key {key} not found in document {flat_item.get('_id', flat_item['type'])}. Either prefix the key with '?' in your permission configuration to make it an optional restriction, or patch the document to include the key. '?' will allow access if key does not exist, '!?' will deny access if key does not exist."
            )
        return not negate_condition
    else:
        if key_of_relation:
            if isinstance(item_value, list):
                item_value = item_value[0]
            try:
                item = get_item(
                    StorageManager(),
                    user_context.bag,
                    {"type": keys[1].split("-", 1)[0], "id": item_value},
                )
            except NotFound as exception:
                if g.get("dry_run") or is_optional:
                    return True and not key_of_relation.startswith("!")
                raise exception
            if not root_flat_item:
                root_flat_item = flat_item
            flat_item, _ = get_flat_item_and_object_lists(item)
            return __item_value_in_values(
                flat_item,
                key_of_relation,
                values,
                flat_request_body,
                user_context,
                root_flat_item=root_flat_item,
            )

    return __matches_expected_values(
        root_flat_item or flat_item, item_value, values, negate_condition
    )


def __matches_combined_expected_values(
    flat_item, key, values, flat_request_body, user_context
):
    values_deepcopy = deepcopy(values)
    for value_from_values in values_deepcopy:
        if not isinstance(value_from_values, list):
            continue
        for combined_restriction in value_from_values:
            for value, combinations in combined_restriction.items():
                if __item_value_in_values(
                    flat_item, key, [value], flat_request_body, user_context
                ):
                    for combination_key, value in combinations.items():
                        if __item_value_in_values(
                            flat_item,
                            combination_key,
                            value,
                            flat_request_body,
                            user_context,
                        ):
                            return True
        values.remove(value_from_values)


def __matches_expected_values(flat_item, item_value, values, negate_condition):
    expected_values = []
    for value in values:
        if flat_item_key_value := flat_item.get(value):
            value = flat_item_key_value
        if isinstance(value, list):
            expected_values.extend(value)
        else:
            expected_values.append(value)

    if isinstance(item_value, (str, int, float, bool)):
        if negate_condition:
            return item_value not in expected_values
        else:
            return item_value in expected_values
    elif isinstance(item_value, list):
        for expected_value in expected_values:
            if expected_value in item_value:
                return True != negate_condition
        return False != negate_condition

    raise Exception(f"Invalid item_value: {item_value}")


def __get_element_from_object_list_of_item(
    item: dict, object_list: str, key: str, object_lists: dict
):
    for element in item[object_list]:
        if element[object_lists[object_list]] == key:
            return element
    return {}
