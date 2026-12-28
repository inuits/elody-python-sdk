from copy import deepcopy

import pytest

from elody.policies import permission_handler
from elody.util import flatten_dict

is_allowed_to_crud_item_keys = getattr(
    permission_handler, "__is_allowed_to_crud_item_keys"
)

OWN, OTHER, STRANGER = "ORG-own", "ORG-other", "ORG-stranger"
OBJECT_LISTS = {}

VENUE_UPDATE = {
    "writable_keys": ["properties.ref_venues[].past"],
    "element_identity": {"properties.ref_venues": "value"},
    "key_restrictions": {
        "0:properties.ref_venues[].past": {"!properties.ref_venues[].value": [OWN]}
    },
}


AUDIT = {"created": {"by": "someone"}}


class FakeUserContext:
    def __init__(self):
        self.bag = {}


def stored_production():
    return {
        "type": "production",
        "schema": {"type": "podiumnet", "version": 1},
        "properties": {
            "title": [{"value": "Silent Garden", "lang": "nl", "audit": AUDIT}],
            "status": [{"value": "published", "audit": AUDIT}],
            "ref_venues": [
                {"value": OTHER, "audit": {"created": {"by": "someone"}}},
                {"value": OWN, "audit": {"created": {"by": "someone"}}},
            ],
        },
    }


def relations_patch(*venues):
    return {
        "type": "production",
        "schema": {"type": "podiumnet"},
        "properties": {"ref_venues": list(venues)},
    }


def may_update(
    request_body, restrictions=VENUE_UPDATE, *, item=None, replace=False, crud="update"
):
    item = item or stored_production()
    return is_allowed_to_crud_item_keys(
        FakeUserContext(),
        item,
        flatten_dict(OBJECT_LISTS, item),
        deepcopy(restrictions),
        crud,
        OBJECT_LISTS,
        flatten_dict(OBJECT_LISTS, request_body),
        request_body=request_body,
        replace=replace,
    )


def test_marks_own_venue_as_past():
    assert may_update(relations_patch({"value": OWN, "past": True}))


def test_unmarks_own_venue_that_was_past():
    item = stored_production()
    item["properties"]["ref_venues"][1]["past"] = True
    assert may_update(relations_patch({"value": OWN, "past": False}), item=item)


def test_cannot_mark_another_venue_as_past():
    assert not may_update(relations_patch({"value": OTHER, "past": True}))


def test_cannot_mark_another_venue_alongside_own():
    assert not may_update(
        relations_patch({"value": OWN, "past": True}, {"value": OTHER, "past": True})
    )


def test_resubmitting_another_venue_unchanged_is_allowed():
    item = stored_production()
    item["properties"]["ref_venues"][0]["past"] = True
    item["properties"]["ref_venues"][1]["past"] = True
    assert may_update(
        relations_patch({"value": OWN, "past": False}, {"value": OTHER, "past": True}),
        item=item,
    )


def test_cannot_add_a_venue():
    assert not may_update(relations_patch({"value": STRANGER}))


def test_cannot_add_own_organization_as_a_new_venue():
    item = stored_production()
    item["properties"]["ref_venues"] = [{"value": OTHER}]
    assert not may_update(relations_patch({"value": OWN, "past": True}), item=item)


def test_cannot_change_another_field():
    assert not may_update(
        {"properties": {"title": [{"value": "Hacked", "lang": "nl"}]}}
    )


def test_cannot_change_status():
    assert not may_update({"properties": {"status": [{"value": "concept"}]}})


def test_cannot_change_another_field_of_own_venue_entry():
    assert not may_update(relations_patch({"value": OWN, "role": "main"}))


def test_empty_update_is_denied():
    assert not may_update({})


def test_update_that_changes_nothing_is_denied():
    assert not may_update({"type": "production"})


def test_resubmitting_own_venue_unchanged_is_denied():
    item = stored_production()
    item["properties"]["ref_venues"][1]["past"] = True
    assert not may_update(relations_patch({"value": OWN, "past": True}), item=item)


def without_audit(value):
    if isinstance(value, dict):
        return {
            key: without_audit(child)
            for key, child in value.items()
            if key not in ("_id", "audit", "service_audit", "document_version")
        }
    if isinstance(value, list):
        return [without_audit(child) for child in value]
    return value


# Shaped like the document the elody relations endpoint PUTs: no server-managed
# keys, and an empty sort on every relation.
def full_replace(item, *venues):
    document = without_audit(item)
    document["properties"]["ref_venues"] = [{**venue, "sort": {}} for venue in venues]
    return document


def test_replace_marking_own_venue_as_past_is_allowed():
    item = stored_production()
    item["_id"], item["audit"], item["document_version"] = "uuid", AUDIT, 3
    item["service_audit"] = AUDIT
    assert may_update(
        full_replace(item, {"value": OWN, "past": True}, {"value": OTHER}),
        item=item,
        replace="document",
    )


def test_replace_that_omits_a_field_is_denied():
    document = full_replace(
        stored_production(), {"value": OTHER}, {"value": OWN, "past": True}
    )
    del document["properties"]["title"]
    assert not may_update(document, replace="document")


def test_replace_that_drops_a_venue_is_denied():
    assert not may_update(
        full_replace(stored_production(), {"value": OWN, "past": True}),
        replace="document",
    )


def test_replace_that_drops_another_venues_flag_is_denied():
    item = stored_production()
    item["properties"]["ref_venues"][0]["past"] = True
    assert not may_update(
        full_replace(item, {"value": OTHER}, {"value": OWN, "past": True}),
        item=item,
        replace="document",
    )


def test_replace_of_only_the_venues_is_denied():
    assert not may_update(
        relations_patch({"value": OTHER}, {"value": OWN, "past": True}),
        replace="document",
    )


def test_writable_keys_without_element_identity_deny_list_changes():
    restrictions = {"writable_keys": ["properties.ref_venues[].past"]}
    assert not may_update(relations_patch({"value": OWN, "past": True}), restrictions)


def test_element_key_restriction_alone_still_denies_another_venue():
    restrictions = {
        "element_identity": VENUE_UPDATE["element_identity"],
        "key_restrictions": VENUE_UPDATE["key_restrictions"],
    }
    assert may_update(relations_patch({"value": OWN, "past": True}), restrictions)
    assert not may_update(relations_patch({"value": OTHER, "past": True}), restrictions)


def test_element_key_restriction_on_replace_denies_dropping_another_venues_flag():
    restrictions = {
        "element_identity": VENUE_UPDATE["element_identity"],
        "key_restrictions": VENUE_UPDATE["key_restrictions"],
    }
    item = stored_production()
    item["properties"]["ref_venues"][0]["past"] = True
    assert not may_update(
        relations_patch({"value": OTHER}, {"value": OWN, "past": True}),
        restrictions,
        item=item,
        replace="document",
    )


def test_element_key_restriction_without_identity_denies_writes():
    restrictions = {"key_restrictions": VENUE_UPDATE["key_restrictions"]}
    assert not may_update(relations_patch({"value": OWN, "past": True}), restrictions)


def test_plain_key_restrictions_on_update_are_unchanged():
    restrictions = {"key_restrictions": {"0:properties.status": {}}}
    assert may_update({"properties": {"title": [{"value": "New"}]}}, restrictions)


def test_restrictions_without_new_options_ignore_the_request_body():
    assert may_update({"properties": {"title": [{"value": "New"}]}}, {})


def test_duplicate_venue_entries_are_denied():
    assert not may_update(
        relations_patch({"value": OWN, "past": True}, {"value": OWN, "past": False})
    )


ELEMENT_ONLY = {
    "element_identity": VENUE_UPDATE["element_identity"],
    "key_restrictions": VENUE_UPDATE["key_restrictions"],
}


@pytest.mark.parametrize("crud", ["create", "delete"])
def test_element_key_restrictions_are_still_refused_on_create_and_delete(crud):
    with pytest.raises(Exception):
        may_update(
            relations_patch({"value": OWN, "past": True}), ELEMENT_ONLY, crud=crud
        )


def test_element_check_refuses_duplicate_entries():
    assert not may_update(
        relations_patch(
            {"value": OTHER}, {"value": OTHER, "past": True}, {"value": OWN}
        ),
        ELEMENT_ONLY,
    )


def test_element_check_refuses_entries_without_identity():
    assert not may_update(relations_patch({"past": True}), ELEMENT_ONLY)


def test_element_check_refuses_a_new_entry_setting_the_key():
    item = stored_production()
    item["properties"]["ref_venues"] = [{"value": OTHER}]
    assert not may_update(
        relations_patch({"value": OWN, "past": True}), ELEMENT_ONLY, item=item
    )


@pytest.mark.parametrize("emptied", [None, {}, []])
def test_emptying_a_field_next_to_an_allowed_change_is_denied(emptied):
    body = relations_patch({"value": OWN, "past": True})
    body["properties"]["status"] = emptied
    assert not may_update(body)


def test_replace_may_omit_extra_server_managed_keys_from_the_rule():
    item = stored_production()
    item["date_updated"], item["relations"] = "2026-12-22", [{"key": OWN}]
    document = full_replace(item, {"value": OTHER}, {"value": OWN, "past": True})
    del document["date_updated"], document["relations"]
    assert not may_update(document, item=item, replace="document")
    restrictions = {
        **VENUE_UPDATE,
        "server_managed_keys": ["date_updated", "relations"],
    }
    assert may_update(document, restrictions, item=item, replace="document")


def test_replacing_only_some_lists_is_denied_under_writable_keys():
    assert not may_update(
        relations_patch({"value": OWN, "past": True}), replace="lists"
    )


def test_replacing_other_lists_leaves_venue_flags_alone():
    item = stored_production()
    item["properties"]["ref_venues"][0]["past"] = True
    assert may_update(
        {"properties": {"title": [{"value": "Other", "lang": "nl"}]}},
        ELEMENT_ONLY,
        item=item,
        replace="lists",
    )
