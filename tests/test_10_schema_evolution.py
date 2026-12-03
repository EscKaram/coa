"""П. 10, сценарий 8: ProductReceived v1 и v2 в одном топике, BACKWARD-совместимость в Schema Registry."""

import json

import requests

from conftest import SCHEMA_REGISTRY_URL, history, post_event, publish_and_wait, uid

SUBJECT = "warehouse-events-warehouse.events.ProductReceived"
SR_HEADERS = {"Content-Type": "application/vnd.schemaregistry.v1+json"}


def sr(path: str):
    response = requests.get(f"{SCHEMA_REGISTRY_URL}{path}", timeout=5)
    response.raise_for_status()
    return response.json()


def test_both_versions_registered_with_backward_compatibility():
    assert sr(f"/subjects/{SUBJECT}/versions") == [1, 2]
    assert sr(f"/config/{SUBJECT}")["compatibilityLevel"] == "BACKWARD"
    v1 = json.loads(sr(f"/subjects/{SUBJECT}/versions/1")["schema"])
    v2 = json.loads(sr(f"/subjects/{SUBJECT}/versions/2")["schema"])
    assert "supplier_id" not in {f["name"] for f in v1["fields"]}
    supplier = next(f for f in v2["fields"] if f["name"] == "supplier_id")
    assert supplier["type"] == ["null", "string"] and supplier["default"] is None


def test_registry_rejects_incompatible_and_accepts_compatible_v3():
    v2 = json.loads(sr(f"/subjects/{SUBJECT}/versions/2")["schema"])

    def check(extra_field):
        candidate = {**v2, "fields": v2["fields"] + [extra_field]}
        response = requests.post(
            f"{SCHEMA_REGISTRY_URL}/compatibility/subjects/{SUBJECT}/versions/latest",
            json={"schema": json.dumps(candidate)}, headers=SR_HEADERS, timeout=5,
        )
        response.raise_for_status()
        return response.json()["is_compatible"]

    assert check({"name": "batch_number", "type": "string"}) is False  # без default: старые события не прочитать
    assert check({"name": "batch_number", "type": ["null", "string"], "default": None}) is True


def test_scenario_8_v1_and_v2_events_processed():
    sku, zone = uid("IT-SKU-008"), uid("IT-ZONE-A")
    v1 = publish_and_wait({"event_type": "PRODUCT_RECEIVED", "schema_version": 1, "product_id": sku, "zone_id": zone,
                           "quantity": 10})
    v2 = publish_and_wait({"event_type": "PRODUCT_RECEIVED", "schema_version": 2, "product_id": sku, "zone_id": zone,
                           "quantity": 5, "supplier_id": "SUP-001"})
    assert v1["schema_version"] == 1 and v2["schema_version"] == 2
    assert v1["outcome"] == v2["outcome"] == "APPLIED"

    rows = {str(h.event_id): h for h in history(sku)}
    assert rows[v1["event_id"]].schema_version == 1 and rows[v1["event_id"]].supplier_id is None
    assert rows[v2["event_id"]].schema_version == 2 and rows[v2["event_id"]].supplier_id == "SUP-001"
    assert rows[v2["event_id"]].available_after == 15


def test_v1_schema_cannot_carry_supplier():
    response = post_event({"event_type": "PRODUCT_RECEIVED", "schema_version": 1, "product_id": "x", "zone_id": "y",
                           "quantity": 1, "supplier_id": "SUP-001"})
    assert response.status_code == 422 and "supplier_id" in response.text
