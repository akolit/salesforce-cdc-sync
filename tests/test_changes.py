from datetime import datetime, timezone

import pytest

from sfsync.changes import DELETE, REFETCH, RESYNC, UPSERT, cdc_ops, compound_column, decode_bitmap, platform_event_ops
from sfsync.config import TopicConfig, objects_for_topic

from .fakes import account_schema, bitmap, header, rid

S = account_schema()
TS = 1_766_000_000_000


def test_bitmap_roundtrip_top_and_nested():
    names = ["Name", "AnnualRevenue", "BillingAddress.City", "BillingAddress.Country"]
    bm = bitmap(S, names)
    assert bm[0].startswith("0x") and bm[1].startswith("3-")
    assert sorted(decode_bitmap(S, bm)) == sorted(names + ["BillingAddress"])


def test_bitmap_real_salesforce_example():
    # Bit 0 = ChangeEventHeader, bits 1,2 = Name, Type
    assert decode_bitmap(S, ["0x06"]) == ["Name", "Type"]


@pytest.mark.parametrize("parent,child,col", [
    ("BillingAddress", "City", "BillingCity"), ("Address", "Street", "Street"),
    ("Name", "FirstName", "FirstName"), ("Loc__c", "Latitude", "Loc__Latitude__s")])
def test_compound_column(parent, child, col):
    assert compound_column(parent, child) == col


def test_create_flattens_all_non_null():
    p = {"ChangeEventHeader": header("Account", [rid(1)], "CREATE", TS), "Name": "Acme",
         "BillingAddress": {"Street": "1 Main", "City": "Athens", "State": None, "PostalCode": None, "Country": "GR"},
         "AnnualRevenue": 10.5}
    [op] = cdc_ops(p, S)
    assert op.kind == UPSERT and not op.partial and op.record_ids == [rid(1)]
    assert op.fields == {"Name": "Acme", "BillingStreet": "1 Main", "BillingCity": "Athens",
                         "BillingState": None, "BillingPostalCode": None, "BillingCountry": "GR", "AnnualRevenue": 10.5}
    assert op.version_ts == datetime.fromtimestamp(TS / 1000, tz=timezone.utc)


def test_update_only_changed_and_nulled():
    h = header("Account", [rid(1)], "UPDATE", TS, changed=["Name", "BillingAddress.City", "Description"],
               nulled=["Description"])
    p = {"ChangeEventHeader": h, "Name": "New", "BillingAddress": {"City": "Patras", "Street": None},
         "Type": None, "Description": None}
    [op] = cdc_ops(p, S)
    assert op.partial
    assert op.fields == {"Name": "New", "BillingCity": "Patras", "Description": None}


def test_update_whole_compound_nulled():
    h = header("Account", [rid(1)], "UPDATE", TS, changed=["BillingAddress"], nulled=["BillingAddress"])
    [op] = cdc_ops({"ChangeEventHeader": h}, S)
    assert op.fields == {f"Billing{k}": None for k in ("Street", "City", "State", "PostalCode", "Country")}


def test_delete_gap_overflow_diff():
    assert cdc_ops({"ChangeEventHeader": header("Account", [rid(1), rid(2)], "DELETE", TS)}, S)[0].kind == DELETE
    gap = cdc_ops({"ChangeEventHeader": header("Account", [rid(3)], "GAP_UPDATE", TS)}, S)[0]
    assert gap.kind == REFETCH and gap.record_ids == [rid(3)]
    ov = cdc_ops({"ChangeEventHeader": header("Account", [], "GAP_OVERFLOW", TS)}, S, overflow_lookback=60)[0]
    assert ov.kind == RESYNC and ov.since == datetime.fromtimestamp(TS / 1000 - 60, tz=timezone.utc)
    diff = cdc_ops({"ChangeEventHeader": header("Account", [rid(4)], "UPDATE", TS, changed=["Description"],
                                                diff=["Description"]), "Description": "@@ -1 +1 @@"}, S)[0]
    assert diff.kind == REFETCH


def test_platform_event_mapping():
    t = TopicConfig(name="/event/Contact_Change__e", type="platform_event", object="Contact",
                    record_id_field="Record_Id__c", operation_field="Operation__c",
                    fields={"Last_Name__c": "LastName", "Email__c": "Email"})
    p = {"Record_Id__c": rid(9, "003"), "Operation__c": "update", "Last_Name__c": "Smith", "Email__c": None,
         "CreatedDate": TS, "CreatedById": "005", "EventUuid": "u"}
    [op] = platform_event_ops(p, t)
    assert op.kind == UPSERT and op.sobject == "Contact" and op.fields == {"LastName": "Smith", "Email": None}
    p["Operation__c"] = "DELETE"
    assert platform_event_ops(p, t)[0].kind == DELETE
    p["Operation__c"] = "MERGE"
    with pytest.raises(ValueError):
        platform_event_ops(p, t)


def test_platform_event_json_payload_and_refetch():
    t = TopicConfig(name="/event/X__e", type="platform_event", object="Account", payload_json_field="Payload__c")
    p = {"Record_Id__c": rid(1), "Payload__c": '{"attributes":{}, "Name":"A", "Id":"x"}', "CreatedDate": TS}
    assert platform_event_ops(p, t)[0].fields == {"Name": "A"}
    t.refetch = True
    assert platform_event_ops(p, t)[0].kind == REFETCH


def test_objects_for_topic():
    assert objects_for_topic(TopicConfig(name="/data/AccountChangeEvent")) == ["Account"]
    assert objects_for_topic(TopicConfig(name="/data/Invoice__ChangeEvent")) == ["Invoice__c"]
    assert objects_for_topic(TopicConfig(name="/data/Mirror__chn", objects=["Account", "Contact"])) == ["Account", "Contact"]


def test_wildcard_record_ids_trigger_full_reread():
    [op] = cdc_ops({"ChangeEventHeader": header("Account", ["001*"], "UPDATE", TS, changed=["Name"])}, S)
    assert op.kind == RESYNC and op.since is None


PERSON_NAME = {"type": "record", "name": "Name", "namespace": "com.sforce.eventbus", "fields": [
    {"name": n, "type": ["null", "string"], "default": None} for n in ("Salutation", "FirstName", "LastName")
]}
CONTACT = {"type": "record", "name": "ContactChangeEvent", "fields": [
    {"name": "ChangeEventHeader", "type": {"type": "record", "name": "H", "fields": []}},
    {"name": "Name", "type": ["null", PERSON_NAME], "default": None},
    {"name": "Email", "type": ["null", "string"], "default": None},
]}


def test_person_name_change_also_rereads_the_record():
    h = header("Contact", [rid(5)], "UPDATE", TS, changed=["Name.LastName"], schema=CONTACT)
    ops = cdc_ops({"ChangeEventHeader": h, "Name": {"LastName": "Smith"}}, CONTACT)
    assert [o.kind for o in ops] == [UPSERT, REFETCH]
    assert ops[0].fields == {"LastName": "Smith"} and ops[1].record_ids == [rid(5)]


def test_person_create_rereads_and_other_changes_do_not():
    h = header("Contact", [rid(6)], "CREATE", TS)
    ops = cdc_ops({"ChangeEventHeader": h, "Name": {"FirstName": "Ann", "LastName": "Lee"}, "Email": "a@b.c"}, CONTACT)
    assert [o.kind for o in ops] == [UPSERT, REFETCH]
    h = header("Contact", [rid(6)], "UPDATE", TS, changed=["Email"], schema=CONTACT)
    ops = cdc_ops({"ChangeEventHeader": h, "Email": "x@y.z"}, CONTACT)
    assert [o.kind for o in ops] == [UPSERT]
