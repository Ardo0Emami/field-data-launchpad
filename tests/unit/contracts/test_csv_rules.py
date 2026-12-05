import pytest

from launchpad.contracts.csv_rules import (
    INCIDENT_CODE,
    ContractError,
    DetailCode,
    IncidentCode,
    count_logical_records,
    parse_rows,
    resolve_header,
)

VOCAB = {"brand": {"A", "B"}, "territory": {"EAST", "WEST"}, "channel": {"EMAIL", "REP_CALL"}}
RXH = "external_hcp_id,brand,week_start,rx_count\n"
TERR = "hcp_id,brand,territory,valid_from,valid_to\n"
T1, T2, T3 = "2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z", "2026-03-01T00:00:00Z"


def parse(name, text, delim=",", aliases=None, additive=(), vocab=VOCAB, cap=100, data=None):
    return parse_rows(name, data or text.encode(), delim, aliases or {}, additive, vocab, cap)


def codes(res):
    return [(v.code, v.row_index, v.column) for v in res.violations]


def test_good_rx_row_is_typed():
    r = parse("rx_weekly", RXH + "h1,A,2026-11-09,5\n")
    assert r.violations == []
    assert r.rows[0]["rx_count"] == 5 and r.rows[0]["week_start"].isoformat() == "2026-11-09"


def test_timestamps_become_utc():
    r = parse("territory", TERR + "h1,A,EAST,2026-01-01T01:00:00+01:00,\n")
    assert r.rows[0]["valid_from"].isoformat() == "2026-01-01T00:00:00+00:00"
    assert r.rows[0]["valid_to"] is None


def test_semicolon_birch_aliases():
    al = {
        "hcp_ref": "external_hcp_id",
        "product": "brand",
        "period_start": "week_start",
        "total_rx": "rx_count",
    }
    r = parse("rx_weekly", "hcp_ref;product;period_start;total_rx\nh1;A;2026-11-09;7\n", ";", al)
    assert r.violations == [] and r.rows[0]["external_hcp_id"] == "h1" and r.rows[0]["rx_count"] == 7


def test_alder_wrong_alias_missing_and_unknown():
    al = {
        "provider_id": "external_hcp_id",
        "brand_id": "brand",
        "week": "week_start",
        "script_total": "rx_count",
    }
    h = resolve_header("rx_weekly", ["provider_id", "brand_id", "week", "script_volume"], al, ())
    assert h.missing == ["rx_count"] and h.unknown == ["script_volume"]
    r = parse("rx_weekly", "provider_id,brand_id,week,script_volume\n", aliases=al)
    assert [c for c, *_ in codes(r)] == [DetailCode.HEADER_MISSING_COLUMN, DetailCode.HEADER_UNKNOWN_COLUMN]
    assert r.rows == []


def test_canonical_name_rejected_when_aliased():
    h = resolve_header(
        "rx_weekly", ["external_hcp_id", "brand", "week_start", "rx_count"], {"p": "external_hcp_id"}, ()
    )
    assert h.missing == ["external_hcp_id"] and h.unknown == ["external_hcp_id"]


def test_header_duplicate():
    r = parse("rx_weekly", "external_hcp_id,brand,week_start,rx_count,brand\n")
    assert codes(r) == [(DetailCode.HEADER_DUPLICATE, None, "brand")]


def test_additive_column_single_warning_and_dropped():
    r = parse(
        "rx_weekly",
        "external_hcp_id,x1,brand,week_start,rx_count,x2\nh1,a,A,2026-11-09,1,b\n",
        additive=["x1", "x2"],
    )
    assert codes(r) == [(DetailCode.ADDITIVE_COLUMN, None, "x1,x2")]
    assert set(r.rows[0]) == {"external_hcp_id", "brand", "week_start", "rx_count", "row_index"}
    assert INCIDENT_CODE[DetailCode.ADDITIVE_COLUMN] == IncidentCode.CONTRACT_ADDITIVE_COLUMN


def test_unapproved_extra_column_is_unknown():
    r = parse("rx_weekly", "external_hcp_id,brand,week_start,rx_count,zz\n")
    assert codes(r) == [(DetailCode.HEADER_UNKNOWN_COLUMN, None, "zz")]


def test_incident_mapping_covers_all_codes():
    assert set(INCIDENT_CODE) == set(DetailCode)
    assert INCIDENT_CODE[DetailCode.OBJECT_MISSING] == "MISSING_PACKAGE"
    assert INCIDENT_CODE[DetailCode.FILE_LIMIT] == "CONTRACT_HEADER"
    assert INCIDENT_CODE[DetailCode.INTERVAL_OVERLAP] == "DQ_RECONCILIATION"


def test_quoted_newline_and_delimiter_one_record():
    data = b'a,b\r\n"x,\ny",z\r\n1,2\r\n'
    assert count_logical_records(data, ",") == 2
    assert count_logical_records(b"a,b\n", ",") == 0 and count_logical_records(b"", ",") == 0


def test_crlf_accepted():
    assert parse("rx_weekly", RXH.replace("\n", "\r\n") + "h1,A,2026-11-09,5\r\n").violations == []


def test_bom_rejected():
    for call in (
        lambda: count_logical_records(b"\xef\xbb\xbfa\n", ","),
        lambda: parse("rx_weekly", "", data=b"\xef\xbb\xbf" + RXH.encode()),
    ):
        with pytest.raises(ContractError) as e:
            call()
        assert e.value.code == DetailCode.FILE_ENCODING


def test_bad_utf8():
    with pytest.raises(ContractError) as e:
        count_logical_records(b"a\n\xff\n", ",")
    assert e.value.code == DetailCode.FILE_ENCODING


def test_file_limit_bytes_and_rows():
    with pytest.raises(ContractError) as e:
        parse_rows("rx_weekly", b"x" * 11, ",", {}, (), VOCAB, 10, max_bytes=10)
    assert e.value.code == DetailCode.FILE_LIMIT
    with pytest.raises(ContractError) as e:
        parse("rx_weekly", RXH + "h1,A,2026-11-09,1\nh2,A,2026-11-09,1\n", cap=1)
    assert e.value.code == DetailCode.FILE_LIMIT


def test_blank_required():
    r = parse("rx_weekly", RXH + "h1,A,2026-11-09,\n")
    assert codes(r) == [(DetailCode.ROW_BLANK_REQUIRED, 1, "rx_count")]


@pytest.mark.parametrize("bad", ["2147483648", "-1", "01", " 1", "1.0", "1,000"])
def test_int32_rejected(bad):
    r = parse("rx_weekly", RXH + f'h1,A,2026-11-09,"{bad}"\n')
    assert codes(r) == [(DetailCode.ROW_BAD_TYPE, 1, "rx_count")]
    assert "2147483648" not in repr(r.violations)


def test_int32_edges_ok():
    r = parse("rx_weekly", RXH + "h1,A,2026-11-09,2147483647\nh2,A,2026-11-09,0\n")
    assert r.violations == [] and r.rows[0]["rx_count"] == 2147483647


def test_bad_type_value_not_leaked():
    r = parse("rx_weekly", RXH + "SECRETID!,A,2026-11-09,1\n")
    assert codes(r) == [(DetailCode.ROW_BAD_TYPE, 1, "external_hcp_id")]
    assert "SECRETID" not in repr(r.violations)


def test_week_start_must_be_monday_and_real_date():
    assert codes(parse("rx_weekly", RXH + "h1,A,2026-11-10,1\n")) == [
        (DetailCode.ROW_BAD_TYPE, 1, "week_start")
    ]
    assert codes(parse("rx_weekly", RXH + "h1,A,2026-13-09,1\n")) == [
        (DetailCode.ROW_BAD_TYPE, 1, "week_start")
    ]


def test_timestamp_without_offset_rejected():
    r = parse("territory", TERR + "h1,A,EAST,2026-01-01T00:00:00,\n")
    assert codes(r) == [(DetailCode.ROW_BAD_TYPE, 1, "valid_from")]


def test_wrong_field_count_and_bad_quoting():
    r = parse("rx_weekly", RXH + "h1,A,2026-11-09\n")
    assert codes(r) == [(DetailCode.ROW_BAD_TYPE, 1, None)]
    r = parse("rx_weekly", RXH + 'h1,A,2026-11-09,1\n"h2,A,2026-11-09,1\n')
    assert codes(r) == [(DetailCode.ROW_BAD_TYPE, 2, None)]


def test_bad_interval():
    r = parse("territory", TERR + f"h1,A,EAST,{T2},{T1}\nh2,A,EAST,{T1},{T1}\n")
    assert codes(r) == [
        (DetailCode.ROW_BAD_INTERVAL, 1, "valid_to"),
        (DetailCode.ROW_BAD_INTERVAL, 2, "valid_to"),
    ]


def test_vocab_unknown():
    r = parse("territory", TERR + f"h1,A,NORTH,{T1},\n")
    assert codes(r) == [(DetailCode.VOCAB_UNKNOWN, 1, "territory")]
    assert "NORTH" not in repr(r.violations)


def test_eligibility_status_enum_and_identity_namespace_vocab():
    eh = "hcp_id,brand,channel,status,valid_from,valid_to\n"
    r = parse("eligibility", eh + f"h1,A,EMAIL,MAYBE,{T1},\n")
    assert codes(r) == [(DetailCode.VOCAB_UNKNOWN, 1, "status")]
    ih = "id_namespace,external_hcp_id,hcp_id,valid_from,valid_to\n"
    v = {**VOCAB, "id_namespace": {"rx", "veeva"}}
    assert parse("identity", ih + f"rx,e1,h1,{T1},\nveeva,e1,h1,{T1},\n", vocab=v).violations == []
    r = parse("identity", ih + f"other,e1,h1,{T1},\n", vocab=v)
    assert codes(r) == [(DetailCode.VOCAB_UNKNOWN, 1, "id_namespace")]


def test_touching_ok_overlap_rejected():
    ok = parse("territory", TERR + f"h1,A,EAST,{T1},{T2}\nh1,A,WEST,{T2},{T3}\nh1,B,WEST,{T1},\n")
    assert ok.violations == []
    bad = parse("territory", TERR + f"h1,A,EAST,{T1},{T3}\nh1,A,WEST,{T2},{T3}\n")
    assert codes(bad) == [(DetailCode.INTERVAL_OVERLAP, 2, "valid_from")]


def test_open_ended_overlaps_later_and_identical():
    r = parse("territory", TERR + f"h1,A,EAST,{T1},\nh1,A,WEST,{T3},\n")
    assert codes(r) == [(DetailCode.INTERVAL_OVERLAP, 2, "valid_from")]
    r = parse("territory", TERR + f"h1,A,EAST,{T1},{T2}\nh1,A,EAST,{T1},{T2}\n")
    assert codes(r) == [(DetailCode.INTERVAL_OVERLAP, 2, "valid_from")]


def test_eligibility_overlap_per_channel_only():
    eh = "hcp_id,brand,channel,status,valid_from,valid_to\n"
    ok = parse("eligibility", eh + f"h1,A,EMAIL,DENY,{T1},\nh1,A,REP_CALL,ALLOW,{T1},\n")
    assert ok.violations == []


def test_duplicate_rx_key():
    r = parse("rx_weekly", RXH + "h1,A,2026-11-09,1\nh1,A,2026-11-09,2\nh1,B,2026-11-09,2\n")
    assert codes(r) == [(DetailCode.DUPLICATE_KEY, 2, None)]


def test_zero_byte_file_is_missing_but_header_only_is_valid() -> None:
    with pytest.raises(ContractError) as e:
        parse_rows("rx_weekly", b"", ",", {}, (), VOCAB, 10)
    assert e.value.args[0] == DetailCode.OBJECT_MISSING
    assert parse("rx_weekly", "external_hcp_id,brand,week_start,rx_count\n").rows == []
