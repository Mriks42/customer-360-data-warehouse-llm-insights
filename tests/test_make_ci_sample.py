"""The CI sample cutter: stable selection, consistent references, records copied verbatim."""

from pathlib import Path

from scripts.make_ci_sample import in_sample, main, records

HEADERS = {
    "customers": '"customer_id","customer_unique_id","customer_zip_code_prefix",'
    '"customer_city","customer_state"',
    "orders": '"order_id","customer_id","order_status","order_purchase_timestamp"',
    "order_items": '"order_id","order_item_id","product_id","seller_id"',
    "order_payments": '"order_id","payment_sequential","payment_value"',
    "order_reviews": '"review_id","order_id","review_comment_message"',
    "products": '"product_id","product_category_name"',
    "sellers": '"seller_id","seller_zip_code_prefix"',
    "geolocation": '"geolocation_zip_code_prefix","geolocation_lat"',
}  # fmt: skip


def first_ids(wanted: bool, n: int) -> list[str]:
    """customer_unique_ids that are (or aren't) in the sample."""
    out, i = [], 0
    while len(out) < n:
        uid = f"u{i:05d}"
        if in_sample(uid) == wanted:
            out.append(uid)
        i += 1
    return out


def write_olist(d: Path, rows: dict[str, list[str]]) -> None:
    d.mkdir()
    for name, header in HEADERS.items():
        text = header + "\n" + "".join(r + "\n" for r in rows.get(name, []))
        (d / f"olist_{name}_dataset.csv").write_text(text, encoding="utf-8")
    (d / "product_category_name_translation.csv").write_text(
        "﻿product_category_name,product_category_name_english\nbeleza,beauty\n"
    )


def test_selection_is_stable_and_about_one_percent():
    ids = [f"customer-{i}" for i in range(20_000)]
    picked = [i for i in ids if in_sample(i)]
    assert 150 < len(picked) < 250
    assert picked == [i for i in ids if in_sample(i)]  # sha256, not Python's salted hash()


def test_records_keep_their_exact_text(tmp_path):
    path = tmp_path / "r.csv"
    raw = 'a,b\n"x","line one\nline two"\ny,\n'
    path.write_text(raw, encoding="utf-8")
    got = list(records(path))
    assert got == [
        ({"a": "x", "b": "line one\nline two"}, '"x","line one\nline two"\n'),
        ({"a": "y", "b": ""}, "y,\n"),  # empty stays unquoted: NULL for Postgres COPY
    ]


def test_sample_is_consistent(tmp_path):
    (keep,) = first_ids(True, 1)
    (drop,) = first_ids(False, 1)
    src = tmp_path / "olist"
    write_olist(
        src,
        {
            "customers": [f"c1,{keep},01001,sp,SP", f"c2,{drop},02002,sp,SP"],
            "orders": ["o1,c1,delivered,2017-01-01", "o2,c2,delivered,2017-01-02"],
            "order_items": ["o1,1,p1,s1", "o2,1,p2,s2"],
            "order_payments": ["o1,1,10.0", "o2,1,20.0"],
            "order_reviews": ['r1,o1,"great\nproduct"', "r2,o2,"],
            "products": ["p1,beleza", "p2,beleza"],
            "sellers": ["s1,03003", "s2,04004"],
            "geolocation": [f"01001,{i}" for i in range(7)] + ["03003,1", "02002,1"],
        },
    )
    out = tmp_path / "out"
    assert main(["--olist-dir", str(src), "--out", str(out)]) == 0

    def body(name: str) -> list[str]:
        return (out / f"olist_{name}_dataset.csv").read_text().split("\n", 1)[1].splitlines()

    assert body("customers") == [f"c1,{keep},01001,sp,SP"]
    assert body("orders") == ["o1,c1,delivered,2017-01-01"]
    assert body("order_items") == ["o1,1,p1,s1"]
    assert body("order_reviews") == ['r1,o1,"great', 'product"']  # the embedded newline survives
    assert body("products") == ["p1,beleza"] and body("sellers") == ["s1,03003"]
    # Customer and seller zip prefixes, at most 5 rows each; other prefixes dropped.
    assert body("geolocation") == [f"01001,{i}" for i in range(5)] + ["03003,1"]
    assert (out / "product_category_name_translation.csv").read_bytes().startswith(b"\xef\xbb\xbf")
