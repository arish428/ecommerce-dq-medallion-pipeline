import pytest

from medallion.dq_engine import apply_rules, load_rules


def _ids(df, col="id"):
    return sorted(r[col] for r in df.select(col).collect())


def test_not_null_and_regex_quarantine_rows(spark):
    df = spark.createDataFrame(
        [("1", "a@x.com"), (None, "b@x.com"), ("3", "bad-email")], "id string, email string"
    )
    rules = [
        {"name": "id_nn", "type": "not_null", "column": "id", "severity": "error"},
        {
            "name": "email_re",
            "type": "regex",
            "column": "email",
            "pattern": r"^[^@\s]+@[^@\s]+\.[^@\s]+$",
            "severity": "error",
        },
    ]
    res = apply_rules(df, "t", rules)
    assert _ids(res.valid) == ["1"]
    failed = {r["email"]: r["dq_failed_rules"] for r in res.quarantine.collect()}
    assert failed == {"b@x.com": ["id_nn"], "bad-email": ["email_re"]}


def test_range_treats_null_as_failure(spark):
    df = spark.createDataFrame([("a", 5), ("b", 0), ("c", None)], "id string, qty int")
    rules = [{"name": "qty", "type": "range", "column": "qty", "min": 1, "max": 10, "severity": "error"}]
    res = apply_rules(df, "t", rules)
    assert _ids(res.valid) == ["a"]
    assert res.quarantine.count() == 2


def test_warn_rules_do_not_quarantine(spark):
    df = spark.createDataFrame([("a", "x"), ("b", "zzz")], "id string, cat string")
    rules = [
        {"name": "cat_ok", "type": "accepted_values", "column": "cat", "values": ["x"], "severity": "warn"}
    ]
    res = apply_rules(df, "t", rules)
    assert res.valid.count() == 2
    assert res.quarantine.count() == 0
    warned = {r["id"]: r["dq_warnings"] for r in res.valid.collect()}
    assert warned == {"a": [], "b": ["cat_ok"]}
    assert res.metrics[0]["rows_failed"] == 1


def test_foreign_key_against_reference_table(spark):
    parents = spark.createDataFrame([("p1",), ("p2",)], "pid string")
    children = spark.createDataFrame([("c1", "p1"), ("c2", "p9")], "id string, pid string")
    rules = [
        {
            "name": "fk",
            "type": "foreign_key",
            "column": "pid",
            "ref_table": "parents",
            "ref_column": "pid",
            "severity": "error",
        }
    ]
    res = apply_rules(children, "children", rules, refs={"parents": parents})
    assert _ids(res.valid) == ["c1"]
    assert res.valid.columns == ["id", "pid", "dq_warnings"]  # helper join column removed


def test_expression_rule_and_metrics(spark):
    df = spark.createDataFrame([("a", 10, 5), ("b", 1, 5)], "id string, x int, y int")
    rules = [{"name": "x_gt_y", "type": "expression", "expr": "x > y", "severity": "error"}]
    res = apply_rules(df, "t", rules, run_id="r1")
    m = res.metrics[0]
    assert (m["rows_checked"], m["rows_failed"], m["fail_rate"], m["run_id"]) == (2, 1, 0.5, "r1")
    q = res.quarantine.collect()[0]
    assert (q["id"], q["dq_table"], q["dq_run_id"]) == ("b", "t", "r1")


def test_load_rules_rejects_unknown_type(tmp_path):
    cfg = tmp_path / "rules.yaml"
    cfg.write_text("t:\n  primary_key: [id]\n  rules:\n    - {name: r, type: magic}\n")
    with pytest.raises(ValueError, match="unknown rule type"):
        load_rules(cfg)


def test_repo_rules_file_is_valid():
    rules = load_rules("config/dq_rules.yaml")
    assert set(rules) == {"customers", "products", "orders", "order_items"}
