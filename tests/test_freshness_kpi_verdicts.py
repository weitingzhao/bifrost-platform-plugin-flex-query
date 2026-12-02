"""2026-12-01, console survey: the console judged Flex freshness with its own
48h/72h, 7d/14d and 90d/180d. The KPIs now carry their thresholds and verdict;
the boundary cases check warn and fail start exactly at the threshold."""

from bifrost_flex_query.api.freshness_kpis import AGE_THRESHOLDS, _age_block, _verdict


def test_verdicts_follow_the_thresholds():
    warn, fail = AGE_THRESHOLDS["last_successful_sync"]
    assert (warn, fail) == (48 * 3600, 72 * 3600)
    assert _verdict("last_successful_sync", None) == "unknown"
    assert _verdict("last_successful_sync", warn - 1) == "ok"
    assert _verdict("last_successful_sync", warn) == "warn"
    assert _verdict("last_successful_sync", fail) == "fail"


def test_every_age_block_carries_its_thresholds():
    for kpi, (warn, fail) in AGE_THRESHOLDS.items():
        block = _age_block(kpi, None, None)
        assert block["warn_after_seconds"] == warn
        assert block["fail_after_seconds"] == fail
        assert block["verdict"] == "unknown"
