from datetime import date

import pytest

from seoul_pipeline import contracts, faults, landing, pipeline, warehouse


def count(settings, sql):
    with warehouse.connect(settings.warehouse_path, read_only=True) as con:
        return con.execute(sql).fetchone()[0]


def test_loading_a_day_twice_does_not_duplicate(settings, clean_day):
    for _ in range(2):
        pipeline.validate_and_load(landing.write_partition(settings.landing_dir, clean_day), settings)
    assert count(settings, "select count(*) from raw.card_subway_stats") == 600
    assert count(settings, "select count(*) from ops.load_audit where status = 'loaded'") == 2


def test_bad_day_is_quarantined_and_audited(settings, clean_day):
    bad = faults.negative_counts(clean_day)
    partition = landing.write_partition(settings.landing_dir, bad)
    with pytest.raises(contracts.ContractViolation):
        pipeline.validate_and_load(partition, settings)
    assert not partition.exists()
    assert (settings.data_dir / "quarantine" / partition.name).exists()
    assert count(settings, "select count(*) from raw.card_subway_stats") == 0
    assert count(settings, "select status from ops.load_audit") == "rejected"


def test_replay_rebuilds_from_landing_only(settings):
    for d in (3, 4, 5):
        pipeline.extract_and_land(date(2025, 11, d), "synthetic", settings)
    assert pipeline.replay_landing(settings) == 3
    settings.warehouse_path.unlink()
    assert pipeline.replay_landing(settings) == 3
    assert count(settings, "select count(distinct _partition_date) from raw.card_subway_stats") == 3


def test_raw_values_are_kept_as_text(settings, clean_day):
    pipeline.validate_and_load(landing.write_partition(settings.landing_dir, clean_day), settings)
    assert count(settings, "select typeof(gton_tnope) from raw.card_subway_stats limit 1") == "VARCHAR"


def test_target_date_respects_lag():
    assert pipeline.target_date_for(date(2025, 12, 4), 3) == date(2025, 12, 1)
