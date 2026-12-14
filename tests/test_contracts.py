import pytest

from seoul_pipeline import contracts, faults


def test_clean_day_passes(clean_day):
    report = contracts.validate(clean_day)
    assert report.ok, report.summary()
    assert report.row_count == 600


@pytest.mark.parametrize("name", sorted(faults.CONTRACT_FAULTS))
def test_every_contract_fault_is_caught(clean_day, name):
    report = contracts.validate(faults.CONTRACT_FAULTS[name](clean_day))
    assert not report.ok, f"{name} slipped through"


@pytest.mark.parametrize(
    ("name", "check"),
    [
        ("duplicate_rows", "line_station_unique"),
        ("negative_counts", "counts_are_non_negative_integers"),
        ("text_in_counts", "counts_are_non_negative_integers"),
        ("blank_station", "line_and_station_not_blank"),
        ("renamed_column", "schema_has_all_fields"),
        ("wrong_date", "use_date_matches_partition"),
        ("truncated_download", "row_count_matches_source"),
        ("unit_error", "counts_below_sanity_ceiling"),
        ("empty_day", "min_row_count"),
    ],
)
def test_the_right_check_fires(clean_day, name, check):
    report = contracts.validate(faults.CONTRACT_FAULTS[name](clean_day))
    assert check in {c.name for c in report.errors}


@pytest.mark.parametrize("name", sorted(faults.MODEL_FAULTS))
def test_model_level_faults_pass_the_contract(clean_day, name):
    assert contracts.validate(faults.MODEL_FAULTS[name](clean_day)).ok


def test_counts_as_strings_and_floats_are_fine(clean_day):
    for r in clean_day.records[:3]:
        r["GTON_TNOPE"] = f"{int(r['GTON_TNOPE']):,}"
        r["GTOFF_TNOPE"] = float(r["GTOFF_TNOPE"])
    assert contracts.validate(clean_day).ok


def test_many_zero_stations_is_only_a_warning(clean_day):
    for r in clean_day.records[:40]:
        r["GTON_TNOPE"] = r["GTOFF_TNOPE"] = 0
    report = contracts.validate(clean_day)
    assert report.ok and [w.name for w in report.warnings] == ["few_stations_with_zero_traffic"]
