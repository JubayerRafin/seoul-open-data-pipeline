import json

import pytest

from seoul_pipeline import landing


def test_round_trip(tmp_path, clean_day):
    path = landing.write_partition(tmp_path, clean_day)
    assert path.name == "use_date=2025-11-03"
    back, manifest = landing.read_partition(path)
    assert back.records == clean_day.records
    assert manifest["row_count"] == 600 and manifest["source"] == "synthetic"


def test_rewrite_replaces_and_leaves_no_temp_folders(tmp_path, clean_day):
    landing.write_partition(tmp_path, clean_day)
    clean_day.records = clean_day.records[:10]
    path = landing.write_partition(tmp_path, clean_day)
    back, _ = landing.read_partition(path)
    assert len(back.records) == 10
    assert [p.name for p in tmp_path.iterdir()] == ["use_date=2025-11-03"]


def test_tampered_file_is_detected(tmp_path, clean_day):
    path = landing.write_partition(tmp_path, clean_day)
    rows = path / landing.ROWS_FILE
    rows.write_text(rows.read_text(encoding="utf-8").replace("강남", "강북"), encoding="utf-8")
    with pytest.raises(ValueError, match="checksum"):
        landing.read_partition(path)


def test_korean_text_is_stored_readably(tmp_path, clean_day):
    path = landing.write_partition(tmp_path, clean_day)
    first = json.loads((path / landing.ROWS_FILE).read_text(encoding="utf-8").splitlines()[0])
    assert first["SBWY_ROUT_LN_NM"].endswith("호선")
