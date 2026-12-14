import pytest

from seoul_pipeline.sources.csv_files import extracts_from_csv, read_csv_file

CSV = (
    "사용일자,노선명,역명,승차총승객수,하차총승객수,등록일자\n20251101,2호선,강남,50000,51000,20251104\n"
    "20251101,2호선,역삼,30000,29000,20251104\n20251102,2호선,강남,40000,40500,20251105\n"
)


@pytest.mark.parametrize("encoding", ["utf-8-sig", "cp949"])
def test_reads_both_encodings_and_renames_headers(tmp_path, encoding):
    path = tmp_path / "CARD_SUBWAY_MONTH_202511.csv"
    path.write_bytes(CSV.encode(encoding))
    by_day = read_csv_file(path)
    assert sorted(d.isoformat() for d in by_day) == ["2025-11-01", "2025-11-02"]
    first = by_day[min(by_day)][0]
    assert first["SBWY_STNS_NM"] == "강남" and first["GTON_TNOPE"] == "50000"


def test_unknown_column_is_rejected(tmp_path):
    path = tmp_path / "x.csv"
    path.write_text(CSV.replace("역명", "역이름"), encoding="utf-8")
    with pytest.raises(ValueError, match="unexpected columns"):
        read_csv_file(path)


def test_one_extract_per_day(tmp_path):
    path = tmp_path / "x.csv"
    path.write_text(CSV, encoding="utf-8")
    extracts = extracts_from_csv(path)
    assert [len(e.records) for e in extracts] == [2, 1]
    assert {e.source for e in extracts} == {"seoul_csv"}
