from datetime import date

from seoul_pipeline.sources import synthetic


def test_same_day_gives_same_numbers():
    a, b = synthetic.generate_day(date(2025, 11, 3)), synthetic.generate_day(date(2025, 11, 3))
    assert a.records == b.records


def test_six_hundred_unique_stations():
    keys = {(r["SBWY_ROUT_LN_NM"], r["SBWY_STNS_NM"]) for r in synthetic.generate_day(date(2025, 11, 3)).records}
    assert len(keys) == 600


def total(day):
    return sum(r["GTON_TNOPE"] for r in synthetic.generate_day(day).records)


def test_weekday_busier_than_sunday_busier_than_chuseok():
    weekday, sunday, chuseok = total(date(2025, 11, 5)), total(date(2025, 11, 9)), total(date(2025, 10, 6))
    assert weekday > sunday > chuseok
    assert 5_000_000 < weekday < 10_000_000
