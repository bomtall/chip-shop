from typing import TYPE_CHECKING

import polars as pl
import pytest

from fryer.validate.formats import Format, TextFormat
from fryer.validate.registry import load_validator
from fryer.validate.validator import Check, ValidatorName
from tests.validate.subjects import SALES, subject_of

if TYPE_CHECKING:
    from collections.abc import Sequence

POSTCODES = TextFormat(column="postcode", format=Format.POSTCODE)
LSOA_CODES = TextFormat(column="lsoa_code", format=Format.LSOA_CODE)
GSS_CODES = TextFormat(column="lsoa_code", format=Format.GSS_CODE)
AREAS = TextFormat(column="lsoa_code", format=Format.LSOA_OR_DATA_ZONE)


def _check(*, validator: TextFormat, values: Sequence[str | None]) -> Check:
    # The column's values, one for each of the three sales
    column = pl.Series(validator.column, values, dtype=pl.String)
    return validator.check(subject=subject_of(data=SALES.with_columns(column)))


@pytest.mark.parametrize(
    "postcode",
    [
        "Z1 1AA",
        "Z12 3BC",
        "ZZ1 4DE",
        "ZZ12 5FG",
        "Z1Z 6HJ",
        "ZZ1Z 7LN",
        "NPT 1AB",
        "GIR 0AA",
    ],
    ids=["A9", "A99", "AA9", "AA99", "A9A", "AA9A", "NPT", "GIR"],
)
def test_every_shape_of_postcode_fits(postcode: str) -> None:
    values = [postcode, "ZZ9 9ZZ", "ZZ1 1AA"]

    assert _check(validator=POSTCODES, values=values) == Check(
        validator=ValidatorName.TEXT_FORMAT,
        column_name="postcode",
        passed=True,
        measured="0",
        expected="only values in the postcode format",
    )


@pytest.mark.parametrize(
    "postcode",
    [
        "zz1 1aa",
        "ZZ11AA",
        "ZZ1  1AA",
        " ZZ1 1AA",
        "ZZ1 1AA ",
        "ZZ1 AAA",
        "ZZ1 11A",
        "1Z1 1AA",
        "ZZZ1 1AA",
        "ZZ123 1AA",
        "ZZ1 1AÄ",
        "ZZZ 1AA",
        "GIR 0AB",
        "npt 1ab",
        "",
    ],
)
def test_a_postcode_of_another_shape_fails(postcode: str) -> None:
    check = _check(validator=POSTCODES, values=["ZZ1 1AA", postcode, None])

    assert not check.passed
    assert check.measured == "1"


def test_every_unfit_row_counts() -> None:
    check = _check(validator=POSTCODES, values=["ZZ1", "ZZ1", "ZZ1 1AA"])

    assert check.measured == "2"


def test_an_enum_is_judged_by_its_values() -> None:
    postcodes = pl.Series("postcode", ["ZZ1 1AA", "ZZ1", "ZZ1"])
    data = SALES.with_columns(postcodes.cast(pl.Enum(["ZZ1 1AA", "ZZ1"])))

    assert POSTCODES.check(subject=subject_of(data=data)).measured == "2"


def test_a_null_fits_since_not_null_judges_it() -> None:
    assert _check(validator=POSTCODES, values=[None, None, "ZZ1 1AA"]).passed


@pytest.mark.parametrize("code", ["E01000001", "W01999999"])
def test_an_english_or_welsh_lsoa_code_fits(code: str) -> None:
    assert _check(validator=LSOA_CODES, values=["E01000002", code, "W01000003"]).passed


@pytest.mark.parametrize(
    "code",
    ["S01000001", "E02000001", "E0100001", "E010000011", "E0100000A"],
)
def test_any_other_lsoa_code_fails(code: str) -> None:
    check = _check(validator=LSOA_CODES, values=["E01000002", code, "W01000003"])

    assert check.measured == "1"


@pytest.mark.parametrize("code", ["E01000001", "W01999999", "S01019652"])
def test_an_lsoa_code_or_a_scottish_data_zone_fits(code: str) -> None:
    assert _check(validator=AREAS, values=["E01000002", code, "W01000003"]).passed


@pytest.mark.parametrize("code", ["N01000001", "S02000001", "E02000001", "S0100001"])
def test_any_other_area_than_an_lsoa_or_data_zone_fails(code: str) -> None:
    check = _check(validator=AREAS, values=["E01000002", code, "W01000003"])

    assert check.measured == "1"


@pytest.mark.parametrize("code", ["S01000001", "N21000192", "L99999999", "E06000001"])
def test_a_gss_code_of_any_area_fits(code: str) -> None:
    assert _check(validator=GSS_CODES, values=["E01000002", code, "W01000003"]).passed


@pytest.mark.parametrize(
    "code", ["95GG20S1", "E0100001", "E010000011", "e01000001", "E0100000A"]
)
def test_any_other_gss_code_fails(code: str) -> None:
    check = _check(validator=GSS_CODES, values=["E01000002", code, "W01000003"])

    assert check.measured == "1"


@pytest.mark.parametrize(
    "data",
    [SALES, SALES.with_columns(pl.lit(1).alias("postcode"))],
    ids=["missing", "a number"],
)
def test_a_column_missing_or_not_text_is_measured_as_none(data: pl.DataFrame) -> None:
    check = POSTCODES.check(subject=subject_of(data=data))

    assert not check.passed
    assert check.measured is None


def test_config_becomes_a_format_validator() -> None:
    assert (
        load_validator(
            name=ValidatorName.TEXT_FORMAT,
            params={"column": "postcode", "format": "postcode"},
        )
        == POSTCODES
    )
