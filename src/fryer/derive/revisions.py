import polars as pl

# The columns a source of publications gives each row from its key: the
# first day of the period its file is of, and the day the file was published
# as a revision, null for the period's first file
QUARTER = "quarter"
REVISED_ON = "revised_on"


def vte_risk_assessment_latest(*, vte_risk_assessment: pl.LazyFrame) -> pl.LazyFrame:
    # Each quarter's figures as NHS England published them last, every row of
    # that one file, so a provider a revision leaves out is left out too
    return published_last(
        frame=vte_risk_assessment, period=QUARTER, revised_on=REVISED_ON
    )


def vte_risk_assessment_before_2020_latest(
    *, vte_risk_assessment_before_2020: pl.LazyFrame
) -> pl.LazyFrame:
    # The same of the quarters NHS England published before the collection
    # stopped in 2020, laid out otherwise
    return published_last(
        frame=vte_risk_assessment_before_2020, period=QUARTER, revised_on=REVISED_ON
    )


def vte_risk_assessment_before_2017_latest(
    *, vte_risk_assessment_before_2017: pl.LazyFrame
) -> pl.LazyFrame:
    # The same of the quarters of 2015-16 and 2016-17, whose revisions are
    # dated by the day their headings say
    return published_last(
        frame=vte_risk_assessment_before_2017, period=QUARTER, revised_on=REVISED_ON
    )


def vte_risk_assessment_before_2015_latest(
    *, vte_risk_assessment_before_2015: pl.LazyFrame
) -> pl.LazyFrame:
    # The same of the quarters of 2014-15, whose revisions are dated by the
    # last day their headings say, with what a provider's month is marked as
    return published_last(
        frame=vte_risk_assessment_before_2015, period=QUARTER, revised_on=REVISED_ON
    )


def vte_risk_assessment_before_2012_latest(
    *, vte_risk_assessment_before_2012: pl.LazyFrame
) -> pl.LazyFrame:
    # The same of 2011-12's second quarter, published as a workbook alone
    return published_last(
        frame=vte_risk_assessment_before_2012, period=QUARTER, revised_on=REVISED_ON
    )


def vte_risk_assessment_before_2011_latest(
    *, vte_risk_assessment_before_2011: pl.LazyFrame
) -> pl.LazyFrame:
    # The same of 2010-11's second to fourth quarters, the first published,
    # each as a workbook alone, laid out otherwise
    return published_last(
        frame=vte_risk_assessment_before_2011, period=QUARTER, revised_on=REVISED_ON
    )


def published_last(
    *, frame: pl.LazyFrame, period: str, revised_on: str
) -> pl.LazyFrame:
    # The rows of each period's file published last: its latest revision, or
    # its first file, whose day of revision is null, where it has none
    latest = pl.col(revised_on).max().over(period)
    return frame.filter(pl.col(revised_on).eq_missing(latest))
