import json
from datetime import UTC, datetime
from typing import TYPE_CHECKING

import pytest

from fryer.core.declaration import Source
from fryer.fetch import gho_odata
from fryer.fetch.client import HttpClient
from fryer.fetch.errors import FetchError
from fryer.fetch.policy import POLITE
from tests.fetch.local import Reply, Routes, at, mock_transport, sleeper

if TYPE_CHECKING:
    from collections.abc import Mapping
    from pathlib import Path

    from fryer.fetch.probed import Probed
    from fryer.store.fetch_record import Download

HOST = "api.example.org"
MIRROR = "mirror.example.org"
INDICATOR = "XX_SYN_0001"
INDICATOR_URL = f"https://{HOST}/api/{INDICATOR}"
ANSWER = f"{INDICATOR_URL}?$count=true"
NEWEST = f"{INDICATOR_URL}?$select=Date&$orderby=Date%20desc&$top=1"
ROBOTS = f"https://{HOST}/robots.txt"
CONTEXT = f"https://{HOST}/api/$metadata#{INDICATOR}"
# In Central European time, in summer and in winter; the second is the later
EARLIER = "2026-10-01T16:11:13.08+02:00"
LATER = "2026-12-15T16:47:58.097+01:00"
LATER_UTC = datetime(2026, 12, 15, 15, 47, 58, 97000, tzinfo=UTC)
SERVED_AS = "application/json; odata.metadata=minimal; odata.streaming=true"


def _source(*, params: Mapping[str, str | int] | None = None) -> Source:
    return Source(
        fetch="gho_odata",
        url=f"https://{HOST}/api/{{key}}",
        hosts=(HOST, MIRROR),
        terms="Synthetic test data",
        params=dict(params or {}),
    )


def _record(
    *, place: str, indicator: str = INDICATOR, dated: object = EARLIER
) -> dict[str, object]:
    return {
        "Id": 1,
        "IndicatorCode": indicator,
        "SpatialDim": place,
        "TimeDim": 2025,
        "NumericValue": 1.5,
        "Date": dated,
    }


def _answer(
    *, records: list[object], count: object = None, **others: object
) -> dict[str, object]:
    return {
        "@odata.context": CONTEXT,
        "@odata.count": len(records) if count is None else count,
        "value": records,
        **others,
    }


def _bytes(*, body: bytes) -> Reply:
    headers = {
        "content-type": f"{SERVED_AS}; charset=utf-8",
        "cache-control": "public, max-age=3600",
    }
    return Reply(status=200, headers=headers, body=body)


def _json(*, body: object) -> Reply:
    return _bytes(body=json.dumps(body, separators=(",", ":")).encode())


WHOLE = _json(
    body=_answer(
        records=[_record(place="QMA"), _record(place="QNB", dated=LATER)],
    )
)


def _fetch(*, routes: Routes, source: Source, into: Path) -> Download:
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return gho_odata.fetch(
            client=client,
            source=source,
            located=at(source=source, key=INDICATOR),
            into=into,
        )


def _probe(*, routes: Routes, source: Source) -> Probed:
    sleep = sleeper()
    with HttpClient(
        transport=mock_transport(routes=routes),
        policy=POLITE,
        clock=sleep.clock,
        sleep=sleep,
    ) as client:
        return gho_odata.probe(
            client=client, source=source, located=at(source=source, key=INDICATOR)
        )


def test_every_record_is_kept_as_served_on_one_line(tmp_path: Path) -> None:
    routes = Routes(replies={ANSWER: [WHOLE]})

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == WHOLE.body + b"\n"
    assert routes.places() == [ROBOTS, ANSWER]
    assert download.url == download.final_url == ANSWER
    # The newest time a record is dated, in UTC, as the API sends no headers
    # that say what changed
    assert download.etag is None
    assert download.last_modified == LATER_UTC
    # The answer's own file is gone once it is in the one kept
    assert list(tmp_path.iterdir()) == [download.path]


def test_an_api_moved_elsewhere_is_recorded_where_its_answer_came_from(
    tmp_path: Path,
) -> None:
    moved = ANSWER.replace(HOST, MIRROR)
    routes = Routes(
        replies={
            ANSWER: [Reply(status=301, headers={"location": moved})],
            moved: [WHOLE],
        }
    )

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.url == ANSWER
    assert download.final_url == moved


def test_an_answer_the_api_failed_to_send_is_asked_for_again(
    tmp_path: Path,
) -> None:
    # As the API answered every request for some days of an outage in 2026
    busy = Reply(status=500, headers={"content-type": "text/plain"}, body=b"")
    routes = Routes(replies={ANSWER: [busy, WHOLE]})

    download = _fetch(routes=routes, source=_source(), into=tmp_path)

    assert download.path.read_bytes() == WHOLE.body + b"\n"
    assert routes.places() == [ROBOTS, ANSWER, ANSWER]


def test_a_source_with_params_is_refused(tmp_path: Path) -> None:
    routes = Routes(replies={ANSWER: [WHOLE]})

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_source(params={"$top": 50}), into=tmp_path)

    assert "gho_odata reads no params" in str(raised.value)


def test_a_source_without_a_url_is_refused(tmp_path: Path) -> None:
    source = Source(fetch="gho_odata", hosts=(HOST,), terms="Synthetic test data")

    with pytest.raises(FetchError) as raised:
        _fetch(routes=Routes(replies={}), source=source, into=tmp_path)

    assert "gho_odata needs the source's url" in str(raised.value)


NOT_AN_ANSWER = "did not answer as the GHO's OData API does"


@pytest.mark.parametrize(
    ("reply", "refusal"),
    [
        pytest.param(_bytes(body=b"<html></html>"), NOT_AN_ANSWER, id="a page"),
        pytest.param(
            _bytes(body=WHOLE.body[:-20]), NOT_AN_ANSWER, id="cut off mid record"
        ),
        pytest.param(_json(body=[_record(place="QMA")]), NOT_AN_ANSWER, id="a list"),
        pytest.param(
            _json(body={"error": {"code": "", "message": "No such entity set"}}),
            NOT_AN_ANSWER,
            id="an error",
        ),
        pytest.param(
            _json(
                body={
                    key: value
                    for key, value in _answer(records=[_record(place="QMA")]).items()
                    if key != "@odata.count"
                }
            ),
            "@odata.count",
            id="not counted",
        ),
        pytest.param(
            _json(body=_answer(records=[_record(place="QMA")], count="1")),
            "@odata.count",
            id="a count as text",
        ),
        pytest.param(
            _json(
                body=_answer(
                    records=[_record(place="QMA")],
                    **{"@odata.nextLink": f"{ANSWER}&$skip=1"},
                )
            ),
            "@odata.nextLink",
            id="a link to the rest",
        ),
        pytest.param(
            _json(body=_answer(records=[_record(place="QMA")], count=2)),
            f"{ANSWER} answered with 1 records, where it counts 2",
            id="short of its count",
        ),
        pytest.param(
            _json(body=_answer(records=[])), f"{ANSWER} holds no records", id="none"
        ),
        pytest.param(
            _json(
                body=_answer(
                    records=[
                        _record(place="QMA"),
                        _record(place="QNB", indicator="XX_SYN_0002"),
                    ]
                )
            ),
            f"{ANSWER} holds 1 records not of the indicator {INDICATOR}",
            id="another indicator",
        ),
        pytest.param(
            _json(body=_answer(records=[_record(place="QMA"), 3])),
            f"{ANSWER} holds 1 records not of the indicator {INDICATOR}",
            id="a record that is not an object",
        ),
        pytest.param(
            _json(body=_answer(records=[_record(place="QMA", dated=None)])),
            f"{ANSWER} holds a record dated None, not a time with its offset",
            id="undated",
        ),
        pytest.param(
            _json(
                body=_answer(records=[_record(place="QMA", dated="2026-10-01T16:11")])
            ),
            "holds a record dated '2026-10-01T16:11', not a time with its offset",
            id="dated with no offset",
        ),
        pytest.param(
            _json(body=_answer(records=[_record(place="QMA", dated="1 Oct 2026")])),
            "holds a record dated '1 Oct 2026', not a time with its offset",
            id="dated otherwise",
        ),
        pytest.param(
            _json(
                body=_answer(
                    records=[_record(place="QMA", dated="0001-01-01T00:00:00+01:00")]
                )
            ),
            "holds a record dated '0001-01-01T00:00:00+01:00', out of the range",
            id="dated before the calendar begins in UTC",
        ),
        pytest.param(
            _bytes(body=WHOLE.body.replace(b",", b",\n", 1)),
            f"{ANSWER} answered with a page over more than one line",
            id="over two lines",
        ),
    ],
)
def test_what_is_not_every_record_once_is_never_kept(
    tmp_path: Path, reply: Reply, refusal: str
) -> None:
    routes = Routes(replies={ANSWER: [reply]})

    with pytest.raises(FetchError) as raised:
        _fetch(routes=routes, source=_source(), into=tmp_path)

    assert refusal in str(raised.value)
    assert list(tmp_path.iterdir()) == []


def test_an_answer_past_the_policys_largest_is_never_kept(tmp_path: Path) -> None:
    # The body is within the limit, but not with the line it is kept on
    largest = len(WHOLE.body)
    sleep = sleeper()
    with (
        HttpClient(
            transport=mock_transport(routes=Routes(replies={ANSWER: [WHOLE]})),
            policy=POLITE.model_copy(update={"largest": largest}),
            clock=sleep.clock,
            sleep=sleep,
        ) as client,
        pytest.raises(FetchError) as raised,
    ):
        gho_odata.fetch(
            client=client,
            source=_source(),
            located=at(source=_source(), key=INDICATOR),
            into=tmp_path,
        )

    assert f"{ANSWER} sent more than {largest} bytes" in str(raised.value)
    assert list(tmp_path.iterdir()) == []


def _newest(*, records: list[object]) -> Reply:
    return _json(body={"@odata.context": f"{CONTEXT}(Date)", "value": records})


def test_a_probe_asks_for_the_newest_date_alone_and_gives_it_in_utc() -> None:
    routes = Routes(replies={NEWEST: [_newest(records=[{"Date": LATER}])]})

    probed = _probe(routes=routes, source=_source())

    assert routes.places() == [ROBOTS, NEWEST]
    # Asked as the fetch records it, so a probe compares with the fetch's url
    assert probed.url == ANSWER
    assert probed.etag is None
    assert probed.last_modified == LATER_UTC
    # The one record's size is not the answer's, so there is none to compare
    assert probed.size is None


def test_a_probe_gives_what_a_fetch_of_the_same_records_keeps(tmp_path: Path) -> None:
    routes = Routes(
        replies={ANSWER: [WHOLE], NEWEST: [_newest(records=[{"Date": LATER}])]}
    )

    download = _fetch(routes=routes, source=_source(), into=tmp_path)
    probed = _probe(routes=routes, source=_source())

    assert probed.url == download.url
    assert probed.last_modified == download.last_modified


@pytest.mark.parametrize(
    ("records", "refusal"),
    [
        pytest.param([], "with the newest record's date alone", id="none"),
        pytest.param(
            [{"Date": LATER}, {"Date": EARLIER}],
            "with the newest record's date alone",
            id="two",
        ),
        pytest.param(
            [{"Date": LATER, "Id": 1}],
            "with the newest record's date alone",
            id="more than its date",
        ),
        pytest.param(
            [{"Date": "2026-12-15"}],
            "holds a record dated '2026-12-15', not a time with its offset",
            id="a day",
        ),
    ],
)
def test_a_probe_answered_with_other_than_one_date_is_refused(
    records: list[object], refusal: str
) -> None:
    routes = Routes(replies={NEWEST: [_newest(records=records)]})

    with pytest.raises(FetchError) as raised:
        _probe(routes=routes, source=_source())

    assert refusal in str(raised.value)


def test_a_probe_of_a_source_with_params_is_refused() -> None:
    with pytest.raises(FetchError) as raised:
        _probe(routes=Routes(replies={}), source=_source(params={"$top": 50}))

    assert "gho_odata reads no params" in str(raised.value)
