from fryer.analysis.pin import pin_note
from fryer.core.ids import RunId

RUN = RunId("20261101T020000Z-0001")


def test_a_pinned_note_names_the_run_it_reads() -> None:
    note = pin_note(at=RUN)

    assert f"as of run `{RUN}`" in note
    assert "whatever has run since" in note


def test_an_unpinned_note_warns_a_later_run_may_change_it() -> None:
    note = pin_note(at=None)

    assert "pinned to no run" in note
    assert "a later run may change it" in note
