import pytest

from fryer.fetch.errors import FetchError
from fryer.fetch.hosts import declared_host, origin_of, recorded, redirected

HOSTS = ("files.example.test", "mirror.example.test")


def test_a_declared_host_is_given_back() -> None:
    assert (
        declared_host(url="https://Files.Example.Test/a.csv", hosts=HOSTS)
        == "files.example.test"
    )


@pytest.mark.parametrize(
    ("url", "problem"),
    [
        ("https://elsewhere.example.test/a.csv", "which the source does not declare"),
        ("https://files.example.test.elsewhere.test/a.csv", "does not declare"),
        ("http:///a.csv", "is on None"),
        ("ftp://files.example.test/a.csv", "is not http or https"),
        ("files.example.test/a.csv", "is not http or https"),
        ("https://[files.example.test/a.csv", "is not a url"),
    ],
    ids=[
        "undeclared",
        "a declared name inside another",
        "no host",
        "ftp",
        "none",
        "malformed",
    ],
)
def test_anything_else_is_refused(url: str, problem: str) -> None:
    with pytest.raises(FetchError) as raised:
        declared_host(url=url, hosts=HOSTS)

    assert problem in str(raised.value)


@pytest.mark.parametrize(
    ("location", "target"),
    [
        ("https://mirror.example.test/b.csv", "https://mirror.example.test/b.csv"),
        ("/b.csv", "https://files.example.test/b.csv"),
        ("b.csv", "https://files.example.test/data/b.csv"),
    ],
    ids=["absolute", "from the root", "relative"],
)
def test_a_redirect_is_read_against_the_url(location: str, target: str) -> None:
    url = "https://files.example.test/data/a.csv"

    assert redirected(url=url, location=location) == target


def test_a_redirect_from_http_to_https_is_followed() -> None:
    assert (
        redirected(
            url="http://files.example.test/a", location="https://files.example.test/a"
        )
        == "https://files.example.test/a"
    )


def test_a_redirect_that_gives_up_https_is_refused() -> None:
    with pytest.raises(FetchError) as raised:
        redirected(
            url="https://files.example.test/a", location="http://files.example.test/a"
        )

    assert "which gives up https" in str(raised.value)


def test_an_origin_is_the_scheme_and_the_host_with_its_port() -> None:
    assert origin_of(url="http://127.0.0.1:8080/a/b.csv?x=1") == "http://127.0.0.1:8080"


def test_a_redirect_to_a_malformed_url_is_refused() -> None:
    with pytest.raises(FetchError) as raised:
        redirected(url="https://files.example.test/a", location="https://[bad/")

    assert "redirects to https://[bad/, which is not a url" in str(raised.value)


@pytest.mark.parametrize(
    ("url", "kept"),
    [
        (
            "https://files.example.test/a.csv?area=GB",
            "https://files.example.test/a.csv?area=GB",
        ),
        (
            "https://mirror.example.test/b.csv?area=GB",
            "https://mirror.example.test/b.csv?area=GB",
        ),
        (
            "https://mirror.example.test/b.csv?area=GB&sig=secret",
            "https://mirror.example.test/b.csv",
        ),
        ("https://mirror.example.test/b.csv#part", "https://mirror.example.test/b.csv"),
        ("https://mirror.example.test/b.csv?", "https://mirror.example.test/b.csv"),
        (
            "https://tok:secret@mirror.example.test:8443/b.csv?area=GB",
            "https://mirror.example.test:8443/b.csv?area=GB",
        ),
        (
            "https://tok@mirror.example.test/b.csv?sig=secret",
            "https://mirror.example.test/b.csv",
        ),
    ],
    ids=[
        "as asked",
        "moved with the query asked",
        "moved with a query added",
        "moved to a fragment",
        "moved to an empty query",
        "moved to a user and password with the query asked",
        "moved to a user with a query added",
    ],
)
def test_a_url_is_recorded_with_only_the_query_asked_for(url: str, kept: str) -> None:
    assert recorded(url=url, asked="https://files.example.test/a.csv?area=GB") == kept


def test_a_url_asked_for_without_a_query_is_recorded_as_asked() -> None:
    url = "https://files.example.test/a.csv"

    assert recorded(url=url, asked=url) == url
