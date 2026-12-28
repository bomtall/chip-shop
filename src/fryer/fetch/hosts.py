from urllib.parse import SplitResult, urljoin, urlsplit, urlunsplit

from fryer.fetch.errors import FetchError

HTTPS = "https"
SCHEMES = frozenset({"http", HTTPS})


def declared_host(*, url: str, hosts: tuple[str, ...]) -> str:
    # Checked before every request, so a redirect cannot lead anywhere a source
    # did not declare
    parts = _split(url=url)
    if parts.scheme not in SCHEMES:
        msg = f"{url} is not http or https"
        raise FetchError(msg)
    host = parts.hostname
    if host is None or host not in hosts:
        msg = f"{url} is on {host}, which the source does not declare"
        raise FetchError(msg)
    return host


def redirected(*, url: str, location: str) -> str:
    try:
        target = urljoin(url, location)
    except ValueError as error:
        msg = f"{url} redirects to {location}, which is not a url"
        raise FetchError(msg) from error
    # What https kept private would be sent in the clear after the redirect
    if _split(url=url).scheme == HTTPS and _split(url=target).scheme != HTTPS:
        msg = f"{url} redirects to {target}, which gives up https"
        raise FetchError(msg)
    return target


def recorded(*, url: str, asked: str) -> str:
    # A url as it may be stored and shown. A redirect to a link signed for a
    # while, as a storage account's, carries its credential in a query the
    # source never asked for, and the ledger is exported for anyone to read,
    # so a query is kept only where it is the one asked for. A user and
    # password before the host are a credential wherever they come from, so
    # they are never kept
    parts = _split(url=url)
    netloc = parts.netloc.rpartition("@")[2]
    as_asked = parts.query == _split(url=asked).query
    if as_asked and netloc == parts.netloc:
        return url
    query = parts.query if as_asked else ""
    return urlunsplit(parts._replace(netloc=netloc, query=query, fragment=""))


def origin_of(*, url: str) -> str:
    parts = _split(url=url)
    return f"{parts.scheme}://{parts.netloc}"


def _split(*, url: str) -> SplitResult:
    # A url a server sent can be malformed, and that is a refusal like any other
    try:
        return urlsplit(url)
    except ValueError as error:
        msg = f"{url} is not a url"
        raise FetchError(msg) from error
