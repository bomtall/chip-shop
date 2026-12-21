import tomllib
from datetime import timedelta
from enum import StrEnum, auto
from typing import TYPE_CHECKING, Annotated, Literal, Self
from urllib.parse import urlsplit

from pydantic import AfterValidator, Field, ValidationError, model_validator

from fryer.core.frozen import FrozenModel
from fryer.core.period import Step, first_day

if TYPE_CHECKING:
    from pathlib import Path

    from pydantic_core import ErrorDetails

# A source makes a raw asset named raw.<name>, so raw is not free as a namespace
RAW_PREFIX = "raw."


def _is_word(text: str) -> bool:
    # Lower-case ASCII letters, digits and underscores, starting with a letter
    return (
        text.isascii() and text.isidentifier() and text[:1].isalpha() and text.islower()
    )


def _name(value: str) -> str:
    namespace, _, asset = value.partition(".")
    if not (_is_word(namespace) and _is_word(asset)):
        msg = (
            f"{value!r} is not a name: a namespace and an asset, lower-case and"
            " joined by one dot, such as land_registry.price_paid"
        )
        raise ValueError(msg)
    return value


def _readable(value: str) -> str:
    # A raw asset is read by its raw. name, as model weights or raw-only sources are
    _name(value.removeprefix(RAW_PREFIX))
    return value


def _identifier(value: str) -> str:
    if not _is_word(value):
        msg = (
            f"{value!r} is not a name: lower case letters, digits and underscores,"
            " starting with a letter"
        )
        raise ValueError(msg)
    return value


def _build(value: str) -> str:
    # The code hash follows only first-party code, so a build must live in fryer
    module, colon, function = value.partition(":")
    package, *modules = module.split(".")
    if not (
        colon
        and package == "fryer"
        and modules
        and all(map(_is_word, modules))
        and _is_word(function)
    ):
        msg = (
            f"{value!r} is not a build: a function in fryer, written module:function,"
            " such as fryer.derive.prices:by_lsoa"
        )
        raise ValueError(msg)
    return value


def _verify(value: str) -> str:
    count = value.removeprefix("keys:")
    sampled = value != count and count.isascii() and count.isdigit() and int(count) > 0
    if value not in {"full", "examples"} and not sampled:
        msg = f"{value!r} is not a proof level: full, examples, or keys:N"
        raise ValueError(msg)
    return value


Name = Annotated[str, AfterValidator(_name)]
AssetName = Annotated[str, AfterValidator(_readable)]
Identifier = Annotated[str, AfterValidator(_identifier)]
# One key of an asset, such as 2024; its format comes from the asset's keys
Key = Annotated[str, Field(min_length=1)]


class KeyMapping(StrEnum):
    SAME = auto()
    ROLLUP = auto()
    ALL = auto()
    LATEST = auto()


class DType(StrEnum):
    STR = auto()
    I64 = auto()
    F64 = auto()
    BOOL = auto()
    DATE = auto()
    DATETIME = auto()


# The dtypes whose text a time_format describes
TIME_DTYPES = frozenset({DType.DATE, DType.DATETIME})


class Window(StrEnum):
    DAY = auto()


class Access(StrEnum):
    OPEN = auto()


class SourceFormat(StrEnum):
    BYTES = auto()
    WEB_ARCHIVE = auto()
    MODEL = auto()


class AssetFormat(StrEnum):
    TABLE = auto()
    INDEX = auto()


class Column(FrozenModel):
    dtype: DType
    kind: Identifier | None = None
    # The column's header in the source file, when it is not the column's name
    source_name: str | None = Field(default=None, min_length=1)
    # How a date or datetime is written in the source, in strftime codes; ISO 8601
    # when not given
    time_format: str | None = Field(default=None, min_length=1)
    map: dict[str, str] | None = Field(default=None, min_length=1)
    # The significant digits a float is hashed to: a sum computed in parallel can
    # differ in its last bits, which is not a change of data. A double holds 17
    digits: int | None = Field(default=None, ge=1, le=17)

    @model_validator(mode="after")
    def _map_needs_str(self) -> Self:
        if self.map is not None and self.dtype != DType.STR:
            msg = f"map turns codes into labels, so dtype must be str, not {self.dtype}"
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _format_goes_with_times(self) -> Self:
        if self.time_format is not None and self.dtype not in TIME_DTYPES:
            msg = (
                "time_format says how a date or datetime is written, so dtype must be"
                f" date or datetime, not {self.dtype}"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _digits_go_with_floats(self) -> Self:
        if (self.digits is None) == (self.dtype == DType.F64):
            msg = (
                "an f64 column declares its digits, the significant digits it is"
                " hashed to, and no other column does"
            )
            raise ValueError(msg)
        return self


class RangeKeys(FrozenModel):
    kind: Literal["range"]
    step: Step
    start: Key
    # The newest key is this many steps before today's, for sources that publish late
    lag_steps: int = Field(default=0, ge=0)

    @model_validator(mode="after")
    def _start_fits_step(self) -> Self:
        try:
            first_day(step=self.step, key=self.start)
        except ValueError as error:
            msg = f"start {error}"
            raise ValueError(msg) from error
        return self


class DiscoveredKeys(FrozenModel):
    kind: Literal["discovered"]


class StaticKeys(FrozenModel):
    kind: Literal["static"]
    values: tuple[Key, ...] = Field(min_length=1)

    @model_validator(mode="after")
    def _unique(self) -> Self:
        if len(set(self.values)) != len(self.values):
            msg = "values lists a key more than once"
            raise ValueError(msg)
        return self


class CollectedKeys(FrozenModel):
    kind: Literal["collected"]
    # A key stays open, and is fetched into, until its window closes at midnight UTC
    window: Window


Keys = Annotated[
    RangeKeys | DiscoveredKeys | StaticKeys | CollectedKeys,
    Field(discriminator="kind"),
]


class Source(FrozenModel):
    fetch: Identifier
    url: str | None = None
    params: dict[str, str | int | float | bool] = Field(default_factory=dict)
    hosts: tuple[str, ...] = Field(min_length=1)
    terms: str = Field(min_length=1)
    obey_robots: bool = True
    format: SourceFormat = SourceFormat.BYTES
    interval: timedelta = timedelta(days=1)
    # A dependent fetch: an upstream table decides what is fetched, as a feed does
    reads: dict[AssetName, KeyMapping] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _url_on_declared_host(self) -> Self:
        if self.url is None:
            return self
        parts = urlsplit(self.url)
        if parts.scheme not in {"http", "https"}:
            msg = f"url must be http or https, not {parts.scheme or 'missing'}"
            raise ValueError(msg)
        if parts.hostname not in self.hosts:
            msg = f"url is on {parts.hostname}, which is not in hosts"
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _interval_positive(self) -> Self:
        if self.interval <= timedelta(0):
            msg = "interval must be longer than zero"
            raise ValueError(msg)
        return self


class Table(FrozenModel):
    primary_key: tuple[str, ...] = Field(min_length=1)
    # In the order of the source's columns, for a source file without a header row
    columns: dict[Identifier, Column] = Field(min_length=1)
    suites: tuple[Identifier, ...] = ()
    validators: tuple[Identifier, ...] = ()

    @model_validator(mode="after")
    def _primary_key_in_columns(self) -> Self:
        missing = [name for name in self.primary_key if name not in self.columns]
        if missing:
            msg = f"primary_key names {', '.join(missing)}, not in columns"
            raise ValueError(msg)
        if len(set(self.primary_key)) != len(self.primary_key):
            msg = "primary_key names a column more than once"
            raise ValueError(msg)
        return self

    def source_names(self) -> dict[str, str]:
        # Each column's name in the source file, by its own name, in column order
        return {
            name: column.source_name or name for name, column in self.columns.items()
        }

    @model_validator(mode="after")
    def _one_column_per_source_column(self) -> Self:
        read = list(self.source_names().values())
        repeated = sorted({name for name in read if read.count(name) > 1})
        if repeated:
            msg = f"more than one column is read from {', '.join(repeated)}"
            raise ValueError(msg)
        return self


class Declaration(FrozenModel):
    name: Name
    description: str = Field(min_length=1)
    licence: str = Field(min_length=1)
    attribution: str = Field(min_length=1)
    access: Access = Access.OPEN
    # Whether the console may show the data itself, which a source's terms can forbid
    display: bool = True
    verify: Annotated[str, AfterValidator(_verify)] = "full"
    source: Source | None = None
    keys: Keys | None = None
    reads: dict[AssetName, KeyMapping] = Field(default_factory=dict)
    build: Annotated[str, AfterValidator(_build)] | None = None
    format: AssetFormat = AssetFormat.TABLE
    table: Table | None = None

    @model_validator(mode="after")
    def _shape(self) -> Self:
        fetched = self.source is not None
        rules = (
            (
                self.name.startswith(RAW_PREFIX),
                (
                    "raw is not free as a namespace: it is kept for the raw assets"
                    " that sources make"
                ),
            ),
            (
                fetched == bool(self.reads),
                (
                    "give either [source], for a dataset built from what it fetches,"
                    " or [reads], for an asset built from others"
                ),
            ),
            (
                fetched == (self.keys is None),
                (
                    "[keys] goes with [source]; an asset built from others takes its"
                    " keys from [reads]"
                ),
            ),
            (
                bool(self.reads) and self.build is None,
                "an asset built from others needs a build function",
            ),
            (
                fetched and self.format == AssetFormat.INDEX,
                (
                    "an index is built from other assets, so it needs [reads], not"
                    " [source]"
                ),
            ),
            (
                self.format == AssetFormat.TABLE
                and bool(self.reads)
                and self.table is None,
                "a table built from others needs [table]",
            ),
            (
                fetched and self.table is None and self.build is not None,
                "build makes a table, so it needs [table]",
            ),
            (
                bool(self.reads)
                and all(read == KeyMapping.LATEST for read in self.reads.values()),
                (
                    "an asset built from others needs a same, rollup or all read to"
                    " give it keys; latest only joins the newest key of an input"
                ),
            ),
            (
                KeyMapping.ALL in self.reads.values()
                and bool(
                    {KeyMapping.SAME, KeyMapping.ROLLUP} & set(self.reads.values())
                ),
                "all makes one key, so it cannot be mixed with same or rollup reads",
            ),
        )
        problem = next((message for broken, message in rules if broken), None)
        if problem is not None:
            raise ValueError(problem)
        return self


class DeclarationError(Exception):
    pass


def load_declaration(*, path: Path) -> Declaration:
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        msg = f"{path}: not readable as UTF-8 text: {error}"
        raise DeclarationError(msg) from error
    try:
        data = tomllib.loads(text)
    except tomllib.TOMLDecodeError as error:
        msg = f"{path}: not valid TOML: {error}"
        raise DeclarationError(msg) from error
    try:
        declaration = Declaration.model_validate(data)
    except ValidationError as error:
        problems = "\n".join(f"  {_describe(error=e)}" for e in error.errors())
        msg = f"{path}:\n{problems}"
        raise DeclarationError(msg) from error
    if path.stem != declaration.name:
        msg = (
            f"{path}: a declaration file is named after its asset,"
            f" so this one must be {declaration.name}.toml"
        )
        raise DeclarationError(msg)
    return declaration


def _describe(*, error: ErrorDetails) -> str:
    where = ".".join(str(part) for part in error["loc"]) or "the file"
    return f"{where}: {error['msg'].removeprefix('Value error, ')}"
