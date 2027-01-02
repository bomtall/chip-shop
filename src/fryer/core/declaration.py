from datetime import timedelta
from enum import StrEnum, auto
from typing import Annotated, Literal, Self
from urllib.parse import parse_qs, urlsplit

from pydantic import AfterValidator, Field, model_validator

from fryer.core.frozen import FrozenModel
from fryer.core.ordered import refuse_unordered
from fryer.core.period import Step, first_day

# A source makes a raw asset named raw.<name>, so raw is not free as a namespace
RAW_PREFIX = "raw."
# Where a key goes in a source's url, as in pp-{key}.csv
KEY_FIELD = "{key}"
# Where an item's id goes in the url of an ArcGIS item's file
ITEM_FIELD = "{item}"
# Where WordPress's REST API is asked how many pages to answer with. A listing
# of pages asks for the most it gives itself, from the first page, so its url
# names none of the fields that page an answer
PER_PAGE_FIELD = "per_page"
PAGING_FIELDS = frozenset({PER_PAGE_FIELD, "page", "offset"})


def _is_word(*, text: str) -> bool:
    # Lower-case ASCII letters, digits and underscores, starting with a letter
    return (
        text.isascii() and text.isidentifier() and text[:1].isalpha() and text.islower()
    )


def _name(value: str) -> str:
    namespace, _, asset = value.partition(".")
    if not (_is_word(text=namespace) and _is_word(text=asset)):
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
    if not _is_word(text=value):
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
        and all(_is_word(text=each) for each in modules)
        and _is_word(text=function)
    ):
        msg = (
            f"{value!r} is not a build: a function in fryer, written module:function,"
            " such as fryer.derive.prices:by_lsoa"
        )
        raise ValueError(msg)
    return value


class ProofKind(StrEnum):
    # How much of an asset is rebuilt to prove a change of its logic changes
    # nothing: every key, some keys, or none, trusting its examples
    FULL = auto()
    KEYS = auto()
    EXAMPLES = auto()


class ProofLevel(FrozenModel):
    kind: ProofKind
    # How many keys a keys:N level rebuilds; None for the others
    keys: int | None

    def named(self) -> str:
        # As a declaration writes it
        return self.kind if self.keys is None else f"{self.kind}:{self.keys}"


def proof_level(*, verify: str) -> ProofLevel:
    count = verify.removeprefix(f"{ProofKind.KEYS}:")
    if verify != count and count.isascii() and count.isdigit() and int(count) > 0:
        return ProofLevel(kind=ProofKind.KEYS, keys=int(count))
    if verify in {ProofKind.FULL, ProofKind.EXAMPLES}:
        return ProofLevel(kind=ProofKind(verify), keys=None)
    msg = f"{verify!r} is not a proof level: full, examples, or keys:N"
    raise ValueError(msg)


def _verify(value: str) -> str:
    proof_level(verify=value)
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
    # A shape, as WKB in longitude and latitude on WGS 84, read from a feature's
    # geometry rather than from text
    GEOMETRY = auto()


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
    # Other headers the source gives it, as a release that renames it does, so
    # one declaration reads every release: a file is read by whichever of its
    # names its header has. A file read by position is read by its source_name
    also_named: tuple[Annotated[str, Field(min_length=1)], ...] = ()
    # How a date or datetime is written in the source, in strftime codes; ISO 8601
    # when not given
    time_format: str | None = Field(default=None, min_length=1)
    # How the files of some keys write it otherwise, by key, as a source that
    # republished a period with its dates written another way has
    time_format_in: dict[Key, Annotated[str, Field(min_length=1)]] = Field(
        default_factory=dict
    )
    map: dict[str, str] | None = Field(default=None, min_length=1)
    # The text the source writes for a value it does not have, such as -1, read
    # as null before the column is cast or mapped
    nulls: tuple[Annotated[str, Field(min_length=1)], ...] = ()
    # The first and the last key whose file has the column, as a release that
    # adds or drops one has: a key outside them must not have it, and the
    # column is null there, so every key's table has one schema. A key of a
    # step starts with its year, so keys compare as text. Either end open when
    # not given
    first_key: Key | None = None
    last_key: Key | None = None
    # Keys between them whose files lack the column all the same, as a source
    # that republishes a period in the layout of the day has, whose keys sort
    # by period and not by when each file was written: such a key must not
    # have it either, and the column is null there
    absent_from: tuple[Key, ...] = ()
    # The significant digits a float is hashed to: a sum computed in parallel can
    # differ in its last bits, which is not a change of data. A double holds 17
    digits: int | None = Field(default=None, ge=1, le=17)
    # The lowest and highest a statistic may be, by the name of its validator,
    # such as median; thresholds, so left out of the config hash
    bounds: dict[Identifier, tuple[float, float]] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _bounds_ordered(self) -> Self:
        for statistic, (low, high) in self.bounds.items():
            try:
                refuse_unordered(low=low, high=high)
            except ValueError as error:
                msg = f"bounds of {statistic}: {error}"
                raise ValueError(msg) from error
        return self

    @model_validator(mode="after")
    def _keys_ordered(self) -> Self:
        if (
            self.first_key is not None
            and self.last_key is not None
            and self.last_key < self.first_key
        ):
            msg = f"last_key {self.last_key} is before first_key {self.first_key}"
            raise ValueError(msg)
        return self

    def ranged(self) -> bool:
        # Whether some keys' files may not have the column
        return (
            self.first_key is not None
            or self.last_key is not None
            or bool(self.absent_from)
        )

    def held_in(self, *, key: Key) -> bool:
        # Whether the key's file has the column
        return (
            (self.first_key is None or self.first_key <= key)
            and (self.last_key is None or key <= self.last_key)
            and key not in self.absent_from
        )

    @model_validator(mode="after")
    def _absent_once(self) -> Self:
        if len(set(self.absent_from)) != len(self.absent_from):
            msg = "absent_from lists a key more than once"
            raise ValueError(msg)
        return self

    def time_format_of(self, *, key: Key) -> str | None:
        # How the key's file writes the column, where the declaration says
        return self.time_format_in.get(key, self.time_format)

    @model_validator(mode="after")
    def _nulls_apart(self) -> Self:
        if len(set(self.nulls)) != len(self.nulls):
            msg = "nulls lists a text more than once"
            raise ValueError(msg)
        coded = sorted(set(self.nulls) & set(self.map or {}))
        if coded:
            msg = f"{', '.join(coded)} cannot be both null and a code that map labels"
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _map_needs_str(self) -> Self:
        if self.map is not None and self.dtype != DType.STR:
            msg = f"map turns codes into labels, so dtype must be str, not {self.dtype}"
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _format_goes_with_times(self) -> Self:
        given = self.time_format is not None or bool(self.time_format_in)
        if given and self.dtype not in TIME_DTYPES:
            field = "time_format" if self.time_format is not None else "time_format_in"
            msg = (
                f"{field} says how a date or datetime is written, so dtype must be"
                f" date or datetime, not {self.dtype}"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _shape_has_no_source_name(self) -> Self:
        if self.dtype == DType.GEOMETRY and (
            self.source_name is not None or self.also_named
        ):
            msg = (
                "a geometry column is read from each feature's shape, not from a"
                " named field, so it has no source_name or also_named"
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
        _fits_step(field="start", step=self.step, key=self.start)
        return self


class LinkListing(FrozenModel):
    # A page that links to every key the source offers, at the source's url with
    # the key in it, so a new release is found as a new link
    kind: Literal["links"]
    url: str
    # The type the page is served as, so an error page is not read as one
    media_type: str = Field(min_length=1)


class ItemListing(FrozenModel):
    # ArcGIS Online's search results, as JSON, each item a file named by the
    # release it holds, so a new release is found as a new item. An item's
    # file is at a url of its id, which no key gives, so each key's url is the
    # one its item was listed with
    kind: Literal["arcgis_items"]
    url: str
    media_type: str = Field(min_length=1)
    # How an item's file is named, in strftime codes, such as ONSPD_%b_%Y.zip,
    # so an item named otherwise, such as a user guide, is passed over
    names: tuple[Annotated[str, Field(min_length=1)], ...] = Field(min_length=1)
    # Where an item's file is, with {item} for its id
    file_url: str
    # The oldest key offered, as a source may lay out its older releases
    # otherwise than its table reads them
    start: Key


def _unpaged(url: str) -> str:
    # Asked for a later page, or for fewer to a page, WordPress answers with
    # fewer than the most it gives and leaves pages out, which would read as
    # every page
    query = parse_qs(urlsplit(url).query, keep_blank_values=True)
    paged = sorted(PAGING_FIELDS.intersection(query))
    if paged:
        msg = (
            f"the url pages its answer with {', '.join(paged)}, which a listing of"
            " pages leaves out, as it asks for every page at once itself"
        )
        raise ValueError(msg)
    return url


class PageListing(FrozenModel):
    # A WordPress site's pages, as its REST API answers for them in JSON, each
    # with the html of its content, which links to the files: a link is a
    # key's file when its text names the key's period, so a new release is
    # found as a new link, on a page listed already or on a new one. A file's
    # url names no key, so each key's url is the one its link gives
    kind: Literal["wordpress_pages"]
    url: Annotated[str, AfterValidator(_unpaged)]
    media_type: str = Field(min_length=1)
    # How a file's link starts, in strftime codes, such as Monthly A&E %B %Y;
    # what follows, such as the file's type and size, is passed over
    names: tuple[Annotated[str, Field(min_length=1)], ...] = Field(min_length=1)
    # How a file's url ends, such as .csv, so a spreadsheet of the same period
    # is passed over, or the ends it may have, parted by a semicolon, as
    # .xlsx; .xls, where some keys' files are in another format, as
    # fryer.core.link_suffixes reads it
    suffix: str = Field(min_length=1)
    # The oldest key offered, as a source may lay out its older releases
    # otherwise than its table reads them. Every key from it to the newest
    # must be listed, so a file named otherwise fails the listing
    start: Key


Listing = Annotated[
    LinkListing | ItemListing | PageListing, Field(discriminator="kind")
]
# The listings that give each key its file's url, as no key gives its place,
# each read from the oldest release it offers, its start
LOCATING = (ItemListing, PageListing)


class DiscoveredKeys(FrozenModel):
    kind: Literal["discovered"]
    # How a key is written, so text that is not one, such as last-5-years, is
    # passed over. A key names a release, which need not hold that period alone
    step: Step
    listing: Listing

    @model_validator(mode="after")
    def _start_fits_step(self) -> Self:
        if isinstance(self.listing, LOCATING):
            _fits_step(field="listing.start", step=self.step, key=self.listing.start)
        return self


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


class NewestListing(FrozenModel):
    # A WordPress site's pages, read as a listing of pages reads them, for a
    # series published whole, each release uploaded under a new name and
    # linked in place of the last, or beside it: the series' file is the
    # newest link whose text starts with what one of its names reads, so a new
    # upload is found as a new link. The file's url names no key, so the key's
    # url is the one its link gives
    kind: Literal["wordpress_newest"]
    url: Annotated[str, AfterValidator(_unpaged)]
    media_type: str = Field(min_length=1)
    # How the file's link starts, in strftime codes where it names a period,
    # such as Flu vaccinations %d %B %Y, so the link of the latest period is
    # the newest; a name of no period, such as Provider data, reads every link
    # alike, so only one may start so. What follows, such as the file's type
    # and size, is passed over
    names: tuple[Annotated[str, Field(min_length=1)], ...] = Field(min_length=1)
    # How the file's url ends, such as .csv, so a spreadsheet of the same
    # series is passed over, or the ends it may have, as for a listing of pages
    suffix: str = Field(min_length=1)


class NewestKeys(FrozenModel):
    # One key, all, holding a whole series, whose file is the newest its
    # listing finds. A revision is a new upload, found at its new url, which a
    # probe sees moved, so the key is fetched again: the older file is not kept
    # apart from the key, only in its history, as each version it held
    kind: Literal["newest"]
    listing: NewestListing


# The listings of a WordPress site's pages, each asked for every page at once
WordPressListing = PageListing | NewestListing
# The keys whose source's listing is asked after each run
ListedKeys = DiscoveredKeys | NewestKeys


Keys = Annotated[
    RangeKeys | DiscoveredKeys | StaticKeys | CollectedKeys | NewestKeys,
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
    # The share of what readers see now a download may be smaller by. Half by
    # default: a cut-off download or a stub, not a revision, which moves a file
    # by far less. A threshold, so left out of the config hash
    max_shrink: float = Field(default=0.5, gt=0, lt=1)

    @model_validator(mode="after")
    def _url_on_declared_host(self) -> Self:
        if self.url is not None:
            _refuse_off_hosts(field="url", url=self.url, hosts=self.hosts)
        return self

    @model_validator(mode="after")
    def _interval_positive(self) -> Self:
        if self.interval <= timedelta(0):
            msg = "interval must be longer than zero"
            raise ValueError(msg)
        return self


class DeclaredValidator(FrozenModel):
    # A validator attached by name with its parameters, as one that takes
    # parameters, such as a reconciliation with the inputs, must be. Checked
    # against the validator's own class as the declaration loads
    name: Identifier
    params: dict[Identifier, str | int | float | bool | tuple[str, ...]]


# The column the config-driven build adds to a table whose source repeats
# keys, after those declared: each row's place among its key's rows, 1, 2 and
# on in the order the source gives them
REPEAT = "repeat"


class Table(FrozenModel):
    primary_key: tuple[str, ...] = Field(min_length=1)
    # Whether the source file's first row names its columns, which are then
    # read by name; without one they are read by position
    header_row: bool = False
    # Whether the source quotes every field it leaves empty, as one that writes
    # a marker where it has no value does: an empty field not quoted, or a short
    # row, then went missing, and fails the build. Otherwise an empty field is
    # null, quoted or not. A file without a header row is always read so
    quotes_empty_fields: bool = False
    # Whether the source gives a key on more than one row, with no column to
    # tell the rows apart, as a pivot table's source may. Every row is kept
    # and counted, a whole copy of another too, as the publisher's own totals
    # count them, and its repeat joins the key. The rows are numbered in the
    # source's order, so a source that reorders them renumbers them
    repeats_keys: bool = False
    # In the order of the source's columns, for a source file without a header row
    columns: dict[Identifier, Column] = Field(min_length=1)
    suites: tuple[Identifier, ...] = ()
    validators: tuple[DeclaredValidator, ...] = ()

    def built_key(self) -> tuple[str, ...]:
        # The columns that tell the built table's rows apart
        return (*self.primary_key, REPEAT) if self.repeats_keys else self.primary_key

    def built_columns(self) -> dict[str, Column]:
        # Every column of the built table, by name: those declared, in their
        # order, then those the build adds
        if not self.repeats_keys:
            return dict(self.columns)
        return {**self.columns, REPEAT: Column(dtype=DType.I64)}

    @model_validator(mode="after")
    def _added_column_free(self) -> Self:
        if self.repeats_keys and REPEAT in self.columns:
            msg = (
                f"repeats_keys adds the column {REPEAT}, so the table cannot"
                " declare one of that name"
            )
            raise ValueError(msg)
        return self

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

    def source_names_in(self, *, key: Key) -> dict[str, str]:
        # The columns the key's file has, as source_names gives them
        return {
            name: source
            for name, source in self.source_names().items()
            if self.columns[name].held_in(key=key)
        }

    def ranged(self) -> list[str]:
        # The columns some keys' files may not have, by name, in column order
        return [name for name, column in self.columns.items() if column.ranged()]

    @model_validator(mode="after")
    def _ranged_may_be_null(self) -> Self:
        # A key is never null, and a feature always has a shape
        never = [
            name
            for name in self.ranged()
            if name in self.primary_key or self.columns[name].dtype == DType.GEOMETRY
        ]
        if never:
            msg = (
                "a column absent from some keys is null there, and a primary key"
                f" or a shape is never null, so {', '.join(never)} cannot have a"
                " first_key, last_key or absent_from"
            )
            raise ValueError(msg)
        return self

    def shapes(self) -> list[str]:
        # The geometry columns, by name, in column order
        return [
            name
            for name, column in self.columns.items()
            if column.dtype == DType.GEOMETRY
        ]

    @model_validator(mode="after")
    def _one_shape(self) -> Self:
        # A feature has one shape, so a table has one column to read it into
        shapes = self.shapes()
        if len(shapes) > 1:
            msg = f"a table holds one geometry column at most, not {', '.join(shapes)}"
            raise ValueError(msg)
        return self

    def read_names(self) -> dict[str, tuple[str, ...]]:
        # Every header each column may have in the source, its source name first
        return {
            name: (source, *self.columns[name].also_named)
            for name, source in self.source_names().items()
        }

    @model_validator(mode="after")
    def _one_column_per_source_column(self) -> Self:
        read = [each for names in self.read_names().values() for each in names]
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

    def proof(self) -> ProofLevel:
        return proof_level(verify=self.verify)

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

    @model_validator(mode="after")
    def _ranges_fit_keys(self) -> Self:
        keyed = (
            {}
            if self.table is None
            else {
                name: column
                for name, column in self.table.columns.items()
                if column.ranged() or column.time_format_in
            }
        )
        if keyed and self.build is not None:
            msg = (
                "first_key, last_key, absent_from and time_format_in are read by"
                " the config-driven build, so a table with a build of its own gives"
                f" none of them: {', '.join(keyed)}"
            )
            raise ValueError(msg)
        # A key named in absent_from or time_format_in is matched as it is
        # written, so only an end, which keys are compared with as text, needs
        # keys of a step
        ended = {
            name: column
            for name, column in keyed.items()
            if column.first_key is not None or column.last_key is not None
        }
        if not ended:
            return self
        match self.keys:
            case RangeKeys() | DiscoveredKeys():
                for name, column in ended.items():
                    _ends_fit_step(name=name, column=column, step=self.keys.step)
            case _:
                msg = (
                    "first_key and last_key are compared with each key, so the keys"
                    " need a step: range or discovered"
                )
                raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _repeats_built_from_config(self) -> Self:
        repeats = self.table is not None and self.table.repeats_keys
        if repeats and self.build is not None:
            msg = (
                "repeats_keys is read by the config-driven build, so a table with"
                " a build of its own does not set it"
            )
            raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _listed_where_fetched(self) -> Self:
        if self.source is None or not isinstance(self.keys, ListedKeys):
            return self
        listing = self.keys.listing
        _refuse_off_hosts(
            field="keys.listing.url", url=listing.url, hosts=self.source.hosts
        )
        if isinstance(listing, ItemListing):
            _items_located(listing=listing, source=self.source)
            return self
        if isinstance(listing, WordPressListing):
            _refuse_second_place(source=self.source, listing="pages", place="link")
            return self
        url = self.source.url or ""
        if url.count(KEY_FIELD) != 1 or url.endswith(KEY_FIELD):
            msg = (
                "a listing of links finds each key in the source's url, so the url"
                f" needs {KEY_FIELD} in it once, with text after it where a key ends"
            )
            raise ValueError(msg)
        return self


def _ends_fit_step(*, name: str, column: Column, step: Step) -> None:
    for field, key in (("first_key", column.first_key), ("last_key", column.last_key)):
        if key is not None:
            _fits_step(field=f"table.columns.{name}.{field}", step=step, key=key)


def _fits_step(*, field: str, step: Step, key: Key) -> None:
    try:
        first_day(step=step, key=key)
    except ValueError as error:
        msg = f"{field} {error}"
        raise ValueError(msg) from error


def _refuse_off_hosts(*, field: str, url: str, hosts: tuple[str, ...]) -> None:
    parts = urlsplit(url)
    if parts.scheme not in {"http", "https"}:
        msg = f"{field} must be http or https, not {parts.scheme or 'missing'}"
        raise ValueError(msg)
    if parts.hostname not in hosts:
        msg = f"{field} is on {parts.hostname}, which is not in source.hosts"
        raise ValueError(msg)


def _refuse_second_place(*, source: Source, listing: str, place: str) -> None:
    # Each key's file is where its listing says, so a url of the source's own
    # would name a second place for it
    if source.url is not None:
        msg = (
            f"a listing of {listing} gives each key its {place}'s url, so the source"
            " declares no url"
        )
        raise ValueError(msg)


def _items_located(*, listing: ItemListing, source: Source) -> None:
    _refuse_second_place(source=source, listing="items", place="item")
    _refuse_off_hosts(
        field="keys.listing.file_url", url=listing.file_url, hosts=source.hosts
    )
    if listing.file_url.count(ITEM_FIELD) != 1:
        msg = f"keys.listing.file_url needs {ITEM_FIELD} in it once, for an item's id"
        raise ValueError(msg)
