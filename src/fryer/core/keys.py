from itertools import pairwise
from typing import TYPE_CHECKING

from fryer.core.declaration import (
    RAW_PREFIX,
    AssetName,
    Declaration,
    DiscoveredKeys,
    Key,
    KeyMapping,
    NewestKeys,
    RangeKeys,
    StaticKeys,
)
from fryer.core.frozen import FrozenModel
from fryer.core.period import Step, first_day, key_of, period_on

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import date

    from fryer.core.clock import Clock
    from fryer.core.graph import Graph

# The one key of an asset built from every key of its inputs, and of a source
# whose whole series is in the newest file it links to
ALL_KEY = "all"
# The steps a rollup to years can start from
ROLLS_UP = frozenset({Step.QUARTER, Step.MONTH, Step.DAY})


class KeysError(Exception):
    pass


class ExpectedKey(FrozenModel):
    key: Key
    # The input keys it is built from, oldest first, so the data id and the
    # planner need not map keys again
    reads: dict[AssetName, tuple[Key, ...]]


def expected_keys(
    *, graph: Graph, clock: Clock, discovered: Mapping[AssetName, frozenset[Key]]
) -> dict[AssetName, tuple[ExpectedKey, ...]]:
    # A Clock tells the time in UTC, so periods turn at midnight UTC
    today = clock.now().date()
    _refuse_unasked(declarations=graph.declarations, discovered=discovered)
    steps = _steps(declarations=graph.declarations, order=tuple(graph.inputs))
    listed: dict[str, tuple[ExpectedKey, ...]] = {}
    for asset in graph.inputs:
        name = asset.removeprefix(RAW_PREFIX)
        declaration = graph.declarations[name]
        if asset != name:
            keys = _declared(
                raw=asset,
                declaration=declaration,
                today=today,
                discovered=discovered,
            )
            listed[asset] = tuple(ExpectedKey(key=key, reads={}) for key in keys)
        elif declaration.source is not None:
            raw = f"{RAW_PREFIX}{name}"
            listed[asset] = tuple(
                ExpectedKey(key=read.key, reads={raw: (read.key,)})
                for read in listed[raw]
            )
        else:
            listed[asset] = _derived(
                reads=declaration.reads, steps=steps, listed=listed
            )
    return listed


def key_problems(
    *, declarations: Mapping[str, Declaration], order: tuple[str, ...]
) -> list[str]:
    steps = _steps(declarations=declarations, order=order)
    singles = _singles(declarations=declarations, order=order)
    problems: list[str] = []
    for asset in order:
        if asset not in declarations or declarations[asset].source is not None:
            continue
        reads = declarations[asset].reads
        problems += [
            f"{asset} rolls up {read} to years, but {read} is not keyed by"
            " quarter, month or day"
            for read, mapping in sorted(reads.items())
            if mapping == KeyMapping.ROLLUP and steps.get(read) not in ROLLS_UP
        ]
        known = [
            (read, f"{step} keys")
            for read, step in _read_steps(reads=reads, steps=steps)
        ]
        known += [
            (read, f"the one key {ALL_KEY}")
            for read, mapping in sorted(reads.items())
            if mapping == KeyMapping.SAME and read in singles
        ]
        clash = next(
            (pair for pair in pairwise(sorted(known)) if pair[0][1] != pair[1][1]), None
        )
        if clash is not None:
            (one, first), (other, second) = clash
            problems.append(
                f"{asset} gets {first} from {one} but {second} from {other},"
                " so no key is in both"
            )
    return problems


def _steps(
    *, declarations: Mapping[str, Declaration], order: tuple[str, ...]
) -> dict[str, Step]:
    # The step of every asset keyed by a range, traced downstream; the rest have none
    steps: dict[str, Step] = {}
    for asset in order:
        declaration = declarations[asset.removeprefix(RAW_PREFIX)]
        if declaration.source is not None:
            if isinstance(declaration.keys, RangeKeys):
                steps[asset] = declaration.keys.step
            continue
        known = _read_steps(reads=declaration.reads, steps=steps)
        if known:
            steps[asset] = known[0][1]
    return steps


def _singles(
    *, declarations: Mapping[str, Declaration], order: tuple[str, ...]
) -> set[str]:
    # The assets whose one key is all: built from all reads, or the same as one
    singles: set[str] = set()
    for asset in order:
        declaration = declarations[asset.removeprefix(RAW_PREFIX)]
        if declaration.source is None and any(
            mapping == KeyMapping.ALL
            or (mapping == KeyMapping.SAME and read in singles)
            for read, mapping in declaration.reads.items()
        ):
            singles.add(asset)
    return singles


def _read_steps(
    *, reads: Mapping[str, KeyMapping], steps: Mapping[str, Step]
) -> list[tuple[str, Step]]:
    return [
        (read, step)
        for read, mapping in sorted(reads.items())
        if (step := _read_step(read=read, mapping=mapping, steps=steps)) is not None
    ]


def _read_step(
    *, read: str, mapping: KeyMapping, steps: Mapping[str, Step]
) -> Step | None:
    match mapping:
        case KeyMapping.SAME:
            return steps.get(read)
        case KeyMapping.ROLLUP:
            return Step.YEAR
        case _:  # all and latest give no step
            return None


def _refuse_unasked(
    *,
    declarations: Mapping[str, Declaration],
    discovered: Mapping[str, frozenset[str]],
) -> None:
    unasked = [
        asset
        for asset in sorted(discovered)
        if not _discovers(asset=asset, declarations=declarations)
    ]
    if unasked:
        msg = (
            "discovered keys were given for assets that do not discover their"
            f" keys: {', '.join(unasked)}"
        )
        raise KeysError(msg)


def _discovers(*, asset: str, declarations: Mapping[str, Declaration]) -> bool:
    name = asset.removeprefix(RAW_PREFIX)
    return (
        asset != name
        and name in declarations
        and isinstance(declarations[name].keys, DiscoveredKeys)
    )


def _declared(
    *,
    raw: str,
    declaration: Declaration,
    today: date,
    discovered: Mapping[str, frozenset[str]],
) -> tuple[str, ...]:
    if declaration.source is not None and declaration.source.reads:
        msg = f"{raw} is a dependent fetch, whose keys are listed from step 15.3"
        raise KeysError(msg)
    keys = declaration.keys
    match keys:
        case RangeKeys():
            oldest = period_on(
                step=keys.step, day=first_day(step=keys.step, key=keys.start)
            )
            newest = period_on(step=keys.step, day=today) - keys.lag_steps
            return tuple(
                key_of(step=keys.step, period=period)
                for period in range(oldest, newest + 1)
            )
        case DiscoveredKeys():
            if raw not in discovered:
                msg = (
                    f"{raw} discovers its keys, but no discovered keys were given"
                    " for it"
                )
                raise KeysError(msg)
            return tuple(sorted(discovered[raw]))
        case StaticKeys():
            # Sorted as strings, so latest picks the newest only where the
            # values sort by date, as years do
            return tuple(sorted(keys.values))
        case NewestKeys():
            # Declared, not discovered, so expected whether or not its
            # listing could be read this run
            return (ALL_KEY,)
    # Collected keys, the only kind left for a source
    msg = f"{raw} collects its keys, which are listed from step 15.1"
    raise KeysError(msg)


def _derived(
    *,
    reads: Mapping[str, KeyMapping],
    steps: Mapping[str, Step],
    listed: Mapping[str, tuple[ExpectedKey, ...]],
) -> tuple[ExpectedKey, ...]:
    inputs = {read: [each.key for each in listed[read]] for read in sorted(reads)}
    # A key exists only where every input has something to read
    if not all(inputs.values()):
        return ()
    # The graph refuses a rollup of an input without a step, so steps holds it
    years = {
        read: {key: _year(step=steps[read], key=key) for key in keys}
        for read, keys in inputs.items()
        if reads[read] == KeyMapping.ROLLUP
    }
    candidates = [
        _candidates(mapping=reads[read], keys=keys, years=years.get(read, {}))
        for read, keys in inputs.items()
        if reads[read] != KeyMapping.LATEST
    ]
    return tuple(
        ExpectedKey(
            key=key,
            reads={
                read: _read_keys(
                    mapping=reads[read], keys=keys, years=years.get(read, {}), key=key
                )
                for read, keys in inputs.items()
            },
        )
        for key in sorted(set.intersection(*candidates))
    )


def _candidates(
    *, mapping: KeyMapping, keys: list[str], years: Mapping[str, str]
) -> set[str]:
    match mapping:
        case KeyMapping.SAME:
            return set(keys)
        case KeyMapping.ROLLUP:
            return set(years.values())
        case _:
            # all; latest gives no candidates and is left out before this
            return {ALL_KEY}


def _read_keys(
    *, mapping: KeyMapping, keys: list[str], years: Mapping[str, str], key: str
) -> tuple[str, ...]:
    match mapping:
        case KeyMapping.SAME:
            return (key,)
        case KeyMapping.ROLLUP:
            return tuple(each for each in keys if years[each] == key)
        case KeyMapping.ALL:
            return tuple(keys)
        case _:  # latest
            # The last in string order: the newest for a range, and for
            # discovered or static keys only where they sort by date
            return (keys[-1],)


def _year(*, step: Step, key: str) -> str:
    day = first_day(step=step, key=key)
    return key_of(step=Step.YEAR, period=period_on(step=Step.YEAR, day=day))
