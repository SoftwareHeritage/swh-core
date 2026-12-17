# Copyright (C) 2026  The Software Heritage developers
# See the AUTHORS file at the top-level directory of this distribution
# License: GNU General Public License version 3, or any later version
# See top-level LICENSE file for more information.

from datetime import timedelta

import click
import pytest

from swh.core.cli.options import Duration

DURATION = Duration()


@pytest.mark.parametrize(
    ("input_value", "expected"),
    [
        ("1 days", timedelta(days=1)),
        ("253 d 1 m", timedelta(days=253, minutes=1)),
        ("253 days 1 hours 1 minutes", timedelta(days=253, hours=1, minutes=1)),
        ("253d1h1m", timedelta(days=253, hours=1, minutes=1)),
        (None, None),
    ],
)
def test_valid_parsing(input_value: str | None, expected: timedelta | None):
    assert DURATION.convert(input_value, None, None) == expected


@pytest.mark.parametrize(
    ("input_value"),
    [
        "a random string",
        "an invalid value",
        "1 year",
        "1d1y",
        {"test": 0xABAD1DEA},
        1,
        [1, 2],
        1.3,
    ],
)
def test_invalid_parsing(input_value: str | None):
    with pytest.raises(click.BadParameter):
        _ = DURATION.convert(input_value, None, None)
