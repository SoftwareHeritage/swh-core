# Copyright (C) 2026  The Software Heritage developers
# See the AUTHORS file at the top-level directory of this distribution
# License: GNU General Public License version 3, or any later version
# See top-level LICENSE file for more information.

"""Module containing custom Parameters and option definitions for click."""

from datetime import timedelta
import re
from typing import Any

import click
from typing_extensions import override


# Stolen from pypi's click_pendulum 0.2.1 package:
# https://archive.softwareheritage.org/swh:1:cnt:8fbb4950836b9c622aa5dc8ca82f54e7601b1f30;origin=https://pypi.org/project/click-pendulum/;visit=swh:1:snp:9ff3b835b09011a44c27baec70e3e3f8cb9e114a;anchor=swh:1:rel:51dbe55356f79c1d87662fe77a40ee5c28074e67;path=/click_pendulum-0.2.1/click_pendulum/duration.py
# author: Dawson Reid (@ddaws), MIT License.
# Adapted to straight datetime.
class Duration(click.ParamType[timedelta | None]):
    """A Duration object.

    The pattern used for matching must include the following named groups:
    - weeks: Matches the number of weeks.
    - days: Matches the number of days.
    - hours: Matches the number of hours.
    - minutes: Matches the number of minutes.
    - seconds: Matches the number of seconds.

    Each group is optional, but the pattern must be structured to capture these
    groups if present.

    """

    name: str = "duration"

    DEFAULT_PATTERN: str = (
        r"(?:(?P<weeks>\d+)\s*w(?:eeks?)?)?\s*"
        r"(?:(?P<days>\d+)\s*d(?:ays?)?)?\s*"
        r"(?:(?P<hours>\d+)\s*h(?:ours?)?)?\s*"
        r"(?:(?P<minutes>\d+)\s*m(?:inutes?)?)?\s*"
        r"(?:(?P<seconds>\d+)\s*s(?:econds?)?)?"
    )

    _pattern: re.Pattern[str]

    def __init__(self, pattern: str = DEFAULT_PATTERN):
        self._pattern = re.compile(pattern)

    @override
    def convert(
        self,
        value: Any,  # pyright: ignore[reportAny, reportExplicitAny]
        param: click.Parameter | None,
        ctx: click.Context | None,
    ) -> timedelta | None:
        """Converts the input value to a timedelta.

        The value type must be Any as it can receive any input type.
        It must support receiving the type that it outputs.
        If it is any other type than None, timedelta or str, we fail.
        """
        if value is None:
            return value

        if isinstance(value, timedelta):
            return value

        try:
            if not isinstance(value, str):
                raise ValueError("Invalid input type for value.")

            match = self._pattern.fullmatch(value.strip())
            if not match or not match.group(0).strip():
                raise ValueError("Invalid duration format: no matches found")

            duration_kwargs = {
                "weeks": int(match.group("weeks") or 0),
                "days": int(match.group("days") or 0),
                "hours": int(match.group("hours") or 0),
                "minutes": int(match.group("minutes") or 0),
                "seconds": int(match.group("seconds") or 0),
            }
            return timedelta(**duration_kwargs)
        except ValueError as ex:
            self.fail(
                f'Could not parse duration string "{value}" ({ex})',
                param,
                ctx,
            )
