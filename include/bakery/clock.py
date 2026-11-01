"""The bakery's clock: which day a morning run reports on."""

from datetime import datetime, timedelta

import pendulum

from include.bakery.config import TIMEZONE


def day_before(when: datetime) -> str:
    """The day before `when` on the bakery's clock (TIMEZONE), as 'YYYY-MM-DD'."""
    local = pendulum.instance(when).in_timezone(TIMEZONE)
    return (local.date() - timedelta(days=1)).isoformat()
