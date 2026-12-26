from __future__ import annotations

from datetime import date, datetime, timedelta, timezone, tzinfo
from typing import Any

try:
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
except ImportError:  # pragma: no cover
    ZoneInfo = None  # type: ignore[assignment]
    ZoneInfoNotFoundError = Exception  # type: ignore[assignment,misc]

# 2026-2027 NYSE full-day holidays (zero-network static table)
NYSE_HOLIDAYS: dict[date, str] = {
    # 2026
    date(2026, 1, 1): "New Year's Day",
    date(2026, 1, 19): "Martin Luther King, Jr. Day",
    date(2026, 2, 16): "Washington's Birthday",
    date(2026, 4, 3): "Good Friday",
    date(2026, 5, 25): "Memorial Day",
    date(2026, 6, 19): "Juneteenth National Independence Day",
    date(2026, 7, 3): "Independence Day (Observed)",
    date(2026, 9, 7): "Labor Day",
    date(2026, 11, 26): "Thanksgiving Day",
    date(2026, 12, 25): "Christmas Day",
    # 2027
    date(2027, 1, 1): "New Year's Day",
    date(2027, 1, 18): "Martin Luther King, Jr. Day",
    date(2027, 2, 15): "Washington's Birthday",
    date(2027, 3, 26): "Good Friday",
    date(2027, 5, 31): "Memorial Day",
    date(2027, 6, 18): "Juneteenth National Independence Day (Observed)",
    date(2027, 7, 5): "Independence Day (Observed)",
    date(2027, 9, 6): "Labor Day",
    date(2027, 11, 25): "Thanksgiving Day",
    date(2027, 12, 24): "Christmas Day (Observed)",
}

# 2026-2027 NYSE early-close (13:00 ET) sessions
NYSE_EARLY_CLOSE_DAYS: dict[date, str] = {
    date(2026, 11, 27): "Day After Thanksgiving (13:00 ET Early Close)",
    date(2026, 12, 24): "Christmas Eve (13:00 ET Early Close)",
    date(2027, 11, 26): "Day After Thanksgiving (13:00 ET Early Close)",
}


def _nth_weekday_of_month(year: int, month: int, weekday: int, nth: int) -> date:
    """Return the nth occurrence (1-indexed) of weekday (Mon=0..Sun=6) in year/month."""
    first = date(year, month, 1)
    offset = (weekday - first.weekday()) % 7
    return first + timedelta(days=offset + (nth - 1) * 7)


def _is_us_eastern_dst_utc(dt_utc: datetime) -> bool:
    """US Eastern DST rule (since 2007): 2nd Sun Mar 02:00 EST (07:00 UTC) -> 1st Sun Nov 02:00 EDT (06:00 UTC)."""
    y = dt_utc.year
    dst_start_date = _nth_weekday_of_month(y, 3, 6, 2)  # 2nd Sunday in March
    dst_end_date = _nth_weekday_of_month(y, 11, 6, 1)  # 1st Sunday in November
    dst_start_utc = datetime(y, 3, dst_start_date.day, 7, 0, tzinfo=timezone.utc)
    dst_end_utc = datetime(y, 11, dst_end_date.day, 6, 0, tzinfo=timezone.utc)
    return dst_start_utc <= dt_utc < dst_end_utc


class _FallbackUSEasternTZ(tzinfo):
    """Pure-stdlib US Eastern timezone fallback when system tzdata is absent on Windows."""

    def utcoffset(self, dt: datetime | None) -> timedelta:
        if dt is None:
            return timedelta(hours=-5)
        return timedelta(hours=-4 if self._is_dst_local(dt) else -5)

    def dst(self, dt: datetime | None) -> timedelta:
        if dt is None:
            return timedelta(0)
        return timedelta(hours=1 if self._is_dst_local(dt) else 0)

    def tzname(self, dt: datetime | None) -> str:
        if dt is None:
            return "EST"
        return "EDT" if self._is_dst_local(dt) else "EST"

    def fromutc(self, dt: datetime) -> datetime:
        if dt.tzinfo is not self:
            raise ValueError("fromutc: dt.tzinfo is not self")
        dt_utc = dt.replace(tzinfo=timezone.utc)
        is_dst = _is_us_eastern_dst_utc(dt_utc)
        offset = timedelta(hours=-4 if is_dst else -5)
        local_dt = (dt_utc + offset).replace(tzinfo=self)
        if not is_dst:
            end_d = _nth_weekday_of_month(local_dt.year, 11, 6, 1)
            if local_dt.date() == end_d and local_dt.hour == 1:
                local_dt = local_dt.replace(fold=1)
        return local_dt

    @staticmethod
    def _is_dst_local(dt: datetime) -> bool:
        y = dt.year
        start_d = _nth_weekday_of_month(y, 3, 6, 2)
        end_d = _nth_weekday_of_month(y, 11, 6, 1)
        start_local = datetime(y, 3, start_d.day, 2, 0)
        end_local = datetime(y, 11, end_d.day, 2, 0)
        ambiguous_start = end_local - timedelta(hours=1)
        naive = dt.replace(tzinfo=None)
        if ambiguous_start <= naive < end_local:
            return dt.fold == 0
        return start_local <= naive < end_local


_FALLBACK_NY_TZ = _FallbackUSEasternTZ()


def get_ny_timezone(*, force_fallback: bool = False) -> tzinfo:
    """Return America/New_York tzinfo, falling back cleanly to manual US DST when tzdata is missing."""
    if not force_fallback and ZoneInfo is not None:
        try:
            return ZoneInfo("America/New_York")
        except (ZoneInfoNotFoundError, KeyError, OSError):
            pass
    return _FALLBACK_NY_TZ


def to_ny_datetime(now_utc: datetime | None = None, *, force_fallback: bool = False) -> datetime:
    """Convert a UTC/aware/naive datetime into US Eastern local time."""
    if now_utc is None:
        dt_utc = datetime.now(timezone.utc)
    elif now_utc.tzinfo is None:
        dt_utc = now_utc.replace(tzinfo=timezone.utc)
    else:
        dt_utc = now_utc.astimezone(timezone.utc)
    return dt_utc.astimezone(get_ny_timezone(force_fallback=force_fallback))


def get_us_equity_session(
    now_utc: datetime | None = None,
    *,
    force_fallback_tz: bool = False,
) -> dict[str, Any]:
    """Return US equity (NYSE) session state for autonomous risk gating & pulse display.

    Status enum:
      - US_OPEN
      - US_PREMARKET
      - US_EARLY_CLOSE_THIN
      - US_CLOSED_WEEKEND
      - US_CLOSED_HOLIDAY
      - US_AFTERHOURS
    """
    ny_dt = to_ny_datetime(now_utc, force_fallback=force_fallback_tz)
    ny_date = ny_dt.date()
    ny_time_str = ny_dt.strftime("%Y-%m-%d %H:%M:%S %Z").strip()
    hhmm = ny_dt.hour * 60 + ny_dt.minute

    if ny_dt.weekday() >= 5:
        day_name = "Saturday" if ny_dt.weekday() == 5 else "Sunday"
        return {
            "status": "US_CLOSED_WEEKEND",
            "is_tradable_autonomous": False,
            "is_closed": True,
            "is_early_close": False,
            "reason": f"NYSE weekend closed ({day_name})",
            "ny_time_str": ny_time_str,
        }

    if ny_date in NYSE_HOLIDAYS:
        hol = NYSE_HOLIDAYS[ny_date]
        return {
            "status": "US_CLOSED_HOLIDAY",
            "is_tradable_autonomous": False,
            "is_closed": True,
            "is_early_close": False,
            "reason": f"NYSE holiday closed: {hol}",
            "ny_time_str": ny_time_str,
        }

    if ny_date in NYSE_EARLY_CLOSE_DAYS:
        desc = NYSE_EARLY_CLOSE_DAYS[ny_date]
        closed_now = hhmm >= 13 * 60
        return {
            "status": "US_EARLY_CLOSE_THIN",
            "is_tradable_autonomous": False,
            "is_closed": closed_now,
            "is_early_close": True,
            "reason": f"NYSE half-day thin liquidity: {desc}" + (" (closed after 13:00 ET)" if closed_now else ""),
            "ny_time_str": ny_time_str,
        }

    if 9 * 60 + 30 <= hhmm < 16 * 60:
        return {
            "status": "US_OPEN",
            "is_tradable_autonomous": True,
            "is_closed": False,
            "is_early_close": False,
            "reason": "NYSE regular trading session (09:30-16:00 ET)",
            "ny_time_str": ny_time_str,
        }

    if 4 * 60 <= hhmm < 9 * 60 + 30:
        return {
            "status": "US_PREMARKET",
            "is_tradable_autonomous": True,
            "is_closed": False,
            "is_early_close": False,
            "reason": "NYSE pre-market session (04:00-09:30 ET)",
            "ny_time_str": ny_time_str,
        }

    return {
        "status": "US_AFTERHOURS",
        "is_tradable_autonomous": False,
        "is_closed": True,
        "is_early_close": False,
        "reason": "NYSE after-hours / overnight closed session",
        "ny_time_str": ny_time_str,
    }


def get_comex_gold_session(
    now_utc: datetime | None = None,
    *,
    force_fallback_tz: bool = False,
) -> dict[str, Any]:
    """Return COMEX Gold (GC / XAU) liquidity & session advisory state (never hard-blocks AI).

    COMEX Globex trades Sun 18:00 ET -> Fri 17:00 ET with a daily 17:00-18:00 ET break.
    Status enum:
      - COMEX_OPEN
      - COMEX_DAILY_BREAK
      - COMEX_WEEKEND_THIN
      - COMEX_HOLIDAY_THIN
    """
    ny_dt = to_ny_datetime(now_utc, force_fallback=force_fallback_tz)
    ny_date = ny_dt.date()
    ny_time_str = ny_dt.strftime("%Y-%m-%d %H:%M:%S %Z").strip()
    wd = ny_dt.weekday()  # Mon=0 .. Sun=6
    hhmm = ny_dt.hour * 60 + ny_dt.minute

    # Weekend closure: Fri >= 17:00 ET, all Saturday, Sun < 18:00 ET
    if (wd == 4 and hhmm >= 17 * 60) or wd == 5 or (wd == 6 and hhmm < 18 * 60):
        return {
            "status": "COMEX_WEEKEND_THIN",
            "is_thin_liquidity": True,
            "is_weekend_closed": True,
            "is_holiday_closed": False,
            "is_daily_break": False,
            "reason": "COMEX 周末休市（周六 05:00/06:00 - 周一 06:00/07:00 BJT，永续缩量约 12x；仅作醒目提醒，地缘突发大事件 AI 保留自主权）",
            "ny_time_str": ny_time_str,
        }

    # Major full-day US/COMEX holidays (Christmas, New Year, Good Friday, etc.)
    if ny_date in NYSE_HOLIDAYS:
        hol = NYSE_HOLIDAYS[ny_date]
        return {
            "status": "COMEX_HOLIDAY_THIN",
            "is_thin_liquidity": True,
            "is_weekend_closed": False,
            "is_holiday_closed": True,
            "is_daily_break": False,
            "reason": f"COMEX 节假日休市/极薄流动性（{hol}；仅作提醒，注意插针与点差）",
            "ny_time_str": ny_time_str,
        }

    if ny_date in NYSE_EARLY_CLOSE_DAYS and hhmm >= 13 * 60:
        desc = NYSE_EARLY_CLOSE_DAYS[ny_date]
        return {
            "status": "COMEX_HOLIDAY_THIN",
            "is_thin_liquidity": True,
            "is_weekend_closed": False,
            "is_holiday_closed": True,
            "is_daily_break": False,
            "reason": f"COMEX 节前提前收盘薄流动性（{desc} 13:00 ET 后；注意滑点与假针）",
            "ny_time_str": ny_time_str,
        }

    # Daily 1-hour settlement maintenance break: Mon-Thu 17:00-18:00 ET
    if wd in {0, 1, 2, 3} and 17 * 60 <= hhmm < 18 * 60:
        return {
            "status": "COMEX_DAILY_BREAK",
            "is_thin_liquidity": True,
            "is_weekend_closed": False,
            "is_holiday_closed": False,
            "is_daily_break": True,
            "reason": "COMEX 每日结算维护窗（17:00-18:00 ET，1h 流动性偏薄）",
            "ny_time_str": ny_time_str,
        }

    return {
        "status": "COMEX_OPEN",
        "is_thin_liquidity": False,
        "is_weekend_closed": False,
        "is_holiday_closed": False,
        "is_daily_break": False,
        "reason": "COMEX 正常连续交易时段",
        "ny_time_str": ny_time_str,
    }
