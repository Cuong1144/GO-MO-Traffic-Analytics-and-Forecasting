"""Strict CSV grid for the independent history cohort. Madrid days may have 23, 24 or 25 hours."""
from datetime import datetime,date,timedelta
from zoneinfo import ZoneInfo
import re

METRICS = ("traffic_intensity","sensor_occupancy","avg_speed")


def hours(day,tz):
    first = datetime.combine(day,datetime.min.time(),tz)
    end = datetime.combine(day+timedelta(days=1),datetime.min.time(),tz)
    return range(int(first.timestamp())//60,int(end.timestamp())//60,60)


def clean(field,top):
    if not re.fullmatch(r"[+-]?\d{1,10}(?:\.0+)?",field.strip()):
        return None
    n = int(field.strip().split(".")[0])
    return n if 0<=n<=top else None


def normalize(row):
    sid,stamp,flow,occ,speed,error,bits = row
    if not sid.isdigit() or not re.fullmatch(r"\d{4}-\d\d-\d\d (?:[01]\d|2[0-3]):(?:00|15|30|45):00",stamp):
        raise ValueError("Invalid CSV key")
    error = error.strip().upper()
    bits = bits.strip()
    return (int(sid),stamp,clean(flow,2147483647),clean(occ,100),clean(speed,2147483647),
            error if error in ("N","S","E") else None,bits if re.fullmatch("0|[01]{3}",bits) else None)


def compare_grid(actual,expected):
    if set(actual)!=set(expected):
        raise ValueError("Missing or unexpected hour")
    for hour in expected:
        if set(actual[hour])!=set(METRICS):
            raise ValueError("Missing or unexpected metric")
        for metric in METRICS:
            row = actual[hour][metric]
            if len(row)!=7 or not row[0] or row[0]!=sum(row[1:5]) or any(v<0 for v in row[:5]):
                raise ValueError("Invalid coverage")
            if row!=expected[hour][metric]:
                raise ValueError(f"Mismatch at {hour} {metric}")
