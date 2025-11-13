import datetime as _dt
import sqlite3
from pathlib import Path
from typing import List, Dict, Tuple, Optional
from monitor import queue_ls_validation,queue_ls_validation_duplicate,queue_ls_validation_missing
from monitor import queue_midnight_invalid, queue_midnight_invalid_duplicate,queue_midnight_invalid_missing
from datetime import datetime, timedelta
from typing import List, Dict, Tuple

def _parse_ts(val: str) -> Optional[_dt.datetime]:
    val = val.strip()
    for fmt in (
        '%H:%M',               # handles HH:MM
        '%H:%M:%S',            # optional HH:MM:SS
        '%Y-%m-%d %H:%M:%S',
        '%d-%m-%Y %H:%M:%S',
        '%Y/%m/%d %H:%M:%S'
    ):
        try:
            return _dt.datetime.strptime(val, fmt)
        except Exception:
            pass
    return None

def validate_ls_blocks(rows: List[Dict[str, str]], timestamp_col: str, block_interval: int) -> Tuple[List[Dict[str, str]], List[Dict[str, str]]]:
    """
    Validates block alignment and timestamp format.
    Returns: (valid_rows, invalid_rows)
    """
    valid, invalid = [], []
    for r in rows:
        ts = _parse_ts(r.get(timestamp_col, ''))
        if not ts:
            r['validation_reason'] = 'bad_timestamp_format'
            invalid.append(r)
            continue
        if ts.minute % block_interval != 0:
            r['validation_reason'] = f'misaligned_block_minute({ts.minute})'
            invalid.append(r)
            continue
        valid.append(r)
    return valid, invalid

def dedupe_and_monotonic(rows: List[Dict[str, str]], timestamp_col: str) -> Tuple[List[Dict[str, str]], List[Dict[str, str]]]:
    """
    Removes duplicates and ensures timestamps are strictly increasing.
    Returns: (clean_rows, removed_rows)
    """
    seen = set()
    last = None
    clean = []
    removed = []
    for r in rows:
        key = r.get(timestamp_col, '').strip()
        ts = _parse_ts(key)
        if not ts:
            r['validation_reason'] = 'bad_timestamp_format'
            removed.append(r)
            continue
        if key in seen:
            r['validation_reason'] = 'duplicate_timestamp'
            removed.append(r)
            continue
        if last is not None and ts <= last:
            r['validation_reason'] = 'non_increasing_timestamp'
            removed.append(r)
            continue
        seen.add(key)
        last = ts
        clean.append(r)
    return clean, removed


# def full_ls_validation(
#     rows: list[dict], 
#     timestamp_col: str, 
#     block_interval: int,
#     db_queue=None,         # Pass the DB queue here
#     dcu_loc: str = '', 
#     dcu: str = '', 
#     meter: str = '', 
#     meter_ser: str = '',
#     ls_file: str = ''
# ) -> list[dict]:
#     """
#     One-pass validation combining block check, dedupe, and monotonic check.
#     Enqueues both valid and invalid timestamps to the DB queue if provided.
#     """
#     seen = set()
#     last = None
#     valid = []

#     for r in rows:
#         ts_str = r.get(timestamp_col, '').strip()
#         ts = _parse_ts(ts_str)
#         invalid = False
#         key = ts_str
#         # Block interval check
#         if not ts or ts.minute % block_interval != 0:
#             invalid = True
#             reason = "invalid_timestamp"

#         # Duplicate check
        
#         elif key in seen:
#             invalid = True
#             reason = "duplicate_timestamp"

#         # Monotonic check
#         elif last is not None and ts and ts <= last:
#             invalid = True
#             reason = "non_increasing_timestamp"

#         # Enqueue validation result
#         if invalid:
#             if reason == "invalid_timestamp" or reason == "non_increasing_timestamp":
#                 queue_ls_validation(dcu_loc, dcu, meter,meter_ser, ls_file, ts_str, reason)
#             else:
#                 queue_ls_validation_duplicate(dcu_loc, dcu, meter,meter_ser, ls_file, ts_str, reason)
#         if not invalid:
#             seen.add(key)
#             last = ts
#             valid.append(r)

#     return valid


from datetime import timedelta

def full_ls_validation(
    rows: list[dict], 
    timestamp_col: str, 
    block_interval: int,
    db_queue=None,         # Pass the DB queue here
    dcu_loc: str = '', 
    dcu: str = '', 
    meter: str = '', 
    meter_ser: str = '',
    ls_file: str = ''
) -> list[dict]:
    """
    One-pass validation combining block check, dedupe, monotonic, and missing-block check.
    Enqueues both valid and invalid timestamps to the DB queue if provided.
    """
    seen = set()
    last = None
    valid = []

    for r in rows:
        ts_str = r.get(timestamp_col, '').strip()
        ts = _parse_ts(ts_str)
        invalid = False
        reason = ""

        #  Invalid timestamp format or invalid block alignment
        if not ts or ts.minute % block_interval != 0:
            invalid = True
            reason = "invalid_timestamp"

        #  Duplicate timestamp
        elif ts_str in seen:
            invalid = True
            reason = "duplicate_timestamp"

        #  Non-increasing timestamp
        elif last is not None and ts and ts <= last:
            invalid = True
            reason = "non_increasing_timestamp"

        #  Missing block(s)
        elif last is not None and ts and (ts - last).total_seconds() > block_interval * 60:
            missing_blocks = []
            expected = last + timedelta(minutes=block_interval)
            while expected < ts:
                missing_blocks.append(expected)
                expected += timedelta(minutes=block_interval)

            for mb in missing_blocks:
                # You can enqueue each missing timestamp here
                queue_ls_validation_missing(
                dcu_loc, dcu, meter, meter_ser, ls_file,
                mb.strftime("%H:%M"),  # only time
                "missing_timestamp" )

        # Enqueue invalid ones as usual
        if invalid:
            if reason in ("invalid_timestamp", "non_increasing_timestamp"):
                queue_ls_validation(dcu_loc, dcu, meter, meter_ser, ls_file, ts_str, reason)
            else:
                queue_ls_validation_duplicate(dcu_loc, dcu, meter, meter_ser, ls_file, ts_str, reason)

        if not invalid:
            seen.add(ts_str)
            last = ts
            valid.append(r)

    return valid


def full_ls_validation_od(
    rows: list[dict], 
    timestamp_col: str, 
    block_interval: int,
    db_queue=None,         # Pass the DB queue here
    dcu_loc: str = '', 
    dcu: str = '', 
    meter: str = '', 
    meter_ser: str = '',
    ls_file: str = ''
) -> list[dict]:
    """
    One-pass validation combining block check, dedupe, monotonic, and missing-block check.
    Enqueues both valid and invalid timestamps to the DB queue if provided.
    """
    seen = set()
    last = None
    valid = []

    for r in rows:
        ts_str = r.get(timestamp_col, '').strip()
        ts = _parse_ts(ts_str)
        invalid = False
        reason = ""

        #  Invalid timestamp format or invalid block alignment
        if not ts or ts.minute % block_interval != 0:
            invalid = True
            reason = "invalid_timestamp"

        #  Duplicate timestamp
        elif ts_str in seen:
            invalid = True
            reason = "duplicate_timestamp"

        #  Non-increasing timestamp
        elif last is not None and ts and ts <= last:
            invalid = True
            reason = "non_increasing_timestamp"

        #  Missing block(s)
        elif last is not None and ts and (ts - last).total_seconds() > block_interval * 60:
            missing_blocks = []
            expected = last + timedelta(minutes=block_interval)
            while expected < ts:
                missing_blocks.append(expected)
                expected += timedelta(minutes=block_interval)

            # for mb in missing_blocks:
            #     # You can enqueue each missing timestamp here
            #     queue_ls_validation_missing(
            #     dcu_loc, dcu, meter, meter_ser, ls_file,
            #     mb.strftime("%H:%M"),  # only time
            #     "missing_timestamp" )

        # Enqueue invalid ones as usual
        # if invalid:
        #     if reason in ("invalid_timestamp", "non_increasing_timestamp"):
        #         queue_ls_validation(dcu_loc, dcu, meter, meter_ser, ls_file, ts_str, reason)
        #     else:
        #         queue_ls_validation_duplicate(dcu_loc, dcu, meter, meter_ser, ls_file, ts_str, reason)

        if not invalid:
            seen.add(ts_str)
            last = ts
            valid.append(r)

    return valid


def validate_ls_params(
    hdr: list[str],
    dcu_loc: str,
    dcu: str,
    meter: str,
    meter_ser: str,
    ls_file: str,
    required_params: list[str]
) -> bool:
    """
    Validate LS file parameters (headers).
    Logs detailed DB record summarizing missing/extra params.
    Returns True if all parameters are valid, False otherwise.
    """
    # Find missing and extra parameters
    missing = [p for p in required_params if p not in hdr]
    extra = [p for p in hdr if p not in required_params and p.strip() != ""]

    # Build readable reason string
    reason = None
    if missing and extra:
        # reason = f"missing_params: {', '.join(missing)} | extra_params: {', '.join(extra)}"
        pass
    elif missing:
        reason = f"missing_params: {', '.join(missing)}"
    elif extra:
        # reason = f"extra_params: {', '.join(extra)}"
        pass

    # Log to DB only if invalid
    if reason:
        queue_ls_validation(
            dcu_loc=dcu_loc,
            dcu=dcu,
            meter=meter,
            meter_ser = meter_ser,
            ls_file=ls_file,
            timestamp="HEADER",  # pseudo timestamp for header-level issue
            status=reason
        )
        return False

    return True


def validate_midnight_files(rows: List[Dict[str, str]], date_col: str,
                            dcu_loc: str, dcu: str, meter: str, meter_ser: str
                            ) -> Tuple[List[Dict[str, str]], List[Dict[str, str]]]:
    """
    Validate midnight data with full checks:
    - Detects bad format, duplicate, non-increasing, missing dates
    - Only invalid entries (including missing) are queued to DB
    """
    valid, invalid = [], []
    seen = set()
    parsed_dates = []  # store parsed valid dates (datetime objects)
    last_date = None

    for r in rows:
        raw_date = r.get(date_col, "").strip()
        parsed = None
        reason = None

        # --- Parse multiple formats ---
        for fmt in ("%d_%m_%Y" , "%d-%m-%Y", "%Y-%m-%d"):
            try:
                parsed = datetime.strptime(raw_date, fmt)
                break
            except Exception:
                continue

        # --- Validation checks ---
        if not parsed:
            reason = "invalid_timestamp"
        elif raw_date in seen:
            reason = "duplicate_timestamp"
        elif last_date and parsed <= last_date:
            reason = "non_increasing_timestamp"

        if reason:
            r["validation_reason"] = reason
            invalid.append(r)
            if reason == "invalid_timestamp" or reason == "non_increasing_timestamp":
                queue_midnight_invalid(dcu_loc, dcu, meter, meter_ser, raw_date,"error", reason)
            else:
                queue_midnight_invalid_duplicate(dcu_loc, dcu, meter, meter_ser, raw_date,"error", reason)
            # ts_str = raw_date.strftime("%d_%m_%Y")
            # parsed_dates.append(parsed)
        else:
            valid.append(r)
            seen.add(raw_date)
            parsed_dates.append(parsed)
            last_date = parsed

    # --- Missing date detection (only if at least 2 valid dates exist) ---
    if len(parsed_dates) >= 2:
        parsed_dates = sorted(parsed_dates)
        full_range = set(
            parsed_dates[0] + timedelta(days=i)
            for i in range((parsed_dates[-1] - parsed_dates[0]).days + 1)
        )
        missing_dates = sorted(full_range - set(parsed_dates))
        for d in missing_dates:
            ts_str = d.strftime("%d_%m_%Y")
            queue_midnight_invalid_missing(dcu_loc, dcu, meter, meter_ser, ts_str, "error", "missing_timestamp")
            invalid.append({date_col: ts_str, "validation_reason": "missing_timestamp"})

    return valid, invalid






def validate_midnight_params(hdr: list[str], dcu_loc: str, dcu: str, meter: str,meter_ser:str, required_params: list[str]):
    """
    Check if required parameters exist in the midnight file header.
    Logs missing or extra parameters into DB as a single entry.
    Returns True if all required parameters exist, False otherwise.
    """
    missing = [p for p in required_params if p not in hdr]
    extra = [p for p in hdr if p not in required_params and p.strip() != ""]  # ignore empty strings

    if missing or extra:
        reason_parts = []
        if missing:
            reason_parts.append("missing_params: " + ", ".join(missing))
            status = "missing"
        if extra:
            reason_parts.append("extra_params: " + ", ".join(extra))
            status = "extra"
        reason = " | ".join(reason_parts)

        # timestamp=None because this is a param issue, not a row
        queue_midnight_invalid(dcu_loc, dcu, meter,meter_ser, "HEADER" ,status, reason=reason)
        return False

    return True


def validate_midnight_params_od(hdr: list[str], dcu_loc: str, dcu: str, meter: str,meter_ser:str, required_params: list[str]):
    """
    Check if required parameters exist in the midnight file header.
    Logs missing or extra parameters into DB as a single entry.
    Returns True if all required parameters exist, False otherwise.
    """
    missing = [p for p in required_params if p not in hdr]
    extra = [p for p in hdr if p not in required_params and p.strip() != ""]  # ignore empty strings

    if missing or extra:
        reason_parts = []
        if missing:
            reason_parts.append("missing_params: " + ", ".join(missing))
        if extra:
            reason_parts.append("extra_params: " + ", ".join(extra))
        reason = " | ".join(reason_parts)

        # queue_midnight_invalid(dcu_loc, dcu, meter,meter_ser, timestamp="HEADER", reason=reason)
        return False

    return True


def validate_midnight_files_od(rows: List[Dict[str, str]], date_col: str,
                            dcu_loc: str, dcu: str, meter: str, meter_ser: str
                            ) -> Tuple[List[Dict[str, str]], List[Dict[str, str]]]:
    """
    Validate midnight data with full checks:
    - Detects bad format, duplicate, non-increasing, missing dates
    - Only invalid entries (including missing) are queued to DB
    """
    valid, invalid = [], []
    seen = set()
    parsed_dates = []  # store parsed valid dates (datetime objects)
    last_date = None

    for r in rows:
        raw_date = r.get(date_col, "").strip()
        parsed = None
        reason = None

        # --- Parse multiple formats ---
        for fmt in ("%d_%m_%Y" , "%d-%m-%Y", "%Y-%m-%d"):
            try:
                parsed = datetime.strptime(raw_date, fmt)
                break
            except Exception:
                continue

        # --- Validation checks ---
        if not parsed:
            reason = "invalid_timestamp"
        elif raw_date in seen:
            reason = "duplicate_timestamp"
        elif last_date and parsed <= last_date:
            reason = "non_increasing_timestamp"

        # if reason:
        #     r["validation_reason"] = reason
        #     invalid.append(r)
        #     if reason == "invalid_timestamp" or reason == "non_increasing_timestamp":
        #         queue_midnight_invalid(dcu_loc, dcu, meter, meter_ser, raw_date,"error", reason)
        #     else:
        #         queue_midnight_invalid_duplicate(dcu_loc, dcu, meter, meter_ser, raw_date,"error", reason)
        #     # ts_str = raw_date.strftime("%d_%m_%Y")
        #     # parsed_dates.append(parsed)
        # else:
        #     valid.append(r)
        #     seen.add(raw_date)
        #     parsed_dates.append(parsed)
        #     last_date = parsed
        valid.append(r)
        seen.add(raw_date)
        parsed_dates.append(parsed)
        last_date = parsed

    # --- Missing date detection (only if at least 2 valid dates exist) ---
    # if len(parsed_dates) >= 2:
    #     parsed_dates = sorted(parsed_dates)
    #     full_range = set(
    #         parsed_dates[0] + timedelta(days=i)
    #         for i in range((parsed_dates[-1] - parsed_dates[0]).days + 1)
    #     )
    #     missing_dates = sorted(full_range - set(parsed_dates))
    #     for d in missing_dates:
    #         ts_str = d.strftime("%d_%m_%Y")
    #         queue_midnight_invalid_missing(dcu_loc, dcu, meter, meter_ser, ts_str, "error", "missing_timestamp")
    #         invalid.append({date_col: ts_str, "validation_reason": "missing_timestamp"})

    return valid, invalid