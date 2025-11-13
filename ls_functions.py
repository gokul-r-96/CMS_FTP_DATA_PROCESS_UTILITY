import pandas as pd
import csv
import openpyxl
import subprocess
import os
import re
import time #gokul added
import shutil
import logging, threading
from datetime import date
from pathlib import Path
from typing import List
from datetime import datetime
from datetime import timedelta
from ioformats import _ls_data_line
import sys
log = logging.getLogger(__name__)
from pathlib import Path
from datetime import datetime, date

def rename_ls_file(
    concat_file: Path,
    location: str,
    meter_folder_name: str,
    last_ls_file: Path = None,
    last_ls_file_date: date = None,
    all_ls_rows: list = None
) -> Path | None:
    """
    Rename concatenated LS file based on the timestamp of the last row 
    from the last raw LS file. Ensures consistent renaming even on the first run.

    Args:
        concat_file: Path of concatenated LS file.
        location: e.g., "Cms_Bangalore".
        meter_folder_name: e.g., "1".
        last_ls_file: Optional, the actual Path to the last raw LS file.
        last_ls_file_date: Optional, the date of the last LS file (datetime.date or datetime).
        all_ls_rows: List of all LS rows (dicts).
    """
    if not concat_file.exists():
        print("[LS] Cannot rename: concatenated file not found.")
        return None

    if not all_ls_rows:
        print("[LS] Cannot rename: no LS rows available.")
        return None

    # --- 1 Determine the LS date ---
    ls_date = None
    if last_ls_file_date:
        if isinstance(last_ls_file_date, datetime):
            ls_date = last_ls_file_date.date()
        else:
            ls_date = last_ls_file_date
    elif last_ls_file:
        # Try to extract date from filename like M14_LS_14102025.csv or similar
        try:
            digits = ''.join([c for c in last_ls_file.stem if c.isdigit()])
            if len(digits) >= 8:
                ls_date = datetime.strptime(digits[-8:], "%d%m%Y").date()
        except Exception:
            pass

    if not ls_date:
        log.exception("[LS]  Could not determine LS date, using today’s date as fallback.")
        ls_date = datetime.today().date()

    # --- 2 Get the last row time ---
    last_row = all_ls_rows[-1]
    tstr = str(last_row.get("TIME", "00:00")).strip()

    dt = None
    # Try multiple time formats
    for fmt in ("%H:%M:%S %d.%m.%Y", "%H:%M %d.%m.%Y", "%H:%M:%S", "%H:%M"):
        try:
            parsed = datetime.strptime(tstr, fmt)
            if "%d.%m.%Y" in fmt:
                dt = parsed  # already full date
            else:
                # merge with LS file date
                dt = datetime.combine(ls_date, parsed.time())
            break
        except Exception:
            continue

    if dt is None:
        log.exception(f"[LS] Could not parse TIME='{tstr}', using current time fallback.")
        dt = datetime.combine(ls_date, datetime.now().time())

    # --- 3 Generate new filename ---
    timestamp_str = dt.strftime("%Y%m%d%H%M%S")
    new_file_name = f"{location}_{meter_folder_name}_{timestamp_str}.dcu"
    new_file_path = concat_file.parent / new_file_name

    # --- 4 Delete older .dcu files for same meter ---
    pattern = f"{location}_{meter_folder_name}_*.dcu"
    for old_file in concat_file.parent.glob(pattern):
        if old_file != concat_file:
            try:
                old_file.unlink()
            except Exception:
                pass

    # --- 5 Rename concatenated file ---
    try:
        concat_file.rename(new_file_path)
        print(f"[LS] Concatenated file renamed to {new_file_path.name}")
        return new_file_path
    except Exception as e:
        print(f"[LS]  Rename failed: {e}")
        return None



def get_existing_timestamps(concat_file, headerStr2 = None):
    """
    Reads the concatenated .dcu file, extracts all existing timestamps,
    and replaces the 2nd header line with the latest headerStr2.
    Returns a set of timestamps.
    """
    fn = "get_existing_timestamps()"
    timestamps = set()

    try:
        if not concat_file or not concat_file.exists():
            log.info(f"{fn} :: Concatenated file not found - {concat_file}")
            return timestamps

        # --- Read existing timestamps from the file ---
        with open(concat_file, 'r', encoding='utf-8', errors='ignore') as file:
            for line in file:
                line = line.strip()
                if not line or line.startswith("#"):  # skip header lines
                    continue
                timestamp = line.split(',')[0]
                timestamps.add(timestamp)

        # --- Replace the 2nd header line with latest headerStr2 ---
        try:
            with open(concat_file, 'r', encoding='utf-8', errors='ignore') as file:
                lines = file.readlines()

            if not lines:
                log.info(f"{fn} :: Empty file - {concat_file}")
            else:
                if len(lines) > 1:
                    lines[1] = headerStr2  # replace line 2 (index 1)
                else:
                    lines.append(headerStr2)

                with open(concat_file, 'w', encoding='utf-8', errors='ignore') as file:
                    file.writelines(lines)

                log.info(f"{fn} :: Updated header line successfully for {concat_file}")

        except Exception as e:
            exc_type, exc_obj, exc_tb = sys.exc_info()
            log.info(f"{fn} :: line {exc_tb.tb_lineno}, Error updating header: {e}")

        return timestamps

    except Exception as e:
        exc_type, exc_obj, exc_tb = sys.exc_info()
        log.info(f"{fn} :: line {exc_tb.tb_lineno}, Error reading timestamps: {e}")
        return set()

def append_new_today_rows(concat_file, valid_rows, file_date, headerStr2):
    """
    Appends only new timestamp rows from today's LS file into the existing concatenated file.
    Converts raw LS 'TIME' (like '12:00') to 'HH:MM:00 DD.MM.YYYY' before writing.
    Uses the custom ls_str format for appending.
    """
    fn = "append_new_today_rows()"
    try:
        if not concat_file or not concat_file.exists():
            log.info(f"{fn} :: Concatenated file not found - {concat_file}")
            return
        if headerStr2:
            try:
                print("Entered")
                with open(concat_file, "r", encoding="utf-8", errors="ignore") as file:
                    lines = file.readlines()
                if len(lines) > 1:
                    lines[1] = headerStr2
                    with open(concat_file, 'w', encoding='utf-8', errors='ignore') as file:
                        file.writelines(lines)
                    log.info(f"{fn} :: Updated 2nd header line in {concat_file.name}")
            except Exception as e:
                exc_type, exc_obj, exc_tb = sys.exc_info()
                log.info(f"{fn} :: line {exc_tb.tb_lineno}, Failed to update header: {e}")

        # --- Step 1: Read existing timestamps ---
        existing_timestamps = set()
        with open(concat_file, "r", encoding="utf-8", errors="ignore") as file:
            for line in file:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                ts = line.split(',')[0]
                existing_timestamps.add(ts)

        print(f"{fn} :: Found {len(existing_timestamps)} existing timestamps in {concat_file.name}")
        print(f"")

        # --- Step 2: Filter only new rows ---
        new_rows = []
        for row in valid_rows:
            raw_time = row.get("TIME") or row.get("timestamp")
            if not raw_time:
                continue

            # Convert '12:00' -> 'HH:MM:00 DD.MM.YYYY'
            try:
                t = datetime.strptime(raw_time.strip(), "%H:%M")
            except ValueError:
                try:
                    t = datetime.strptime(raw_time.strip(), "%H:%M:%S")
                except Exception:
                    continue

            hourStr = [str(t.hour).zfill(2), str(t.minute).zfill(2)]
            dateStr = [str(file_date.day).zfill(2), str(file_date.month).zfill(2), str(file_date.year)]
            full_ts = f"{hourStr[0]}:{hourStr[1]}:00 {dateStr[0]}.{dateStr[1]}.{dateStr[2]}"

            if full_ts not in existing_timestamps:
                row["TIME"] = full_ts
                new_rows.append(row)

        if not new_rows:
            print(f"{fn} :: No new rows to append for {file_date}")
            return

        # --- Step 3: Prepare lines in your custom ls_str format ---
        new_lines = []
        for r in new_rows:
            hourStr = r["TIME"].split(" ")[0].split(":")
            dateStr = r["TIME"].split(" ")[1].split(".")
            kwh_import = r.get("kwh_imp","0")
            kwh_export = r.get("kwh_exp","0")
            kvarh_q1 = r.get("kvarh_q1","0")
            kvarh_q2 = r.get("kvarh_q2","0")
            kvarh_q3 = r.get("kvarh_q3","0")
            kvarh_q4 = r.get("kvarh_q4","0")
            kvah_import = r.get("kvah_imp","0")
            net_energy = r.get("net_kwh","0")
            v1 = r.get("volt_r","0")
            v2 = r.get("volt_y","0")
            v3 = r.get("volt_b","0")
            i1 = r.get("cur_ir","0")
            i2 = r.get("cur_iy","0")
            i3 = r.get("cur_ib","0")
            freq = r.get("freq","0")
            has_all_reactive_fields = (
                "cum_react_lo_imp" in r and
                "cum_react_lo_exp" in r and
                "cum_react_hi_imp" in r and
                "cum_react_hi_exp" in r
            )

            if has_all_reactive_fields:
                cum_react_lo_imp = r.get("cum_react_lo_imp", 0)
                cum_react_lo_exp = r.get("cum_react_lo_exp", 0)
                cum_react_hi_imp = r.get("cum_react_hi_imp", 0)
                cum_react_hi_exp = r.get("cum_react_hi_exp", 0)

                # 4 values + 4 commas
                reactive_part = "%s,%s,%s,%s,,,," % (
                    cum_react_lo_imp,
                    cum_react_lo_exp,
                    cum_react_hi_imp,
                    cum_react_hi_exp
                )
            else:
                # No values → 8 commas
                reactive_part = ",,,,,,,"
            # ls_str = "%s:%s:00 %s.%s.%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,,,,,%s,%s,%s,,%s,%s,%s,,%s,,\n" % (
            #     hourStr[0], hourStr[1], dateStr[0], dateStr[1], dateStr[2],
            #     kwh_import, kwh_export, kvarh_q1, kvarh_q2, kvarh_q3, kvarh_q4,
            #     kvah_import, net_energy,
            #     cum_react_lo_imp,cum_react_lo_exp,cum_react_hi_imp,cum_react_hi_exp,
            #     v1, v2, v3,
            #     i1, i2, i3,
            #     freq
            # )
            ls_str = "%s:%s:00 %s.%s.%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,,%s,%s,%s,,%s,,\n" % (
                hourStr[0], hourStr[1], dateStr[0], dateStr[1], dateStr[2],
                kwh_import, kwh_export, kvarh_q1, kvarh_q2, kvarh_q3, kvarh_q4,
                kvah_import, net_energy,
                reactive_part,
                v1, v2, v3,
                i1, i2, i3,
                freq
            )
            new_lines.append(ls_str)

        # --- Step 4: Append to concatenated file ---
        with open(concat_file, 'a', encoding='utf-8', errors='ignore') as file:
            file.writelines(new_lines)

        log.info(f"{fn} :: Appended {len(new_rows)} new rows for {file_date} -> {concat_file.name}")

        # --- Step 5: Optional header update ---
        
    except Exception as e:
        exc_type, exc_obj, exc_tb = sys.exc_info()
        log.info(f"{fn} :: line {exc_tb.tb_lineno}, Error: {e}")





import os
import re
from datetime import datetime

def merge_ls_file_data(concat_file, valid_rows, file_date, f_header2, log):
    """
    Merges LS data into concatenated .dcu file while preserving headers and structure.
    - Keeps only 2 headers at top.
    - Prevents duplicate timestamps.
    - Maintains time order.
    """

    if not concat_file:
        log.warning("[MERGE] concat_file not provided")
        return

    concat_file = str(concat_file)

    # ---------------------------------------------------
    # Step 1: Ensure file exists with two headers
    # ---------------------------------------------------
    if not os.path.exists(concat_file):
        log.info(f"[MERGE] File not found, creating new: {concat_file}")
        with open(concat_file, "w", encoding="utf-8", errors="ignore") as f:
            f.write(f_header2 + "\n")
            f.write(f_header2 + "\n")

    # ---------------------------------------------------
    # Step 2: Read file, isolate headers and data
    # ---------------------------------------------------
    with open(concat_file, "r", encoding="utf-8", errors="ignore") as f:
        lines = [line.rstrip("\n") for line in f.readlines()]

    headers = []
    data_lines = []
    for line in lines:
        # Consider first two non-empty lines as headers
        if len(headers) < 2 and line.strip():
            headers.append(line)
        else:
            data_lines.append(line)

    # ---------------------------------------------------
    # Step 3: Extract existing timestamps
    # ---------------------------------------------------
    existing_ts = set()
    for row in data_lines:
        if not row or row.startswith("#"):
            continue
        ts = row.split(",")[0].strip()
        if re.match(r"\d{2}:\d{2}(:\d{2})?\s\d{2}\.\d{2}\.\d{4}", ts):
            existing_ts.add(ts)

    # ---------------------------------------------------
    # Step 4: Format and collect new rows
    # ---------------------------------------------------
    new_rows = []
    for r in valid_rows:
        raw_time = r.get("TIME") or ""
        if not raw_time.strip():
            continue

        # Convert 'HH:MM' or 'HH:MM:SS' to full timestamp
        t = None
        for fmt in ("%H:%M", "%H:%M:%S"):
            try:
                t = datetime.strptime(raw_time.strip(), fmt)
                break
            except ValueError:
                continue
        if not t:
            continue

        # Make full timestamp with file_date
        full_ts = f"{t.strftime('%H:%M:%S')} {file_date.strftime('%d.%m.%Y')}"

        # Skip if already present
        if full_ts in existing_ts:
            continue

        has_all_reactive = (
        "cum_react_lo_imp" in r and
        "cum_react_lo_exp" in r and
        "cum_react_hi_imp" in r and
        "cum_react_hi_exp" in r
        )

        if has_all_reactive:
            # use values (0 if value missing)
            reactive_part = "%s,%s,%s,%s,,,," % (
                r.get("cum_react_lo_imp", 0),
                r.get("cum_react_lo_exp", 0),
                r.get("cum_react_hi_imp", 0),
                r.get("cum_react_hi_exp", 0)
            )
        else:
            # 8 commas (8 empty slots)
            reactive_part = ",,,,,,,"

        # Create LS-formatted line
        # ls_str = "%s,%s,%s,%s,%s,%s,%s,%s,%s,,,,,,,,,%s,%s,%s,,%s,%s,%s,,%s,,," % (
        #     full_ts,
        #     r.get("kwh_imp","0"), r.get("kwh_exp","0"),
        #     r.get("kvarh_q1","0"), r.get("kvarh_q2","0"),
        #     r.get("kvarh_q3","0"), r.get("kvarh_q4","0"),
        #     r.get("kvah_imp","0"), r.get("net_kwh","0"),
        #     #The below four values are newly added --- 11.11.2025 gokul
        #     r.get("cum_react_lo_imp",0),r.get("cum_react_lo_exp",0),r.get("cum_react_hi_imp",0),r.get("cum_react_hi_exp",0),
        #     r.get("volt_r","0"), r.get("volt_y","0"), r.get("volt_b","0"),
        #     r.get("cur_ir","0"), r.get("cur_iy","0"), r.get("cur_ib","0"),
        #     r.get("freq","0")
        # )
        ls_str = "%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,,%s,%s,%s,,%s,," % (
            full_ts,
            r.get("kwh_imp","0"), r.get("kwh_exp","0"),
            r.get("kvarh_q1","0"), r.get("kvarh_q2","0"),
            r.get("kvarh_q3","0"), r.get("kvarh_q4","0"),
            r.get("kvah_imp","0"), r.get("net_kwh","0"),
            #The below four values are newly added --- 11.11.2025 gokul
            reactive_part,
            r.get("volt_r","0"), r.get("volt_y","0"), r.get("volt_b","0"),
            r.get("cur_ir","0"), r.get("cur_iy","0"), r.get("cur_ib","0"),
            r.get("freq","0")
        )

        new_rows.append(ls_str)
        existing_ts.add(full_ts)

    if not new_rows:
        log.info(f"[MERGE] No new data to add for {file_date}")
        return

    # ---------------------------------------------------
    # Step 5: Combine, sort, and rewrite
    # ---------------------------------------------------
    all_data = data_lines + new_rows

    def sort_key(line):
        try:
            ts = line.split(",")[0]
            return datetime.strptime(ts, "%H:%M:%S %d.%m.%Y")
        except Exception:
            return datetime(1970, 1, 1)

    all_data = sorted(all_data, key=sort_key)

    with open(concat_file, "w", encoding="utf-8", errors="ignore") as f:
        for h in headers[:2]:
            f.write(h + "\n")
        for d in all_data:
            if d.strip():
                f.write(d + "\n")

    log.info(f"[MERGE] Added {len(new_rows)} new records for {file_date} into {concat_file}")



def remove_today_data(concat_file: Path, today_ts: str, timestamps: set) -> set:
    """
    Removes today's entries from the concatenated LS file if they appear before yesterday's last block.
    Updates and returns the global timestamps set.
    """
    fn = "remove_today_data()"

    try:
        if not concat_file.exists():
            log.info(f"{fn}: File not found -> {concat_file}")
            return timestamps

        lines = concat_file.read_text().splitlines()
        log.info(f"{fn}: Entries before check - {len(lines)}")

        data_entry = []
        removed = False

        for line in lines:
            if today_ts in line:
                log.info("We got today's timestamp! So delete them.")
                removed = True
                break
            else:
                data_entry.append(line)

        log.info(f"{fn}: Entries after checked - {len(data_entry)}")

        if not removed:
            log.info(f"{fn}: No today's timestamp ({today_ts}) found in {concat_file.name}.")
            return timestamps

        # Rewrite the file without today's entries
        concat_file.write_text("\n".join(data_entry) + "\n")
        log.info("Today timestamps removed successfully.")

        # Rebuild timestamps set
        log.info(f"{fn}: Updating timestamps set after removal.")
        new_timestamps = set()
        for line in data_entry:
            if "," in line:
                timestamp = line.split(",")[0].strip()
                new_timestamps.add(timestamp)

        log.info(f"{fn}: Updated timestamps count: {len(new_timestamps)}")
        return new_timestamps

    except Exception as e:
        exc_type, exc_obj, exc_tb = sys.exc_info()
        log.info(f"{fn} line {exc_tb.tb_lineno}: {e}")
        return timestamps

