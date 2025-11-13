
import csv
import logging
import os
import re
import shutil
import tarfile
import time
from datetime import datetime
from pathlib import Path
from typing import Tuple, Dict, Any, List, Iterable

log = logging.getLogger(__name__)

# === DLMS/TCS file type detection ===
# FILETYPE_PATTERNS = {
#     # "LS": re.compile(r"(^|_)LS(_|\.|$)", re.IGNORECASE),
#     "LS": re.compile(r"^\d{2}_\d{2}_\d{4}_LS(\.|_|$)", re.IGNORECASE),
#     "MID": re.compile(r"(^|_)MID(N|NIGHT)?(_|\.|$)", re.IGNORECASE),
#     "INST": re.compile(r"(^|_)INST(_|\.|$)", re.IGNORECASE),
#     "EVENT": re.compile(r"(^|_)EVENT(S)?(_|\.|$)", re.IGNORECASE),
#     "NAMEPLATE": re.compile(r"(^|_)NAMEPLATE(_|\.|$)", re.IGNORECASE),
# }

FILETYPE_PATTERNS = {
    # LS files: only date format DD_MM_YYYY, e.g., 16_09_2025
    "LS": re.compile(r"^\d{2}_\d{2}_\d{4}$"),

    # MID files: MID, MIDN, MIDNIGHT anywhere in filename
    "MID": re.compile(r"(^|_)MID(N|NIGHT)?(_|\.|$)", re.IGNORECASE),

    # Instantaneous readings
    "INST": re.compile(r"(^|_)INST(_|\.|$)", re.IGNORECASE),

    # Events
    "EVENT": re.compile(r"(^|_)EVENT(S)?(_|\.|$)", re.IGNORECASE),

    # Meter nameplate info
    "NAMEPLATE": re.compile(r"(^|_)NAMEPLATE(_|\.|$)", re.IGNORECASE),
}

def detect_file_type(name: str, hints: Iterable[str]) -> str:
    for key, pat in FILETYPE_PATTERNS.items():
        if pat.search(name):
            return key
    lname = name.lower()
    for h in hints:
        if h.lower() in lname:
            return h.upper()
    return "UNKNOWN"

def stable_enough(path: Path, settle_seconds: int) -> bool:
    try:
        st = path.stat()
    except FileNotFoundError:
        return False
    return (time.time() - st.st_mtime) >= settle_seconds

def move_atomic(src: Path, dst: Path):
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_suffix(dst.suffix + ".tmp")
    shutil.copy2(src, tmp)
    os.replace(tmp, dst)

def extract_if_needed(path: Path, out_dir: Path) -> List[Path]:
    lower = path.name.lower()
    if lower.endswith(".tgz") or lower.endswith(".tar.gz"):
        out_dir.mkdir(parents=True, exist_ok=True)
        with tarfile.open(path, "r:gz") as tf:
            members = [m for m in tf.getmembers() if m.isfile()]
            tf.extractall(out_dir, members=members)
            return [out_dir / m.name for m in members]
    return [path]

# === BASE CSV HELPERS ===
# def _read_csv(path: Path) -> Tuple[List[str], List[Dict[str, str]]]:
#     with path.open("r", encoding="utf-8", errors="ignore", newline="") as f:
#         reader = csv.DictReader(f)
#         headers = reader.fieldnames or []
#         rows = [dict(row) for row in reader]
#     return headers, rows

#Gokul added the below -- 22/09/2025 ..!!
def _read_csv(path: Path) -> Tuple[List[str], List[Dict[str, str]]]:
    with path.open("r", encoding="utf-8", errors="ignore", newline="") as f:
        # detect delimiter or explicitly set it to tab
        reader = csv.DictReader(f, delimiter='\t')
        headers = reader.fieldnames or []
        rows = [dict(row) for row in reader]
    return headers, rows

def _write_csv(path: Path, headers: List[str], rows: List[Dict[str,str]]):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=headers, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow(r)

# === DLMS/TCS MAPPINGS (from doc) ===
# INPUT formats (CSV):
# LS: TIME, kwh_imp, kwh_exp, kvarh_q1, kvarh_q4, kvarh_q2, kvarh_q3,
#     kvah_imp, kvah_exp, net_kwh, volt_r, volt_y, volt_b, cur_ir, cur_iy, cur_ib, freq
#
# MID (Midnight): DATE (YYYY_MM_DD), kwh_imp, kwh_exp, kvarh_q1, kvarh_q4, kvarh_q2, kvarh_q3,
#     kvah_imp, kvah_exp, react_enhi, react_enlo
#
# NAMEPLATE: METER_SERIAL, MANF_NAME, FW_VERSION, METER_TYPE, CT_RATIO, PT_RATIO,
#            BLOCK_PER, DCU_TIMESTAMP, METER_TIMESTAMP, DCU_LOC
#
# EVENTS: EVENT_CODE, EVENT_TIME (e.g. 18/07/2022 11:53:00)
#
# OUTPUT TCS formats (derived from sample spec in doc):
#   - First line: "#fw cmsdcu_amr_001-0.0.1-0001 (<datetime>)"
#   - Second line (frame header): "<now>,<frame_id>,OK,<location>,,,<node>,<vendor info>,<columns...>,,,0x54ea"
#   - Data lines: "HH:MM:SS YYYY.MM.DD,<vals...>,,,0x00"

_FW_PREFIX = "#fw cmsdcu_amr_001-0.0.1-0001"
_FRAME_LOC_DEFAULT = "Cms Bangalore"
_FRAME_NODE_DEFAULT = "node_1_1"
_FRAME_VENDOR_DEFAULT = "SECURE"

def _now_str():
    return datetime.now().strftime("%H:%M:%S %d.%m.%Y")

def _fw_header_line() -> str:
    return f"{_FW_PREFIX} ({datetime.now().strftime('%b %d %Y %H:%M:%S')})"

def _frame_header(frame_id: str, columns: List[str], location: str = None, node: str = None) -> str:
    loc = location or _FRAME_LOC_DEFAULT
    nd = node or _FRAME_NODE_DEFAULT
    # Metadata fields; keep placeholders for compatibility with sample
    meta = f"{_now_str()},{frame_id},OK,{loc},,,{nd},{_FRAME_VENDOR_DEFAULT}"
    colpart = ",".join(columns)
    return f"{meta},{colpart},,,0x54ea"

def _data_line(dt: datetime, values: List[str]) -> str:
    """
    Format a data line for LS files.
    Time as HH:MM:SS, date as dd.mm.yyyy.
    """
    ts = dt.strftime("%H:%M:%S %d.%m.%Y")  # dd.mm.yyyy for LS
    return f"{ts}," + ",".join(values) + ",0x00"

def _ls_data_line(dt: datetime, values: List[str]) -> str:
    """
    Format a data line for LS files.
    Time as HH:MM:SS, date as dd.mm.yyyy.
    """
    ts = dt.strftime("%H:%M:%S %d.%m.%Y")  # dd.mm.yyyy for LS
    # return f"{ts}," + ",".join(values) + ",,,0x00"
    return f"{ts}," + ",".join(values) + ",,"

# === Public parse/write API used by processing ===

def parse_ls(path: Path): return _read_csv(path)
def parse_midnight(path: Path): return _read_csv(path)
def parse_inst(path: Path): return _read_csv(path)
def parse_events(path: Path): return _read_csv(path)
def parse_nameplate(path: Path): return _read_csv(path)
def parse_csv_lines(path: Path): return _read_csv(path)

def write_csv(path: Path, headers, rows): return _write_csv(path, headers, rows)

# LS -> TCS
_LS_IN_COLS = ["TIME","kwh_imp","kwh_exp","kvarh_q1","kvarh_q4","kvarh_q2","kvarh_q3","kvah_imp","kvah_exp","net_kwh","volt_r","volt_y","volt_b","cur_ir","cur_iy","cur_ib","freq"]
_LS_OUT_COLS = ["kWh_imp","kWh_exp","kVArh_q1","kVArh_q2","kVArh_q3","kVArh_q4","kVAh_imp","kVAh_exp","kWh_net","V_R","V_Y","V_B","I_R","I_Y","I_B","Freq"]

# def write_ls(path: Path, headers: List[str], rows: List[Dict[str,str]], date_for_rows: str = None):
#     path.parent.mkdir(parents=True, exist_ok=True)
#     with path.open("w", encoding="utf-8") as f:
#         f.write(_fw_header_line() + "\n")
#         f.write(_frame_header("DCU_LS_31", _LS_OUT_COLS) + "\n")
#         base_date = None
#         if date_for_rows:
#             for fmt in ("%Y_%m_%d", "%d_%m_%Y"):
#                 try:
#                     base_date = datetime.strptime(date_for_rows, fmt)
#                     break
#                 except Exception:
#                     continue
#         if base_date is None:
#             base_date = datetime.today()
#         for r in rows:
#             tstr = r.get("TIME","00:00")
#             dt = None
#             for fmt in ("%H:%M", "%H:%M:%S"):
#                 try:
#                     t = datetime.strptime(tstr.strip(), fmt)
#                     dt = base_date.replace(hour=t.hour, minute=t.minute, second=getattr(t, "second", 0))
#                     break
#                 except Exception:
#                     continue
#             if dt is None:
#                 dt = base_date.replace(hour=0, minute=0, second=0)
#             vals = [
#                 r.get("kwh_imp","0"), r.get("kwh_exp","0"),
#                 r.get("kvarh_q1","0"), r.get("kvarh_q2","0"), r.get("kvarh_q3","0"), r.get("kvarh_q4","0"),
#                 r.get("kvah_imp","0"), r.get("kvah_exp","0"), r.get("net_kwh","0"),
#                 r.get("volt_r","0"), r.get("volt_y","0"), r.get("volt_b","0"),
#                 r.get("cur_ir","0"), r.get("cur_iy","0"), r.get("cur_ib","0"),
#                 r.get("freq","0"),
#             ]
#             f.write(_data_line(dt, [str(x) for x in vals]) + "\n")


def write_ls(path: Path, headers: List[Dict[str, str]], rows: List[Dict[str, str]], meter_info: dict = None, file_date: datetime = None):
    """
    Write LS file with headers similar to midnight file.
    Each row keeps its original DATE if available; fallback to file_date.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    
    # Prepare header info
    now = datetime.now()
    if meter_info:
        DCU_ID = meter_info.get("DCU_ID", "DCU_UNKNOWN")
        slaveId = meter_info.get("slaveId", "METER_UNKNOWN")
        met_manf = meter_info.get("met_manf", "")
        meterTypeStr = meter_info.get("meterTypeStr", "")
        pt_ratio = meter_info.get("pt_ratio", "1.0")
        ct_ratio = meter_info.get("ct_ratio", "1.0")
        new_pt = pt_ratio.split('.')
        pt_ratio = "{}.{}".format(new_pt[0], new_pt[1][0])
        new_ct = ct_ratio.split('.')
        ct_ratio = "{}.{}".format(new_ct[0], new_ct[1][0])
        met_ser = meter_info.get("met_ser", "")
        met_fw = meter_info.get("met_fw", "")
        block_int = meter_info.get("block_int", 15)
        dcu_ts = meter_info.get("dcu_ts", "18:00:35 25.06.2025")
        # try:
        #     dcu_ts = datetime.strptime(dcu_ts_str, "%H:%M:%S %d.%m.%Y")
        # except Exception:
        #     # fallback to current time if parsing fails
        #     dcu_ts = datetime.now()
        met_ts = meter_info.get("met_ts","18:00:35 25.06.2025")
        # try:
        #     met_ts = datetime.strptime(met_ts_str, "%H:%M:%S %d.%m.%Y")
        # except Exception:
        #     # fallback to current time if parsing fails
        #     met_ts = datetime.now()
    else:
        DCU_ID = "DCU_UNKNOWN"
        slaveId = "METER_UNKNOWN"
        met_manf = ""
        meterTypeStr = ""
        pt_ratio = "1.0"
        ct_ratio = "1.0"
        met_ser = ""
        met_fw = ""
        block_int = 15
        dcu_ts = datetime.now()

    # Header lines
    topic_date = now.strftime('%b %d %Y %H:%M:%S')
    f_header1 = f"#fw cmsdcu_amr_001-0.0.1-0001 ({topic_date})"
    # ls_date = now.strftime("%d.%m.%Y")
    f_header2 = "%s,DCU_LS_33,OK,%s,,,node%s,%s,%s,%s,%s,,%s,,%s,INDIA LN 6,DLMS,%s,%s,,%d,,27,,,7,kWh(I),kWh(E),kVArh_lg@kWh(I),kVArh_ld@kWh(E),kVArh_lg@kWh(E),kVArh_ld@kWh(I),kVAh(I),KWh(Net),V1,V2,V3,I1,I2,I3,FREQ,,0x5584\n"%(
        dcu_ts, DCU_ID, slaveId, met_manf, meterTypeStr, pt_ratio, ct_ratio, met_ser, met_fw, slaveId, met_ts, block_int)
    # print("DCU Timestamp = ",dcu_ts)
    # print("Meter Timestamp = ",met_ts)

    # with path.open("w", encoding="utf-8") as f:
    #     f.write(f_header1 + "\n")
    #     f.write(f_header2)

    #     for r in rows:
    #         tstr = r.get("TIME", "00:00")
    #         row_date_str = r.get("DATE", None)
    #         dt = None

    #         # Parse row DATE if available
    #         if row_date_str:
    #             for fmt in ("%d.%m.%Y %H:%M:%S", "%d.%m.%Y %H:%M"):
    #                 try:
    #                     dt = datetime.strptime(f"{row_date_str} {tstr}", fmt)
    #                     break
    #                 except Exception:
    #                     continue

    #         # Fallback to file_date
    #         if dt is None and file_date:
    #             for fmt in ("%H:%M:%S", "%H:%M"):
    #                 try:
    #                     t = datetime.strptime(tstr.strip(), fmt)
    #                     dt = file_date.replace(hour=t.hour, minute=t.minute, second=getattr(t, "second", 0))
    #                     break
    #                 except Exception:
    #                     continue

    #         # Final fallback to midnight
    #         if dt is None:
    #             dt = datetime.today().replace(hour=0, minute=0, second=0)

    #         # vals = [
    #         #     r.get("kwh_imp","0"), r.get("kwh_exp","0"),
    #         #     r.get("kvarh_q1","0"), r.get("kvarh_q2","0"), r.get("kvarh_q3","0"), r.get("kvarh_q4","0"),
    #         #     r.get("kvah_imp","0"), r.get("kvah_exp","0"), r.get("net_kwh","0"),
    #         #     r.get("volt_r","0"), r.get("volt_y","0"), r.get("volt_b","0"),
    #         #     r.get("cur_ir","0"), r.get("cur_iy","0"), r.get("cur_ib","0"),
    #         #     r.get("freq","0"),
    #         # ]
    #         vals = [
    #             r.get("kwh_imp","0"), r.get("kwh_exp","0"),
    #             r.get("kvarh_q1","0"), r.get("kvarh_q2","0"), r.get("kvarh_q3","0"), r.get("kvarh_q4","0"),
    #             r.get("kvah_imp","0"), r.get("net_kwh","0"), 
    #             r.get("volt_r","0"), r.get("volt_y","0"), r.get("volt_b","0"),
    #             r.get("cur_ir","0"), r.get("cur_iy","0"), r.get("cur_ib","0"),
    #             r.get("freq","0"),
    #         ]

    #         f.write(_ls_data_line(dt, [str(x) for x in vals]) + "\n")
    with path.open("w", encoding="utf-8", errors="ignore") as f:
        f.write(f_header1 + "\n")
        f.write(f_header2)

        for r in rows:
            tstr = r.get("TIME", "00:00")
            row_date_str = r.get("DATE", None)
            dt = None

            # Parse row DATE if available
            if row_date_str:
                for fmt in ("%d.%m.%Y %H:%M:%S", "%d.%m.%Y %H:%M"):
                    try:
                        dt = datetime.strptime(f"{row_date_str} {tstr}", fmt)
                        break
                    except Exception:
                        continue

            # Fallback to file_date
            if dt is None and file_date:
                for fmt in ("%H:%M:%S", "%H:%M"):
                    try:
                        t = datetime.strptime(tstr.strip(), fmt)
                        dt = file_date.replace(hour=t.hour, minute=t.minute, second=getattr(t, "second", 0))
                        break
                    except Exception:
                        continue

            # Final fallback to midnight
            if dt is None:
                dt = datetime.today().replace(hour=0, minute=0, second=0)

            # Extract values
            kwh_import = r.get("kwh_imp", "0")
            kwh_export = r.get("kwh_exp", "0")
            kvarh_q1 = r.get("kvarh_q1", "0")
            kvarh_q2 = r.get("kvarh_q2", "0")
            kvarh_q3 = r.get("kvarh_q3", "0")
            kvarh_q4 = r.get("kvarh_q4", "0")
            kvah_import = r.get("kvah_imp", "0")
            net_energy = r.get("net_kwh", "0")
            v1 = r.get("volt_r", "0")
            v2 = r.get("volt_y", "0")
            v3 = r.get("volt_b", "0")
            i1 = r.get("cur_ir", "0")
            i2 = r.get("cur_iy", "0")
            i3 = r.get("cur_ib", "0")
            freq = r.get("freq", "0")
            has_all_reactive_fields = (
                "cum_react_lo_imp" in r and
                "cum_react_lo_exp" in r and
                "cum_react_hi_imp" in r and
                "cum_react_hi_exp" in r
            )

            if has_all_reactive_fields:
                # Values available → 4 values + 4 commas
                cum_react_lo_imp = r.get("cum_react_lo_imp",0)
                cum_react_lo_exp = r.get("cum_react_lo_exp",0)
                cum_react_hi_imp = r.get("cum_react_hi_imp",0)
                cum_react_hi_exp = r.get("cum_react_hi_exp",0)
                reactive_part = "%s,%s,%s,%s,,,," % (
                    cum_react_lo_imp,
                    cum_react_lo_exp,
                    cum_react_hi_imp,
                    cum_react_hi_exp
                )
            else:
                # Columns NOT present → 8 commas
                reactive_part = ",,,,,,,"
            
# cum_react_lo_imp	cum_react_lo_exp	cum_react_hi_imp	cum_react_hi_exp
            # Build LS line in the exact format
            hourStr = [str(dt.hour).zfill(2), str(dt.minute).zfill(2)]
            dateStr = [str(dt.day).zfill(2), str(dt.month).zfill(2), str(dt.year)]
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
                reactive_part,       # INSERTED HERE
                v1, v2, v3,
                i1, i2, i3,
                freq)

            # Write the line
            f.write(ls_str)



# MIDNIGHT -> TCS
_MID_IN_COLS = ["DATE","kwh_imp","kwh_exp","kvarh_q1","kvarh_q4","kvarh_q2","kvarh_q3","kvah_imp","kvah_exp","react_enhi","react_enlo"]
_MID_OUT_COLS = ["kWh_imp","kWh_exp","kVArh_q1","kVArh_q2","kVArh_q3","kVArh_q4","kVAh_imp","kVAh_exp","kVArh_hi","kVArh_lo"]

# def write_midnight(path: Path, headers: List[str], rows: List[Dict[str,str]]):
#     path.parent.mkdir(parents=True, exist_ok=True)
#     with path.open("w", encoding="utf-8") as f:
#         f.write(_fw_header_line() + "\n")
#         f.write(_frame_header("DCU_MIDN_31", _MID_OUT_COLS) + "\n")
#         for r in rows:
#             d = r.get("DATE","").strip()
#             dt = None
#             for fmt in ("%Y_%m_%d", "%d_%m_%Y"):
#                 try:
#                     dt = datetime.strptime(d, fmt).replace(hour=0, minute=0, second=0)
#                     break
#                 except Exception:
#                     continue
#             if dt is None:
#                 dt = datetime.today().replace(hour=0, minute=0, second=0)
#             vals = [
#                 r.get("kwh_imp","0"), r.get("kwh_exp","0"),
#                 r.get("kvarh_q1","0"), r.get("kvarh_q2","0"), r.get("kvarh_q3","0"), r.get("kvarh_q4","0"),
#                 r.get("kvah_imp","0"), r.get("kvah_exp","0"),
#                 r.get("react_enhi","0"), r.get("react_enlo","0"),
#             ]
#             f.write(_data_line(dt, [str(x) for x in vals]) + "\n")

#Midinght file total -13 parameters
def write_midnight(path: Path, headers: List[str], rows: List[Dict[str,str]], meter_info: dict = None):
    """
    Write midnight file with custom headers.
    meter_info: optional dict with keys like DCU_ID, slaveId, met_manf, meterTypeStr, pt_ratio, ct_ratio, met_ser, met_fw
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    now = datetime.now()

    # Header line 1
    f_header1 = f"#fw cmsdcu_amr_001-0.0.1-0001 ({now.strftime('%b %d %Y %H:%M:%S')})"

    # Header line 2 (custom frame header)
    if meter_info:
        DCU_ID = meter_info.get("DCU_ID", "DCU_UNKNOWN")
        slaveId = meter_info.get("slaveId", "METER_UNKNOWN")
        met_manf = meter_info.get("met_manf", "")
        meterTypeStr = meter_info.get("meterTypeStr", "")
        pt_ratio = meter_info.get("pt_ratio", "1.0")
        ct_ratio = meter_info.get("ct_ratio", "1.0")
        new_pt = pt_ratio.split('.')
        pt_ratio = "{}.{}".format(new_pt[0], new_pt[1][0])
        new_ct = ct_ratio.split('.')
        ct_ratio = "{}.{}".format(new_ct[0], new_ct[1][0])
        met_ser = meter_info.get("met_ser", "")
        met_fw = meter_info.get("met_fw", "")
    else:
        DCU_ID = "DCU_UNKNOWN"
        slaveId = "METER_UNKNOWN"
        met_manf = ""
        meterTypeStr = ""
        pt_ratio = "1.0"
        ct_ratio = "1.0"
        met_ser = ""
        met_fw = ""

    f_header2 = f"{now.strftime('%H:%M:%S %d.%m.%Y')},DCU_MIDN_31,OK,{DCU_ID},,,node{slaveId},{met_manf},{meterTypeStr},{pt_ratio},{ct_ratio},,{met_ser},,{met_fw},INDIA LN 6,DLMS,{slaveId},{now.strftime('%H:%M:%S %d.%m.%Y')},14,kWh(fun_I),kWh(fun_E),kVAh(I),kVAh(E),kVArh_hi,kVArh_lo,kVArh_q1,kVArh_q2,kVArh_q3,kVArh_q4,,,0x54ea"

    with path.open("w", encoding="utf-8",errors="ignore") as f:
        f.write(f_header1 + "\n")
        f.write(f_header2 + "\n")

        for r in rows:
            d = r.get("DATE","").strip()
            dt = None
            for fmt in ("%Y_%m_%d", "%d_%m_%Y"):
                try:
                    dt = datetime.strptime(d, fmt).replace(hour=0, minute=0, second=0)
                    break
                except Exception:
                    continue
            if dt is None:
                dt = datetime.today().replace(hour=0, minute=0, second=0)
            vals = [
                r.get("kwh_imp","0"), r.get("kwh_exp","0"),
                r.get("kvah_imp","0"), r.get("kvah_exp","0"),
                r.get("react_enhi","0"), r.get("react_enlo","0"),
                r.get("kvarh_q1","0"), r.get("kvarh_q2","0"), r.get("kvarh_q3","0"), r.get("kvarh_q4","0"),
                r.get("net_react_enhi",0), r.get("net_react_enlo",0)
                ]
            f.write(_data_line(dt, [str(x) for x in vals]) + "\n")

# EVENTS -> TCS
_EVT_OUT_COLS = ["event_code"]

def _parse_event_time(s: str) -> datetime:
    for fmt in ("%d/%m/%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S", "%d-%m-%Y %H:%M:%S"):
        try:
            return datetime.strptime(s.strip(), fmt)
        except Exception:
            pass
    return datetime.now()

def write_events(path: Path, headers: List[str], rows: List[Dict[str,str]]):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8",errors="ignore") as f:
        f.write(_fw_header_line() + "\n")
        f.write(_frame_header("DCU_EVENT_31", _EVT_OUT_COLS) + "\n")
        for r in rows:
            dt = _parse_event_time(r.get("EVENT_TIME",""))
            vals = [r.get("EVENT_CODE","")]
            f.write(_data_line(dt, [str(x) for x in vals]) + "\n")

# NAMEPLATE -> TCS
_NAMEPLATE_OUT_COLS = ["serial","manf","fw","meter_type","ct_ratio","pt_ratio","block_per","dcu_ts","meter_ts","dcu_loc"]

def write_nameplate(path: Path, headers: List[str], rows: List[Dict[str,str]]):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8",errors="ignore") as f:
        f.write(_fw_header_line() + "\n")
        f.write(_frame_header("DCU_NAMEPLATE_31", _NAMEPLATE_OUT_COLS) + "\n")
        for r in rows:
            vals = [
                r.get("METER_SERIAL",""), r.get("MANF_NAME",""), r.get("FW_VERSION",""), r.get("METER_TYPE",""),
                r.get("CT_RATIO",""), r.get("PT_RATIO",""), r.get("BLOCK_PER",""),
                r.get("DCU_TIMESTAMP",""), r.get("METER_TIMESTAMP",""), r.get("DCU_LOC",""),
            ]
            tsraw = r.get("DCU_TIMESTAMP") or r.get("METER_TIMESTAMP") or ""
            dt = None
            for fmt in ("%H:%M:%S %d.%m.%Y", "%Y-%m-%d %H:%M:%S"):
                try:
                    dt = datetime.strptime(tsraw.strip(), fmt)
                    break
                except Exception:
                    pass
            if dt is None:
                dt = datetime.now()
            f.write(_data_line(dt, [str(x) for x in vals]) + "\n")
