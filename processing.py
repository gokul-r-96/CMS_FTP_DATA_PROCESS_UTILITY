import logging, threading
import sys
import sqlite3
import pandas as pd
import openpyxl
import subprocess
import os
import re
import time #gokul added
import shutil
import socket, json
from validate import validate_midnight_files,validate_midnight_params,validate_midnight_params_od,validate_midnight_files_od
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date
from pathlib import Path
from typing import List
# from monitor import init_db, start_run, end_run, rollup_daily_stats, upsert_scalar
from ioformats import detect_file_type, stable_enough, move_atomic, extract_if_needed, parse_ls, parse_midnight, parse_inst, parse_events, parse_nameplate, write_ls, write_midnight, write_events, write_csv, parse_csv_lines 
from validate import validate_ls_blocks, dedupe_and_monotonic
from report import generate_daily_report
from datetime import datetime
from datetime import timedelta
from cryptography.fernet import Fernet  # if you are using Fernet for encrypt/decrypt
from concurrent.futures import ThreadPoolExecutor, as_completed
from ioformats import FILETYPE_PATTERNS
from validate import full_ls_validation,validate_ls_params,full_ls_validation_od
# from monitor import update_meter_status
from monitor import queue_ls_last_entry,queue_update_meter_status,queue_update_meter_status_report
from monitor import init_db
from monitor import start_db_writer, db_queue 
from ls_functions import rename_ls_file,append_new_today_rows,remove_today_data,get_existing_timestamps
from monitor import files_processed_details
from ls_functions import merge_ls_file_data
from monitor import total_files_processed_details,update_single_column, flush_db_queue,increment_processed_files,increment_total_files


first_run = True
log = logging.getLogger(__name__)

secret_key = b'QjbPBF0QgrZM6MXSVwTJZzDSnvtENYgX6t_f0Unx1YU='
cipher_suite = Fernet(secret_key)

#udp related stuffs
UDP_IP = "127.0.0.1"   # or the IP of your Flask backend if different
UDP_PORT = 11501       # must match the port bound in app.py


# ----------------- Dynamic Base Path Detection -----------------
# Detect the base folder where this service is running (.py or .exe)
if getattr(sys, 'frozen', False):
    BASE_DIR = os.path.dirname(sys.executable)   # When compiled as .exe
else:
    BASE_DIR = os.path.dirname(os.path.abspath(__file__))  # When running as .py

# Define key folders relative to BASE_DIR
DEFAULT_DATABASE_DIR = os.path.join(BASE_DIR, "database")
DEFAULT_ARCHIVE_DIR = os.path.join(BASE_DIR, "archive_dir")



# Ensure they exist
os.makedirs(DEFAULT_DATABASE_DIR, exist_ok=True)
os.makedirs(DEFAULT_ARCHIVE_DIR, exist_ok=True)

print(f"[INIT] Base directory set to: {BASE_DIR}")
print(f"[INIT] Database dir: {DEFAULT_DATABASE_DIR}")
print(f"[INIT] Archive dir: {DEFAULT_ARCHIVE_DIR}")



def send_udp_message(msg, message_type="ONLINE"):
    """
    Send a UDP JSON message to the Flask UDP listener.
    message_type can be 'ONLINE' or 'HEALTH'.
    process_id is fixed as 1.
    """
    try:
        data = {
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "process_id": 1,
            "message_type": message_type,
            "message": msg
        }

        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.sendto(json.dumps(data).encode(), (UDP_IP, UDP_PORT))
        sock.close()

        print(f"[UDP SENT] {data}")
    except Exception as e:
        print(f"[UDP ERROR] {e}")

class Service:
    def __init__(self, cfg):
        self.start_time = datetime.now()
        self.cfg = cfg
        self.stop_ev = threading.Event()
        # self.db_path = Path(self.cfg['directories']['database_dir']) / 'ftp_monitor.db'
        db_dir = self.cfg['directories'].get('database_dir', '').strip()
        archive_dir = self.cfg['directories'].get('archive_dir', '').strip()

        # Fallback to defaults if not set
        if not db_dir:
            db_dir = DEFAULT_DATABASE_DIR
        if not archive_dir:
            archive_dir = DEFAULT_ARCHIVE_DIR

        # Ensure directories exist
        os.makedirs(db_dir, exist_ok=True)
        os.makedirs(archive_dir, exist_ok=True)

        # Store back into config for reference
        self.cfg['directories']['database_dir'] = db_dir
        self.cfg['directories']['archive_dir'] = archive_dir

        # Build database path and initialize DB
        self.db_path = Path(db_dir) / 'ftp_monitor.db'
        init_db(self.db_path)
        log.info(f"Database dir: {db_dir}")
        log.info(f"Archive dir:  {archive_dir}")
        self.db_writer = start_db_writer(self.db_path)
        self.dcu_stats = {}  # store per-DCU and grand totals
        self.first_run = True # variable to decide to execute the process for the first time to generate new concatenate files..!! 16/10/2025 --gokul
        self.live_monitor_stop_event = threading.Event()
        self.live_monitor_thread = None


    def stop(self):
        self.stop_ev.set()

    def _scan_source(self) -> List[Path]:
        src = Path(self.cfg['directories']['source_dir'])
        settle = int(self.cfg['scheduler'].get('settle_seconds', '3'))
        files = []
        for p in src.glob('**/*'):
            if p.is_file():
                try:
                    if stable_enough(p, settle):
                        files.append(p)
                except Exception:
                    continue
        files.sort(key=lambda f: [
            (0, int(x)) if x.isdigit() else (1, x.lower()) 
            for x in re.findall(r'\d+|\D+', f.name)
        ])
        # for f in files:
        #     print(f)
        # exit(0)
        return files
        # return sorted(files)

    def _to_work(self, f: Path) -> Path:
        # Directly return the original path without moving
        return f

    def _decrypt_source(self, folders: List[Path]):
        """Decrypt only the specified folders (per meter or per DCU)."""
        if not self.cfg["decrypt"]["enabled"]:
            log.info("Decryption is disabled.")
            return

        # ccrypt = r"D:/dcu_utility_win_bundle_with_tcs_plus_main_config/secrets/ccrypt.exe"
        if getattr(sys, 'frozen', False):
            BASE_DIR = Path(sys.executable).parent
            # Handle service temp path issue
            if "Temp" in str(BASE_DIR) and "_MEI" in str(BASE_DIR):
                exe_real = Path(sys.executable)
                BASE_DIR = exe_real.parent
                print(f"[INFO] Adjusted BASE_DIR to {BASE_DIR}")
        else:
            BASE_DIR = Path(__file__).resolve().parent


        # --- Load config values ---
        ccrypt_cfg = self.cfg['decrypt'].get('ccrypt_path', 'secrets/ccrypt.exe').strip()
        passfile_cfg = self.cfg['decrypt'].get('passfile', 'secrets/passkey').strip()

        # --- Resolve absolute/relative paths properly ---
        if os.path.isabs(ccrypt_cfg):
            ccrypt = Path(ccrypt_cfg)
        else:
            ccrypt = BASE_DIR / ccrypt_cfg

        if os.path.isabs(passfile_cfg):
            passfile_path = Path(passfile_cfg)
        else:
            passfile_path = BASE_DIR / passfile_cfg

        # --- Log resolved paths ---
        log.info(f"ccrypt path:  {ccrypt}")
        log.info(f"passfile:     {passfile_path}")

        # --- Validate files ---
        if not ccrypt.exists():
            log.warning(f"[WARN] ccrypt.exe not found at {ccrypt}")
        if not passfile_path.exists():
            log.warning(f"[WARN] passkey file not found at {passfile_path}")

        # --- Read the passkey ---
        try:
            with passfile_path.open("r") as fd:
                file_key = fd.read().strip()
        except FileNotFoundError:
            log.error(f"[ERROR] Passkey file missing: {passfile_path}")
            file_key = None

        if len(file_key) > 32 and not file_key.startswith("CMS:"):
            decrypted_passkey = cipher_suite.decrypt(file_key.encode("utf-8"))
            CCRYPT_PASS = decrypted_passkey.decode("utf-8")
        elif file_key.startswith("CMS:"):
            encrypted_password = cipher_suite.encrypt(file_key[4:].encode("utf-8"))
            CCRYPT_PASS = file_key[4:]
            with passfile_path.open("wb") as fd:
                fd.write(encrypted_password)
        else:
            log.warning("Invalid passkey format, using as is.")
            CCRYPT_PASS = file_key

        log.info(f"CCRYPT_PASS: {CCRYPT_PASS}")

        for folder in folders:
            if not folder.exists():
                continue
            for root, _, files in os.walk(folder):
                for file in files:
                    file_path = os.path.join(root, file)
                    try:
                        if file.endswith("tgz.cpt") or file.endswith(".cpt"):
                            log.info(f"Decrypting {file_path}")
                            subprocess.run([ccrypt, "-f", "-K", CCRYPT_PASS, "-d", file_path], check=True)
                            if file.endswith("tgz.cpt"):
                                dec_file = file_path.replace(".cpt", "")
                                if dec_file.endswith(".tgz"):
                                    self._extract_tgz(dec_file, root)
                    except subprocess.CalledProcessError as e:
                        log.error(f"Decryption failed for {file_path}: {e}")

    def _extract_tgz(self, tgz_file: str, dest_dir: str) -> bool:
        import tarfile
        try:
            with tarfile.open(tgz_file, "r:gz") as tar:
                tar.extractall(dest_dir)
            return True
        except Exception as e:
            log.error(f"Extraction failed for {tgz_file}: {e}")
            return False

    def _derive_ids(self, folder_or_file: Path):
        parts = folder_or_file.parts
        dcu = 'DCU_UNKNOWN'
        meter = 'METER_UNKNOWN'
        if len(parts) >= 3:
            dcu = parts[-2]
            meter = parts[-1]
            # if meter.startswith("M"):
            #     meter = meter[1:]
        return dcu, meter
    
    def _derive_ids_od(self, folder_or_file: Path):
        parts = folder_or_file.parts
        dcu = 'DCU_UNKNOWN'
        meter = 'METER_UNKNOWN'

        if len(parts) >= 3:
            dcu = parts[-3]
            meter = parts[-2]

            # If current folder is 'od', shift one level up
            if parts[-1].lower() == "od":
                if len(parts) >= 4:
                    dcu = parts[-3]
                    meter = parts[-2]

        return dcu, meter

    def read_nameplate(self, nameplate_path: Path) -> dict:
        if not nameplate_path.exists():
            raise FileNotFoundError(f"{nameplate_path} does not exist")
        with nameplate_path.open("r", encoding="utf-8") as f:
            lines = f.readlines()
        if len(lines) < 2:
            raise ValueError(f"Not enough lines in {nameplate_path}")
        values = lines[1].strip().split('\t')
        if len(values) < 10:
            raise ValueError(f"Not enough values in the second line of {nameplate_path}")
        met_ser = values[0].replace(" ", "")
        met_manf = values[1].strip()
        met_fw = values[2].strip()
        met_type_val = int(values[3])
        ct_ratio = values[4].strip()
        pt_ratio = values[5].strip()
        block_int = int(values[6]) if values[6] else 15
        dcu_ts = values[7].strip()
        met_ts = values[8].strip()
        DCU_ID = values[9].strip()
        meter_type_map = {
            0: "(3ph-3W) HT CT PT",
            1: "(3ph-4W)",
            2: "(3ph-4W) HT PT/CT",
            3: "(3ph-3W) LT PT",
            4: "(3ph-4W) WC",
            5: "(1ph-2W)",
            6: "Smart(1ph-2W)",
            7: "Smart(3ph-4W)",
            8: "Smart(3ph-4W) LT CT",
            9: "Smart(3ph-3W) HT CT",
            10: "Smart(3ph-4W) HT CT"
        }
        meterTypeStr = meter_type_map.get(met_type_val, str(met_type_val))
        # Here for an od folder the location d:\gokul\raw_data\pg_arctic\M1\od
        if nameplate_path.parent.name.lower() == "od":
            folder_name = nameplate_path.parent.parent.name  # Go one level up (meter folder)
        else:
            folder_name = nameplate_path.parent.name

        slaveId = folder_name.split("M")[-1]  

        return {
            "met_ser": met_ser,
            "met_manf": met_manf,
            "met_fw": met_fw,
            "met_type_val": met_type_val,
            "meterTypeStr": meterTypeStr,
            "ct_ratio": ct_ratio,
            "pt_ratio": pt_ratio,
            "block_int": block_int,
            "dcu_ts": dcu_ts,
            "met_ts": met_ts,
            "DCU_ID": DCU_ID,
            "slaveId": slaveId
        }

    def ls_file_date(self, f: Path):
        try:
            return datetime.strptime(f.stem, "%d_%m_%Y")
        except Exception:
            return datetime.min


    def process_od_folder(self, folder: Path):
        dcu, meter = self._derive_ids_od(folder)
        log.info(f"Processing folder: {folder}")
        #----------Adding decryption in processing each folder------------#
        start_decrypt = time.time()
        if self.cfg["decrypt"]["enabled"]:
            self._decrypt_source([folder])
        decrypt_time = time.time() - start_decrypt
        
        #-----------------------------------------------------------------#
        # qd = Path(self.cfg['directories']['quarantine_dir']) / dcu / meter
        # qd.mkdir(parents=True, exist_ok=True)
        # produced = 0
        nameplate_path = folder / "nameplate.txt"
        meter_info = None
        block_interval = 15
        if nameplate_path.exists():
            try:
                meter_info = self.read_nameplate(nameplate_path)
                block_interval = meter_info.get("block_int", 15)
            except Exception as e:
                log.warning("Failed to read nameplate: %s", e)

        # DCU_loc = (meter_info["DCU_ID"].replace(" ", "_") if meter_info else dcu.replace(" ", "_"))
        print(f"**********************************************{dcu}*********************************")
        DCU_loc = meter_info["DCU_ID"] if meter_info else dcu
        dest_root = Path(self.cfg['directories']['dest_dir'])/DCU_loc
        met_ser = meter_info.get("met_ser","12345")
        org_meter_name = meter
        meter_folder_name = meter
        if meter_folder_name.startswith("M"):
            meter_folder_name = meter_folder_name[1:]
        dest_folder = dest_root / meter_folder_name / "od"
        dest_folder.mkdir(parents=True, exist_ok=True)
        # location = meter_info["DCU_ID"].replace(" ", "_") if meter_info else dcu
        location = meter_info["DCU_ID"] if meter_info else dcu


        backup_folder = Path(self.cfg['directories']['archive_dir']) / dcu / org_meter_name / "od"
        backup_folder.mkdir(parents=True,exist_ok=True)
        last_file_date = None
        last_file_name = None
        # last_block_time = None  # for DB
        # last_ls_block = None
        # last_ls_block_processed_time = None
        # start_ls = time.time()
        # ls_time = 0
        # ls_count = 0
        # ls_fail_count = 0
        # mid_fail_count = 0

        send_udp_message(f"OD File Processing started for the DCU {location} for the meter {meter}", "ONLINE")
        send_udp_message("Processing started", "HEALTH")
        ls_files_count = sorted(
                (f for f in folder.iterdir() if f.is_file() and re.match(r"^\d{2}_\d{2}_\d{4}$", f.stem)),
                key=self.ls_file_date
            )
        ls_count = len(ls_files_count)
        #IF-CONDITION
        # if (self.first_run and concat_files) or (self.first_run) or (self.first_run == False and len(ls_files_count)>20) :
        today = datetime.today().date()
        yesterday = today - timedelta(days=1)
        log.info(f"---->OD FOLDER PROCESSING<----Process all the ls files and generate a new concatenate file for this {org_meter_name}!!!")
        ls_files = sorted(
            (f for f in folder.iterdir() if f.is_file() and re.match(r"^\d{2}_\d{2}_\d{4}$", f.stem)),
            key=self.ls_file_date)

        all_ls_rows = []
        all_ls_times = []
        headers = None
        

        required_ls_params = [
                "TIME", "kwh_imp", "kwh_exp", "kvarh_q1", "kvarh_q2",
                "kvarh_q3", "kvarh_q4", "kvah_imp", "net_kwh",
                "cur_ir", "cur_iy", "cur_ib", "volt_r", "volt_y", "volt_b", "freq","cum_react_lo_imp","cum_react_lo_exp","cum_react_hi_imp","cum_react_hi_exp"
            ]

        for f in ls_files:
            hdr, rows = parse_ls(f)
            # if not validate_ls_params(hdr, location, dcu, org_meter_name,met_ser, f.stem, required_ls_params):
            #     log.error(f"[LS_VALIDATION] Header invalid in {f.name}, skipping this file")
            #     ls_fail_count += 1
            #     continue

            if not headers:
                headers = hdr

            try:
                file_date = datetime.strptime(f.stem, "%d_%m_%Y")
                last_file_date = file_date
                last_file_name = f.stem
                file_date_str = file_date.strftime("%d.%m.%Y")
            except Exception:
                file_date_str = f.stem

            for r in rows:
                r['DATE'] = file_date_str

            valid_rows = full_ls_validation_od(
                    rows,
                    timestamp_col="TIME",
                    block_interval=block_interval,
                    dcu_loc=location,
                    dcu=dcu,
                    meter=org_meter_name,
                    meter_ser = met_ser,
                    ls_file=f.stem
                )

            for r in valid_rows:
                tstr = r.get("TIME", "00:00")
                try:
                    row_dt = datetime.strptime(f"{file_date_str} {tstr}", "%d.%m.%Y %H:%M")
                except Exception:
                    continue
                all_ls_times.append(row_dt)
                all_ls_rows.append(r)

            # Update LS last-entry table
            if valid_rows:
                last_row = valid_rows[-1]
                last_row_dt = datetime.strptime(f"{file_date_str} " + last_row.get("TIME", "00:00"), "%d.%m.%Y %H:%M")
                last_ls_time = last_row_dt.strftime("%H:%M")
                last_ls_processed_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                # queue_ls_last_entry(location, meter, org_meter_name, met_ser, f.stem, last_ls_time, last_ls_processed_time)

                # --- Move processed file to backup ---
                try:
                    expected_rows = int((24 * 60) / block_interval)
                    file_date = datetime.strptime(f.stem, "%d_%m_%Y").date()
                    # if len(valid_rows) >= expected_rows:  # use >= in case of one extra header row
                    #     backup_folder.mkdir(parents=True, exist_ok=True)
                    #     shutil.move(str(f), str(backup_folder / f.name))
                    #     log.info(f"[LS] Moved {f.name} to backup folder.")
                    # else:
                    #     log.info(f"[LS] {f.name} not fully processed yet ({len(valid_rows)}/{expected_rows} rows).")
                    if(len(valid_rows)< expected_rows):
                        if file_date == yesterday or file_date == today:
                            log.info(f"[LS] {f.name} not fully processed yet ({len(valid_rows)}/{expected_rows} rows).")
                        else:
                            backup_folder.mkdir(parents=True, exist_ok=True)
                            shutil.move(str(f), str(backup_folder / f.name))
                            log.info(f"[LS] Moved {f.name} to backup folder.")
                    else:
                        backup_folder.mkdir(parents=True, exist_ok=True)
                        shutil.move(str(f), str(backup_folder / f.name))
                        log.info(f"[LS] Moved {f.name} to backup folder.")
                except Exception as e:
                    log.exception(f"[LS] Failed to move {f.name} to backup: {e}")



        if all_ls_rows:
            if all_ls_times:
                last_row_dt = max(all_ls_times)
                last_ls_block = last_row_dt.strftime("%H:%M")
                timestamp_str = last_row_dt.strftime("%Y%m%d%H%M%S")
            else:
                timestamp_str = last_file_date.strftime("%Y%m%d%H%M%S") if last_file_date else datetime.now().strftime("%Y%m%d%H%M%S")

            pattern = f"{location}_{meter_folder_name}_*.dcu"
            for old_file in dest_folder.glob(pattern):
                old_file.unlink()

            out_file = dest_folder / f"{location}_{meter_folder_name}_{timestamp_str}.dcu"
            write_ls(out_file, headers, all_ls_rows, meter_info=meter_info)
            # last_ls_block_processed_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        
        log.info(f"Parsing Midinight files for the meter {org_meter_name}")
        REQUIRED_PARAMS = [
            "DATE","kwh_imp","kwh_exp","kvah_imp","kvah_exp",
            "react_enhi","react_enlo","kvarh_q1","kvarh_q2","kvarh_q3","kvarh_q4","net_react_enhi","net_react_enlo"]
        mid_file = folder / "midNightData.txt"
        start_mid = time.time()
        mid_time = 0
        mid_count = 1 if mid_file.exists() else 0
        last_midnight_time = None
        last_midnight_processed_time = None
        
        if mid_file.exists():
            now = datetime.now()
            log.info(f"Midnight File Exists!!!")
            hdr, rows = parse_midnight(mid_file)
            # hdr = [h.strip() for h in hdr if h and str(h).strip().lower() != 'none']
            if not validate_midnight_params_od(hdr, dcu_loc=location, dcu=dcu, meter=meter_folder_name,meter_ser=met_ser, required_params=REQUIRED_PARAMS):
                logging.info(f"[MIDNIGHT] Skipping {mid_file.name} due to missing parameter(s)")
                mid_fail_count = 1
            # valid_rows, invalid_rows = validate_midnight_files(rows, date_col="DATE")
            else:

                valid_rows, invalid_rows = validate_midnight_files_od(rows, date_col="DATE",
                                                    dcu_loc=location, dcu=meter,  meter=org_meter_name ,meter_ser=met_ser)
                # Proceed only with valid rows
                # print(valid_rows)
                if valid_rows:
                    # --- Get timestamp from the last valid row ---
                    last_row = valid_rows[-1]
                    # print(last_row)
                    last_time_str = last_row.get("DATE", "0")
                    print(last_time_str)
                    try:
                        # Convert to full datetime using file’s date (from filename)
                        last_midnight_time = last_time_str
                    except Exception:
                        last_midnight_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")  # fallback
                    print("last midnight time", last_midnight_time)
                    # --- Write midnight file ---
                    out_mid = dest_folder / f"{location}_{meter_folder_name}_{now.strftime('%Y_%m')}_midnight.dcu"
                    write_midnight(out_mid, hdr, valid_rows, meter_info=meter_info)

        else:
            log.exception(f"Midnight File not exists for this meter {org_meter_name}-->File is Missing!!!")


    def _process_folder(self, folder: Path):
        # log.info(f"In Process Folder Begin : {folder} {run_id}")
        dcu, meter = self._derive_ids(folder)
        log.info(f"Processing folder: {folder}")

         # STEP 1 — Skip OD folders themselves
        if folder.name.upper() == "OD":
            log.info(f"Skipping OD subfolder: {folder}")
            return

        #----------Adding decryption in processing each folder------------#
        start_decrypt = time.time()
        if self.cfg["decrypt"]["enabled"]:
            self._decrypt_source([folder])
        decrypt_time = time.time() - start_decrypt
        
        #-----------------------------------------------------------------#
        # qd = Path(self.cfg['directories']['quarantine_dir']) / dcu / meter
        # qd.mkdir(parents=True, exist_ok=True)
        # produced = 0
        nameplate_path = folder / "nameplate.txt"
        meter_info = None
        block_interval = 15
        if nameplate_path.exists():
            try:
                meter_info = self.read_nameplate(nameplate_path)
                block_interval = meter_info.get("block_int", 15)
            except Exception as e:
                log.warning("Failed to read nameplate: %s", e)

        # DCU_loc = (meter_info["DCU_ID"].replace(" ", "_") if meter_info else dcu.replace(" ", "_"))
        print(f"**********************************************{dcu}*********************************")
        DCU_loc = meter_info["DCU_ID"] if meter_info else dcu
        dest_root = Path(self.cfg['directories']['dest_dir'])/DCU_loc
        met_ser = meter_info.get("met_ser","12345")
        org_meter_name = folder.name
        meter_folder_name = folder.name
        if meter_folder_name.startswith("M"):
            meter_folder_name = meter_folder_name[1:]
        dest_folder = dest_root / meter_folder_name
        dest_folder.mkdir(parents=True, exist_ok=True)
        # location = meter_info["DCU_ID"].replace(" ", "_") if meter_info else dcu
        location = meter_info["DCU_ID"] if meter_info else dcu


        backup_folder = Path(self.cfg['directories']['archive_dir'])  / dcu / meter 
        backup_folder.mkdir(parents=True,exist_ok=True)
        last_file_date = None
        last_file_name = None
        # last_block_time = None  # for DB
        last_ls_block = None
        last_ls_block_processed_time = None
        start_ls = time.time()
        ls_time = 0
        ls_count = 0
        ls_fail_count = 0
        mid_fail_count = 0

        #od Files processing 
        #-------------------------------><----------------------------------------#
        od_dir = folder / "od"
        if od_dir.exists() and od_dir.is_dir():
            # Collect only LS and Midnight files
            od_files = [
                f for f in od_dir.iterdir()
                if f.is_file() and (
                    re.match(r"^\d{2}_\d{2}_\d{4}$", f.stem) or
                    f.name.lower() == "midnightdata.txt"
                )
            ]

            if od_files:
                log.info(f"OD folder detected inside {folder} with {len(od_files)} LS/MID files")
                self.process_od_folder(od_dir)  # Only process if LS/MID present
            else:
                log.info(f"OD folder exists but has no LS or MID files: {od_dir}")
        
        #--------------------------------><---------------------------------------#

        send_udp_message(f"Processing started for the DCU={location},Meter={org_meter_name}  ", "ONLINE")
        send_udp_message("Processing started", "HEALTH")
        ls_files_count = sorted(
                (f for f in folder.iterdir() if f.is_file() and re.match(r"^\d{2}_\d{2}_\d{4}$", f.stem)),
                key=self.ls_file_date
            )
        ls_count = len(ls_files_count)
        # concat_files = list(dest_folder.glob(f"{location}_{meter_folder_name}_*.dcu"))
        concat_files = [f for f in dest_folder.glob(f"{location}_{meter_folder_name}_*.dcu") if re.match(rf".*_\d+\.dcu$", f.name)]

        #IF-CONDITION
        # if (self.first_run and concat_files) or (self.first_run) or (self.first_run == False and len(ls_files_count)>20) :
        last_row = []
        if not concat_files :
            today = datetime.today().date()
            yesterday = today - timedelta(days=1)
            log.info(f"Oh!!! This is the first run...Process all the ls files and generate a new concatenate file for this {org_meter_name}!!!")
            ls_files = sorted(
                (f for f in folder.iterdir() if f.is_file() and re.match(r"^\d{2}_\d{2}_\d{4}$", f.stem)),
                key=self.ls_file_date)

            all_ls_rows = []
            all_ls_times = []
            headers = None
            

            required_ls_params = [
                "TIME", "kwh_imp", "kwh_exp", "kvarh_q1", "kvarh_q2",
                "kvarh_q3", "kvarh_q4", "kvah_imp", "net_kwh",
                "cur_ir", "cur_iy", "cur_ib", "volt_r", "volt_y", "volt_b", "freq"
            ]

            for f in ls_files:
                hdr, rows = parse_ls(f)
                if not validate_ls_params(hdr, location, dcu, org_meter_name,met_ser, f.stem, required_ls_params):
                    log.error(f"[LS_VALIDATION] Header invalid in {f.name}, skipping this file")
                    ls_fail_count += 1
                    continue

                if not headers:
                    headers = hdr

                try:
                    file_date = datetime.strptime(f.stem, "%d_%m_%Y")
                    last_file_date = file_date
                    last_file_name = f.stem
                    file_date_str = file_date.strftime("%d.%m.%Y")
                except Exception:
                    file_date_str = f.stem

                for r in rows:
                    r['DATE'] = file_date_str

                valid_rows = full_ls_validation(
                        rows,
                        timestamp_col="TIME",
                        block_interval=block_interval,
                        dcu_loc=location,
                        dcu=dcu,
                        meter=org_meter_name,
                        meter_ser = met_ser,
                        ls_file=f.stem
                    )

                for r in valid_rows:
                    tstr = r.get("TIME", "00:00")
                    try:
                        row_dt = datetime.strptime(f"{file_date_str} {tstr}", "%d.%m.%Y %H:%M")
                    except Exception:
                        continue
                    all_ls_times.append(row_dt)
                    all_ls_rows.append(r)

                # Update LS last-entry table
                if valid_rows:
                    last_row = valid_rows[-1]
                    last_row_dt = datetime.strptime(f"{file_date_str} " + last_row.get("TIME", "00:00"), "%d.%m.%Y %H:%M")
                    last_ls_time = last_row_dt.strftime("%H:%M")
                    last_ls_processed_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    queue_ls_last_entry(location, dcu, org_meter_name, met_ser, f.stem, last_ls_time, last_ls_processed_time)

                    # --- Move processed file to backup ---
                    try:
                        expected_rows = int((24 * 60) / block_interval)
                        file_date = datetime.strptime(f.stem, "%d_%m_%Y").date()
                        if len(valid_rows) >= expected_rows:  # use >= in case of one extra header row
                            backup_folder.mkdir(parents=True, exist_ok=True)
                            shutil.move(str(f), str(backup_folder / f.name))
                            log.info(f"[LS] Moved {f.name} to backup folder.")
                        else:
                            log.info(f"[LS] {f.name} not fully processed yet ({len(valid_rows)}/{expected_rows} rows).")
                        # if(len(valid_rows)< expected_rows):
                        #     if file_date == yesterday or file_date == today:
                        #         log.info(f"[LS] {f.name} not fully processed yet ({len(valid_rows)}/{expected_rows} rows).")
                        #     else:
                        #         backup_folder.mkdir(parents=True, exist_ok=True)
                        #         shutil.move(str(f), str(backup_folder / f.name))
                        #         log.info(f"[LS] Moved {f.name} to backup folder.")
                        # else:
                        #     backup_folder.mkdir(parents=True, exist_ok=True)
                        #     shutil.move(str(f), str(backup_folder / f.name))
                        #     log.info(f"[LS] Moved {f.name} to backup folder.")
                    except Exception as e:
                        log.exception(f"[LS] Failed to move {f.name} to backup: {e}")



            if all_ls_rows:
                if all_ls_times:
                    last_row_dt = max(all_ls_times)
                    last_ls_block = last_row_dt.strftime("%H:%M")
                    timestamp_str = last_row_dt.strftime("%Y%m%d%H%M%S")
                else:
                    timestamp_str = last_file_date.strftime("%Y%m%d%H%M%S") if last_file_date else datetime.now().strftime("%Y%m%d%H%M%S")

                pattern = f"{location}_{meter_folder_name}_*.dcu"
                for old_file in dest_folder.glob(pattern):
                    old_file.unlink()

                out_file = dest_folder / f"{location}_{meter_folder_name}_{timestamp_str}.dcu"
                write_ls(out_file, headers, all_ls_rows, meter_info=meter_info)
                last_ls_block_processed_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                
        else:
            send_udp_message(f"Concatenate File Exists for the DCU={location},Meter={org_meter_name}  ", "ONLINE")
            log.info("This is second run..so just concatenate the ls files new data to the concatenate file!!!!")
            # concat_files = list(dest_folder.glob(f"{location}_{meter_folder_name}_*.dcu"))
            required_ls_params = [
                "TIME", "kwh_imp", "kwh_exp", "kvarh_q1", "kvarh_q2",
                "kvarh_q3", "kvarh_q4", "kvah_imp", "net_kwh",
                "cur_ir", "cur_iy", "cur_ib", "volt_r", "volt_y", "volt_b", "freq"
            ]
            if concat_files:
                concat_file = concat_files[0]  # pick the existing concatenated file
                log.info(f"Concatenated file found: {concat_file}")
            else:
                concat_file = None
                log.critical("No concatenated file found.")
        
            today = datetime.today().date()
            yesterday = today - timedelta(days=1)

            ls_files = sorted(
                (f for f in folder.iterdir() if f.is_file() and re.match(r"^\d{2}_\d{2}_\d{4}$", f.stem)),
                key=self.ls_file_date
            )
            if( len(ls_files) == 0):
                log.critical(f"No LS files in this meter --->{org_meter_name}")
            else:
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

                timestamps = get_existing_timestamps(concat_file,f_header2)
                all_rows_for_rename = []
                # print(timestamps)
                if not ls_files:
                    print("No LS files found in the raw folder.")
                else:
                    for f in ls_files:
                        hdr, rows = parse_ls(f)

                        #need to test and confirm----15-10-2025!!!
                        if not validate_ls_params(hdr, location, dcu, org_meter_name,met_ser, f.stem, required_ls_params):
                            print(f"[LS_VALIDATION] Header invalid in {f.name}, skipping this file")
                            ls_fail_count += 1
                            continue


                        file_date = datetime.strptime(f.stem, "%d_%m_%Y").date()
                        last_ls_date = file_date  # Keep track of the last LS file date
                        last_file_name =f.stem
                        # Parse LS file
                        valid_rows = full_ls_validation(
                            rows,
                            timestamp_col="TIME",
                            block_interval=block_interval,
                            dcu_loc=location,
                            dcu=dcu,
                            meter=org_meter_name,
                            meter_ser = met_ser,
                            ls_file=f.stem
                        )
                        
                        # if file_date == today and concat_file:
                        #     append_new_today_rows(concat_file, valid_rows, file_date,f_header2)
                        if file_date != today and concat_file:
                            if(file_date == yesterday):
                                log.info("***Yesterday***")
                                ls_date = f.stem  # e.g. "13_10_2025"
                                dateStr = ls_date.split("_")
                                yest_ts = f"23:45:00 {dateStr[0]}.{dateStr[1]}.{dateStr[2]}"
                                print(yest_ts)

                                # Check if yesterday's last timestamp exists
                                if yest_ts not in timestamps:
                                    log.info("Last block not inserted!!!!")
                                    today_ts = f"00:00:00 {today.day:02d}.{today.strftime('%m')}.{today.year}"
                                    print(today_ts)
                                    if today_ts in timestamps:
                                        # Remove old today data before appending
                                        timestamps = remove_today_data(concat_file, today_ts, timestamps)
                                        log.info("----- remove today_data completed -------")
                                        append_new_today_rows(concat_file, valid_rows, file_date, f_header2)
                                        log.info("Last block 23:45 gets appended in the concatenated file!!")
                                    else:
                                        log.info(f"today_ts : {today_ts}")
                                #to store last entry of each ls file in a separate for that these below logic
                                if valid_rows:
                                    last_row = valid_rows[-1]
                                    tstr = (last_row.get("TIME") or "00:00").strip()
                                    print("tstr =", tstr)

                                    formats = ["%H:%M", "%H:%M:%S", "%H:%M:%S %d.%m.%Y", "%H:%M %d.%m.%Y"]

                                    for fmt in formats:
                                        try:
                                            t = datetime.strptime(tstr, fmt)
                                            break
                                        except ValueError:
                                            t = None

                                    if t is None:
                                        t = datetime.strptime("00:00", "%H:%M")

                                    # Only block time (e.g. "17:30")
                                    last_ls_time = t.strftime("%H:%M")
                                    last_ls_processed_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                                    queue_ls_last_entry(location, dcu, org_meter_name, met_ser, f.stem, last_ls_time, last_ls_processed_time)
                                else:
                                    log.critical("No Valid rows in appending today's first data...because there is no today's starting timestamp..!!")

                            # Now it's safe to append today's rows
                        if file_date == today:
                            append_new_today_rows(concat_file, valid_rows, file_date, f_header2)
                            if(valid_rows):
                                last_row =  valid_rows[-1]
                                tstr = (last_row.get("TIME") or "00:00").strip()
                                print("tstr =", tstr)

                                formats = ["%H:%M", "%H:%M:%S", "%H:%M:%S %d.%m.%Y", "%H:%M %d.%m.%Y"]

                                for fmt in formats:
                                    try:
                                        t = datetime.strptime(tstr, fmt)
                                        break
                                    except ValueError:
                                        t = None

                                if t is None:
                                    t = datetime.strptime("00:00", "%H:%M")

                                # Only block time (e.g. "17:30")
                                last_ls_time = t.strftime("%H:%M")
                                last_ls_processed_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                                queue_ls_last_entry(location, dcu, org_meter_name, met_ser, f.stem, last_ls_time, last_ls_processed_time)
                        else:
                            log.info("There is no today's data..!!!")

                        if file_date == yesterday:
                            print(f"{f.name} -> Yesterday's file")
                            merge_ls_file_data(concat_file, valid_rows, file_date, f_header2,log)
                            
                        elif file_date < yesterday:
                            print(f"{f.name} -> Older file")
                            merge_ls_file_data(concat_file, valid_rows, file_date, f_header2,log)
                        

                        if valid_rows:

                            all_rows_for_rename = valid_rows  # Last LS file rows for renaming
                            # print("valid_rows = ",valid_rows[-1])
                            try:
                                expected_rows = int((24 * 60) / block_interval)
                                file_date = datetime.strptime(f.stem, "%d_%m_%Y").date()
                                # if len(valid_rows) >= expected_rows:  # use >= in case of one extra header row
                                #     backup_folder.mkdir(parents=True, exist_ok=True)
                                #     shutil.move(str(f), str(backup_folder / f.name))
                                #     log.info(f"[LS] Moved {f.name} to backup folder.")
                                # else:
                                    # log.info(f"[LS] {f.name} not fully processed yet ({len(valid_rows)}/{expected_rows} rows).")
                                if(len(valid_rows)< expected_rows):
                                    if file_date == yesterday or file_date == today:
                                        log.info(f"[LS] {f.name} not fully processed yet ({len(valid_rows)}/{expected_rows} rows).")
                                    else:
                                        backup_folder.mkdir(parents=True, exist_ok=True)
                                        shutil.move(str(f), str(backup_folder / f.name))
                                        log.info(f"[LS] Moved {f.name} to backup folder.")
                                else:
                                    backup_folder.mkdir(parents=True, exist_ok=True)
                                    shutil.move(str(f), str(backup_folder / f.name))
                                    log.info(f"[LS] Moved {f.name} to backup folder.")
                            except Exception as e:
                                log.exception(f"[LS] Failed to move {f.name} to backup: {e}")
                    if all_rows_for_rename:
                        last_row = all_rows_for_rename[-1]
                        tstr = (last_row.get("TIME") or "00:00").strip()
                        print("tstr =", tstr)

                        formats = ["%H:%M", "%H:%M:%S", "%H:%M:%S %d.%m.%Y", "%H:%M %d.%m.%Y"]

                        for fmt in formats:
                            try:
                                t = datetime.strptime(tstr, fmt)
                                break
                            except ValueError:
                                t = None

                        if t is None:
                            t = datetime.strptime("00:00", "%H:%M")

                        # Only block time (e.g. "17:30")
                        last_ls_block = t.strftime("%H:%M")
                        print("last_ls_block =", last_ls_block)


                        # --- Capture the time when this block was processed ---
                        last_ls_block_processed_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

                        print(f"[LS] Last LS Block      : {last_ls_block}")
                        print(f"[LS] Processed at       : {last_ls_block_processed_time}")

                        
                        if concat_file and all_rows_for_rename and last_ls_date:
                            # print(last_ls_date)
                            rename_ls_file(concat_file, location, meter_folder_name, last_ls_file_date=last_ls_date, all_ls_rows=all_rows_for_rename)
                    else:
                        log.warning("No valid rows found for rename in folder %s", folder)
                
        send_udp_message("Processing LS File completed", "HEALTH")
        #for midnight file parsing for each meter folder Ex:M1
        send_udp_message(f"Processing Midnight File for the DCU={location},Meter={org_meter_name}  ", "ONLINE")
        send_udp_message("Processing MidNight File started", "HEALTH")
        log.info(f"Parsing Midinight files for the meter {org_meter_name}")
        REQUIRED_PARAMS = [
            "DATE","kwh_imp","kwh_exp","kvah_imp","kvah_exp",
            "react_enhi","react_enlo","kvarh_q1","kvarh_q2","kvarh_q3","kvarh_q4","net_react_enhi","net_react_enlo"]
        mid_file = folder / "midNightData.txt"
        start_mid = time.time()
        mid_time = 0
        mid_count = 1 if mid_file.exists() else 0
        last_midnight_time = None
        last_midnight_processed_time = None
        
        if mid_file.exists():
            now = datetime.now()
            log.info(f"Midnight File Exists!!!")
            hdr, rows = parse_midnight(mid_file)
            # hdr = [h.strip() for h in hdr if h and str(h).strip().lower() != 'none']
            if not validate_midnight_params(hdr, dcu_loc=location, dcu=dcu, meter=meter_folder_name,meter_ser=met_ser, required_params=REQUIRED_PARAMS):
                logging.info(f"[MIDNIGHT] Skipping {mid_file.name} due to missing parameter(s)")
                mid_fail_count = 1
            # valid_rows, invalid_rows = validate_midnight_files(rows, date_col="DATE")
            else:

                valid_rows, invalid_rows = validate_midnight_files(rows, date_col="DATE",
                                                    dcu_loc=location, dcu=dcu,  meter=org_meter_name ,meter_ser=met_ser)
                # Proceed only with valid rows
                # print(valid_rows)
                if valid_rows:
                    # --- Get timestamp from the last valid row ---
                    last_row = valid_rows[-1]
                    # print(last_row)
                    last_time_str = last_row.get("DATE", "0")
                    print(last_time_str)
                    try:
                        # Convert to full datetime using file’s date (from filename)
                        last_midnight_time = last_time_str
                    except Exception:
                        last_midnight_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")  # fallback
                    print("last midnight time", last_midnight_time)
                    # --- Write midnight file ---
                    out_mid = dest_folder / f"{location}_{meter_folder_name}_{now.strftime('%Y_%m')}_midnight.dcu"
                    write_midnight(out_mid, hdr, valid_rows, meter_info=meter_info)

                    # --- Track process time ---
                    last_midnight_processed_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                    mid_time = time.time() - start_mid
        else:
            log.exception(f"Midnight File not exists for this meter {org_meter_name}-->File is Missing!!!")

        send_udp_message("Processing MidNight File Completed", "HEALTH")
        # --- Event Files ---
        send_udp_message("Processing Event File started", "HEALTH")
        log.info(f"Parsing Event file!!!")
        evt_file = folder / "event.txt"
        start_evt = time.time()
        evt_time = 0
        evt_count = 1 if evt_file.exists() else 0
        if evt_file.exists():
            log.info(f"Event file exists..!!")
            send_udp_message(f"Processing Event File for the DCU={location},Meter={org_meter_name}  ", "ONLINE")
            try:
                process_event_file(evt_file, dest_folder, DCU_loc, meter_info["met_ser"] if meter_info else dcu, meter_folder_name, block_interval=block_interval)
                evt_time = time.time() - start_evt
            except Exception as e:
                log.exception("Failed to process event file %s: %s", evt_file.name, e)
        else:
            log.exception(f"Event file not exists for meter {org_meter_name}-->File is missing..!!")
        # print(f"Queueing update for : DCU : {meter}, meter : {org_meter_name}"
        send_udp_message("Processing Event File Completed", "HEALTH")
        queue_update_meter_status(
            DCU_loc, dcu, org_meter_name,met_ser,last_file_name,
            last_ls_block=last_ls_block,
            last_ls_block_processed_time=last_ls_block_processed_time,
            last_midnight_time=last_midnight_time,
            last_midnight_processed_time=last_midnight_processed_time
        )
        queue_update_meter_status_report(
            DCU_loc, dcu, org_meter_name,met_ser,last_file_name,
            last_ls_block=last_ls_block,
            last_ls_block_processed_time=last_ls_block_processed_time,
            last_midnight_time=last_midnight_time,
            last_midnight_processed_time=last_midnight_processed_time
        )
        
        # --- Track per-DCU stats ---
        dcu_name = folder.parts[-2] if len(folder.parts) >= 3 else "DCU_UNKNOWN"
        if dcu_name not in self.dcu_stats:
            self.dcu_stats[dcu_name] = {"meters": [], "decrypt_time":0 ,"ls_time":0, "mid_time":0, "evt_time":0, "total_time":0,
                                        "ls_count":0, "mid_count":0, "evt_count":0, "ls_fail_count":0, "mid_fail_count":0}
        total_time = ls_time + mid_time + evt_time + decrypt_time
        self.dcu_stats[dcu_name]["meters"].append({
            "meter": org_meter_name,
            "decrypt_time": decrypt_time,
            "ls_count": ls_count,
            "mid_count": mid_count,
            "evt_count": evt_count,
            "ls_fail_count": ls_fail_count,
            "mid_fail_count": mid_fail_count,
            "ls_time": ls_time,
            "mid_time": mid_time,
            "evt_time": evt_time,
            "total_time": total_time
        })
        self.dcu_stats[dcu_name]["decrypt_time"] += decrypt_time
        self.dcu_stats[dcu_name]["ls_time"] += ls_time
        self.dcu_stats[dcu_name]["mid_time"] += mid_time
        self.dcu_stats[dcu_name]["evt_time"] += evt_time
        self.dcu_stats[dcu_name]["total_time"] += total_time
        self.dcu_stats[dcu_name]["ls_count"] += ls_count
        self.dcu_stats[dcu_name]["mid_count"] += mid_count
        self.dcu_stats[dcu_name]["evt_count"] += evt_count
        self.dcu_stats[dcu_name]["ls_fail_count"] += ls_fail_count
        self.dcu_stats[dcu_name]["mid_fail_count"] += mid_fail_count
        # log.info(f"In Process Folder End : {folder} {run_id}")

        # -------------------------------------------------------------------------
        #  UPDATE BASELINE — Handle new files or new meter folder mid-cycle
        # -------------------------------------------------------------------------
        # try:
        #     dcu_name = dcu
        #     meter_name = folder.name

        #     # Ensure DCU exists in baseline
        #     if dcu_name not in self.initial_meter_file_map:
        #         self.initial_meter_file_map[dcu_name] = {}

        #     # Current LS and MID counts
        #     current_ls_files = len([
        #         f for f in os.listdir(folder)
        #         if re.match(r"^\d{2}_\d{2}_\d{4}$", os.path.splitext(f)[0])
        #     ])
        #     current_mid = 1 if (folder / "midNightData.txt").exists() else 0

        #     #  Case 1: New meter folder (not present in baseline)
        #     if meter_name not in self.initial_meter_file_map[dcu_name]:
        #         log.info(f"[NEW METER DETECTED] {dcu_name}/{meter_name} added mid-cycle")

        #         total_new_files = current_ls_files + current_mid
        #         if total_new_files > 0:
        #             increment_total_files(total_new_files)
        #             send_udp_message(
        #                 f"[NEW METER] {dcu_name}/{meter_name}: +{total_new_files} files detected mid-run",
        #                 "ONLINE"
        #             )
        #             log.info(f"[NEW METER] Counted {total_new_files} files for {dcu_name}/{meter_name}")

        #         # Add to baseline
        #         self.initial_meter_file_map[dcu_name][meter_name] = {
        #             "ls": current_ls_files,
        #             "mid": current_mid
        #         }

        #     # Case 2: Existing meter — detect new LS/MID files
        #     else:
        #         prev = self.initial_meter_file_map[dcu_name][meter_name]
        #         diff_ls = current_ls_files - prev["ls"]
        #         diff_mid = current_mid - prev["mid"]
        #         diff_total = diff_ls + diff_mid

        #         if diff_total > 0:
        #             increment_total_files(diff_total)
        #             log.info(f"[LIVE START] +{diff_total} new files for {dcu_name}/{meter_name}")

        #             send_udp_message(
        #                 f"[LIVE] {dcu_name}/{meter_name}: +{diff_total} (LS={diff_ls}, MID={diff_mid})",
        #                 "ONLINE"
        #             )

        #         #  Update baseline immediately to avoid re-counting
        #         self.initial_meter_file_map[dcu_name][meter_name]["ls"] = current_ls_files
        #         self.initial_meter_file_map[dcu_name][meter_name]["mid"] = current_mid

        # except Exception as e:
        #     log.warning(f"Failed live file update for {folder}: {e}")


        processed_now = ls_count + mid_count
        increment_processed_files("total_files_bef_processing", "num_files_processed", processed_now)
        send_udp_message(f"Completed Meter Processing for the DCU={location},Meter={org_meter_name}  ", "ONLINE")


    def log_all_processing_stats(self):
        # stats_dir = Path(self.cfg['directories']['report_dir'])
        send_udp_message("Processing Overall Statistics Started", "HEALTH")
        # stats_dir.mkdir(parents=True, exist_ok=True)
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        # out_file = stats_dir / f"meter_processing_report_{ts}.txt"

        # Column names and widths
        columns = [
            ("DCU", 15),
            ("Meter", 15),
            ("LS Files", 10),
            ("Midnight Files", 14),
            ("Event Files", 12),
            ("LS Time(s)", 12),
            ("Midnight Time(s)", 18),
            ("Event Time(s)", 15),
            ("Total Time(s)", 15)
        ]
        header    = "|".join(f"{name:^{width}}" for name, width in columns)
        separator = "+" + "+".join("-"*width for _, width in columns) + "+\n"

        # --------- Compute Grand Totals First ---------
        grand_totals = {
            "ls_time":0, "mid_time":0, "evt_time":0, "total_time":0,
            "ls_count":0,"mid_count":0,"evt_count":0
        }

        for dcu_data in self.dcu_stats.values():
            for k in ["ls_time","mid_time","evt_time","total_time",
                    "ls_count","mid_count","evt_count"]:
                grand_totals[k] += dcu_data[k]

        # Numbers
        num_dcus    = len(self.dcu_stats)
        num_folders = sum(len(d["meters"]) for d in self.dcu_stats.values())
        num_files   = sum(
            m["ls_count"] + m["mid_count"]
            for d in self.dcu_stats.values()
            for m in d["meters"]
        )
        num_failed_files = sum(
            m["ls_fail_count"] + m["mid_fail_count"]
            for d in self.dcu_stats.values()
            for m in d["meters"]
        )

        # Time conversions
        def fmt(sec):
            h,r = divmod(sec,3600)
            m,s = divmod(r,60)
            if h:   return f"{int(h)}h {int(m)}m {s:.2f}s"
            elif m: return f"{int(m)}m {s:.2f}s"
            else:   return f"{s:.2f}s"

        # Wall time (real elapsed)
        start_time = getattr(self, "process_start_time", None)
        end_time   = getattr(self, "process_end_time", None)
        start_str  = start_time.strftime("%Y-%m-%d %H:%M:%S") if start_time else "N/A"
        end_str    = end_time.strftime("%Y-%m-%d %H:%M:%S") if end_time else "N/A"
        wall_secs  = (end_time - start_time).total_seconds() if (start_time and end_time) else 0
        workers = int(self.cfg['processing'].get('threads_max', '4'))
        # CPU work time (sum of all meters)
        cpu_secs = grand_totals["total_time"]

        # --------- Build Summary Text (TOP SECTION) ---------
        summary = (
            f"Process started at : {start_str}\n"
            f"Process ended at   : {end_str}\n"
            # f"Actual wall time   : {fmt(wall_secs)}\n"
            f"Total Time Taken   : {fmt(wall_secs)}\n"
            f"Total CPU work time: {fmt(cpu_secs)}\n"
            f"Number of DCUs processed   : {num_dcus}\n"
            f"Number of meter folders    : {num_folders}\n"
            f"Number of files processed  : {num_files}\n"
            f"Number of files failed in processing : {num_failed_files}\n" 
            f"Max Worker Threads         : {workers}\n\n"
        )
        num_success_files = num_files - num_failed_files
        files_processed_details(num_files,num_success_files,num_failed_files)

        # with out_file.open("w") as f:
        #     #  Write SUMMARY FIRST
        #     f.write(summary)

        #     #  Then write table header
        #     f.write(separator)
        #     f.write(f"|{header}|\n")
        #     f.write(separator)

        #     # --------- Detailed Table ---------
        #     for dcu, dcu_data in self.dcu_stats.items():
        #         meters = dcu_data["meters"]
        #         f.write(separator)
        #         for idx, meter in enumerate(meters):
        #             dcu_name = dcu if idx == 0 else ""
        #             row = [
        #                 dcu_name,
        #                 meter['meter'],
        #                 meter['ls_count'],
        #                 meter['mid_count'],
        #                 meter['evt_count'],
        #                 f"{meter['ls_time']:.2f}",
        #                 f"{meter['mid_time']:.2f}",
        #                 f"{meter['evt_time']:.2f}",
        #                 f"{meter['total_time']:.2f}"
        #             ]
        #             line = "|".join(f"{str(v):^{w}}" for v, (_, w) in zip(row, columns))
        #             f.write(f"|{line}|\n")

        #         # DCU TOTAL
        #         f.write(separator)
        #         total_row = [
        #             f"{dcu} TOTAL",
        #             "",
        #             dcu_data["ls_count"],
        #             dcu_data["mid_count"],
        #             dcu_data["evt_count"],
        #             f"{dcu_data['ls_time']:.2f}",
        #             f"{dcu_data['mid_time']:.2f}",
        #             f"{dcu_data['evt_time']:.2f}",
        #             f"{dcu_data['total_time']:.2f}"
        #         ]
        #         line = "|".join(f"{str(v):^{w}}" for v, (_, w) in zip(total_row, columns))
        #         f.write(f"|{line}|\n\n")
        #         f.write(separator)

        #     # GRAND TOTAL
        #     grand_row = [
        #         "GRAND TOTAL","",
        #         grand_totals['ls_count'],
        #         grand_totals['mid_count'],
        #         grand_totals['evt_count'],
        #         f"{grand_totals['ls_time']:.2f}",
        #         f"{grand_totals['mid_time']:.2f}",
        #         f"{grand_totals['evt_time']:.2f}",
        #         f"{grand_totals['total_time']:.2f}"
        #     ]
        #     line = "|".join(f"{str(v):^{w}}" for v, (_, w) in zip(grand_row, columns))
        #     f.write(f"|{line}|\n")
        #     f.write(separator)

        log.info(summary.strip())
        # log.info(f"Meter processing report written to {out_file}")
       

    # def run_once(self):
    #     log.info("Starting one processing cycle...")
    #     self.process_start_time = datetime.now() ##added this ----<
    #     self.dcu_stats = {}  # reset for each run
    #     self._decrypt_source()
    #     files = self._scan_source()
    #     run_id = start_run(self.db_path, self.cfg['directories']['source_dir'],
    #                        int(self.cfg['processing'].get('threads_max', '8')))
    #     err = 0
    #     try:
    #         wfiles = [self._to_work(f) for f in files]
    #         folders = sorted({wf.parent for wf in wfiles})
    #         workers = int(self.cfg['processing'].get('threads_max', '8'))
    #         with ThreadPoolExecutor(max_workers=workers) as pool:
    #             futs = [pool.submit(self._process_folder, run_id, folder) for folder in folders]
    #             for ft in as_completed(futs):
    #                 try:
    #                     ft.result()
    #                 except Exception as e:
    #                     log.exception('Error processing folder: %s', e)
    #                     err += 1
    #     finally:
    #         end_run(self.db_path, run_id, 'OK', len(files), err)
    #     day = date.today().isoformat()
    #     rollup_daily_stats(self.db_path, day)
    #     try:
    #         generate_daily_report(self.db_path, Path(self.cfg['directories']['report_dir']), day)
    #     except Exception as e:
    #         log.exception('Failed to generate daily report: %s', e)

    #     #gokul-vishnu added the below to calculate total time...
    #     self.process_end_time = datetime.now()
    #     # --- Write new report per run ---
    #     self.log_all_processing_stats()

    #the below is the Dcu level thread implementation..!!26/09/2025
    # def run_once(self):
    #     log.info("Starting one processing cycle...")
    #     self.process_start_time = datetime.now()
    #     self.dcu_stats = {}  # reset for each run
    #     # self._decrypt_source()
    #     files = self._scan_source()
    #     # run_id = start_run(self.db_path, self.cfg['directories']['source_dir'],
    #     #                 int(self.cfg['processing'].get('threads_max', '4')))
    #     err = 0

    #     try:
    #         wfiles = [self._to_work(f) for f in files]
    #         # folders = sorted({wf.parent for wf in wfiles})#org
    #         folders = sorted(
    #             {wf.parent for wf in wfiles},
    #             key=lambda f: [
    #                 int(x) if x.isdigit() else x.lower()
    #                 for x in re.split(r'(\d+)', str(f))
    #             ]
    #         )
    #         # exit(1)
                                            

    #         # ---------------- Group folders by DCU ----------------
    #         dcu_map = {}
    #         for folder in folders:
    #             dcu, meter = self._derive_ids(folder)
    #             if dcu not in dcu_map:
    #                 dcu_map[dcu] = []
    #             dcu_map[dcu].append(folder)

    #         workers = min(len(dcu_map), int(self.cfg['processing'].get('threads_max', '4')))

    #         # ---------------- Thread per DCU ----------------
    #         with ThreadPoolExecutor(max_workers=workers) as pool:
    #             futs = []
    #             for dcu, meter_folders in dcu_map.items():
    #                 futs.append(pool.submit(self._process_dcu, dcu, meter_folders))

    #             for ft in as_completed(futs):
    #                 try:
    #                     ft.result()
    #                 except Exception as e:
    #                     log.exception('Error processing DCU: %s', e)
    #                     err += 1
    #     finally:
    #         # end_run(self.db_path, run_id, 'OK', len(files), err)
    #         pass

    #     day = date.today().isoformat()
    #     # rollup_daily_stats(self.db_path, day)
    #     try:
    #         pass
    #         # generate_daily_report(self.db_path, Path(self.cfg['directories']['report_dir']), day)
    #     except Exception as e:
    #         log.exception('Failed to generate daily report: %s', e)

    #     self.process_end_time = datetime.now()
    #     self.log_all_processing_stats()


    def monitor_total_files_live(self, interval=10):
        """
        Monitor that can be stopped immediately via self.live_monitor_stop_event.
        On stop it performs a final pass to flush any last increments.
        """
        base_dir = Path(self.cfg['directories']['source_dir'])
        log.info("[LIVE MONITOR] Started background total file monitor...")

        try:
            while not self.live_monitor_stop_event.is_set():
                try:
                    total_increment = 0

                    for root, dirs, files in os.walk(base_dir):
                        if self.live_monitor_stop_event.is_set():
                            break  # immediate early exit if stop requested

                        folder_name = os.path.basename(root).lower()
                        if folder_name == "od":
                            continue

                        ls_count = len([
                            f for f in files
                            if re.match(r"^\d{2}_\d{2}_\d{4}$", os.path.splitext(f)[0])
                        ])
                        mid_count = 1 if any(f.lower() == "midnightdata.txt" for f in files) else 0
                        folder = str(root)

                        prev = self.live_file_counts.get(folder, {"ls": 0, "mid": 0})
                        diff_ls = ls_count - prev["ls"]
                        diff_mid = mid_count - prev["mid"]
                        diff_total = diff_ls + diff_mid

                        if diff_total > 0:
                            total_increment += diff_total
                            self.live_file_counts[folder] = {"ls": ls_count, "mid": mid_count}
                            log.info(f"[LIVE] +{diff_total} new files detected in {folder}")
                            try:
                                send_udp_message(
                                    f"[LIVE] {os.path.basename(folder)}: +{diff_total} new files",
                                    "ONLINE"
                                )
                            except Exception:
                                log.debug("send_udp_message failed in monitor; continuing")

                    if total_increment > 0:
                        increment_total_files(total_increment)
                        log.info(f"[LIVE TOTAL] +{total_increment} new files added to total count")

                except Exception as e:
                    log.warning(f"[LIVE MONITOR] Error during scan: {e}")

                # Wait but wake early if stop event is set
                # event.wait returns True if event is set, False if timeout
                if self.live_monitor_stop_event.wait(timeout=interval):
                    break

            # Final flush pass on stop: do one more scan to capture any last tiny deltas
            try:
                total_increment = 0
                for root, dirs, files in os.walk(base_dir):
                    folder_name = os.path.basename(root).lower()
                    if folder_name == "od":
                        continue

                    ls_count = len([
                        f for f in files
                        if re.match(r"^\d{2}_\d{2}_\d{4}$", os.path.splitext(f)[0])
                    ])
                    mid_count = 1 if any(f.lower() == "midnightdata.txt" for f in files) else 0
                    folder = str(root)

                    prev = self.live_file_counts.get(folder, {"ls": 0, "mid": 0})
                    diff_ls = ls_count - prev["ls"]
                    diff_mid = mid_count - prev["mid"]
                    diff_total = diff_ls + diff_mid

                    if diff_total > 0:
                        total_increment += diff_total
                        self.live_file_counts[folder] = {"ls": ls_count, "mid": mid_count}
                        log.info(f"[LIVE-FINAL] +{diff_total} new files detected in {folder}")

                if total_increment > 0:
                    increment_total_files(total_increment)
                    log.info(f"[LIVE-FINAL TOTAL] +{total_increment} added during final flush")
            except Exception as e:
                log.warning(f"[LIVE MONITOR] Error during final flush: {e}")

        finally:
            log.info("[LIVE MONITOR] Exiting monitor thread.")




    def run_once(self):
        log.info("Starting one processing cycle...")
        send_udp_message(f"Processing Cycle Starts ((:", "ONLINE")
        self.process_start_time = datetime.now()
        self.dcu_stats = {}  # reset for each run
        files = self._scan_source()
        err = 0

        try:
            wfiles = [self._to_work(f) for f in files]
            # folders = sorted(
            #     {wf.parent for wf in wfiles},
            #     key=lambda f: [
            #         int(x) if x.isdigit() else x.lower()
            #         for x in re.split(r'(\d+)', str(f))
            #     ]
            # )
            source_root = Path(self.cfg['directories']['source_dir'])
            folders = sorted(
                {
                    wf.parent for wf in wfiles
                    if wf.parent != source_root
                },
                key=lambda f: [
                    int(x) if x.isdigit() else x.lower()
                    for x in re.split(r'(\d+)', str(f))
                ]
            )

            # ---------------- Group folders by DCU ----------------
            dcu_map = {}
            for folder in folders:
                dcu, meter = self._derive_ids(folder)
                if dcu not in dcu_map:
                    dcu_map[dcu] = []
                dcu_map[dcu].append(folder)

            # ======================================================
            # COUNT TOTAL LS + MIDNIGHT FILES BEFORE PROCESSING
            # ======================================================
            total_ls_files = 0
            total_midnight_files = 0

            for dcu, meter_folders in dcu_map.items():
                for meter_folder in meter_folders:
                    if not os.path.isdir(meter_folder):
                        continue
                    if os.path.basename(meter_folder).lower() == "od":
                        continue

                    ls_files = [
                        f for f in os.listdir(meter_folder)
                        if re.match(r"^\d{2}_\d{2}_\d{4}$", os.path.splitext(f)[0])
                    ]
                    mid_file_exists = any(
                        f.lower() == "midnightdata.txt" for f in os.listdir(meter_folder)
                    )

                    total_ls_files += len(ls_files)
                    total_midnight_files += 1 if mid_file_exists else 0

            total_files = total_ls_files + total_midnight_files
            summary_msg = (
                f"Total files before processing: {total_files} "
                f"(LS: {total_ls_files}, Midnight: {total_midnight_files})"
            )

            # --- Save baseline total to DB ---
            total_files_processed_details(total_files, 0)
            send_udp_message(summary_msg, "ONLINE")
            log.info(summary_msg)

            # ======================================================
            # INITIALIZE BASELINE SNAPSHOT FOR LIVE MONITOR
            # ======================================================
            self.live_file_counts = {}
            base_dir = Path(self.cfg['directories']['source_dir'])

            for root, dirs, files in os.walk(base_dir):
                folder_name = os.path.basename(root).lower()
                if folder_name == "od":
                    continue
                ls_count = len([
                    f for f in files
                    if re.match(r"^\d{2}_\d{2}_\d{4}$", os.path.splitext(f)[0])
                ])
                mid_count = 1 if any(f.lower() == "midnightdata.txt" for f in files) else 0
                self.live_file_counts[str(root)] = {"ls": ls_count, "mid": mid_count}

            log.info("[LIVE MONITOR] Baseline snapshot initialized for live file tracking.")

            # --- Ensure baseline and DB commit are stable ---
            time.sleep(2)

            # --- Start live total file monitor thread ---
            self.live_monitor_stop_event.clear()
            self.live_monitor_thread = threading.Thread(
                target=self.monitor_total_files_live,
                args=(10,),
                daemon=False  # we will join explicitly
            )
            self.live_monitor_thread.start()
            log.info("[LIVE MONITOR] Thread started (joinable).")

            # ======================================================
            # START PER-DCU PROCESSING THREADS
            # ======================================================
            # workers = min(len(dcu_map), int(self.cfg['processing'].get('threads_max', '4')))
            workers = max(1, min(len(dcu_map), int(self.cfg['processing'].get('threads_max', '4'))))

            if len(dcu_map) == 0:
                log.warning("No DCU folders found to process. Skipping this cycle.")
                return

            with ThreadPoolExecutor(max_workers=workers) as pool:
                futs = []
                for dcu, meter_folders in dcu_map.items():
                    futs.append(pool.submit(self._process_dcu, dcu, meter_folders))

                for ft in as_completed(futs):
                    try:
                        ft.result()
                    except Exception as e:
                        log.exception('Error processing DCU: %s', e)
                        err += 1

        finally:
            pass  # any cleanup if needed

        try:
            self.live_monitor_stop_event.set()
            if self.live_monitor_thread is not None:
                # wait up to 10 seconds for monitor to exit gracefully
                self.live_monitor_thread.join(timeout=10)
                if self.live_monitor_thread.is_alive():
                    log.warning("[LIVE MONITOR] Thread did not exit within timeout; it may be still running.")
                else:
                    log.info("[LIVE MONITOR] Thread exited cleanly.")
        except Exception as e:
            log.exception("Error while stopping/joining live monitor thread: %s", e)
        self.process_end_time = datetime.now()
        self.log_all_processing_stats()
        send_udp_message(f"Processing Cycle Ends :))", "ONLINE")

    

    # # ---------------- New method: process all meters in a DCU ----------------
    def _process_dcu(self, dcu: str, meter_folders: List[Path]):
        for folder in meter_folders:
            try:
                self._process_folder(folder)
                log.info(f"Success Processing Folder {folder} in DCU {dcu}...!!")
            except Exception as e:
                log.exception(f"Error processing folder {folder} in DCU {dcu}: {e}")

    def run(self):
        period = int(self.cfg['scheduler'].get('periodicity_seconds', '30'))
        log.info('Service loop started, period=%ss', period)
        while not self.stop_ev.is_set():
            self.run_once()
            flush_db_queue(db_queue, timeout=15.0)
            if(self.first_run == True):
                self.first_run = False
            self.stop_ev.wait(period)
        log.info('Service loop stopped.')


def process_event_file(event_file: Path, dest_folder: Path, DCU_loc, meter_ser,meter_folder_name, block_interval=15):
    if not event_file.exists():
        return

    dest_folder.mkdir(parents=True, exist_ok=True)

    # Try both ID types
    df1 = parse_events(event_file, ID=1)
    df2 = parse_events(event_file, ID=0)
    df = pd.concat([df1, df2], ignore_index=True)
    if df.empty:
        print(f"No events to process in {event_file}")
        return

    # Convert numeric timestamps if needed
    if pd.api.types.is_integer_dtype(df['EVENT_TIME']):
        df['EVENT_TIME'] = pd.to_datetime(df['EVENT_TIME'], unit='s')

    pairs = pair_events(df, ID=1) + pair_events(df, ID=0)
    if not pairs:
        print(f"No paired events in {event_file}")
        return

    results = []
    for occ, res in pairs:
        start_time = occ['EVENT_TIME']
        end_time = res['EVENT_TIME']
        duration = (end_time - start_time).total_seconds() / 60
        affected_blocks = calculate_affected_blocks(start_time, end_time, block_interval)
        results.append({
            'Occurrence Time': start_time.strftime('%d/%m/%Y %H:%M'),
            'Restoration Time': end_time.strftime('%d/%m/%Y %H:%M'),
            'Duration (mins)': round(duration, 2),
            'Zero Energy Blocks': ', '.join(affected_blocks) if affected_blocks else 'None'
        })

    if results:
        excel_file = dest_folder / f"outage_{DCU_loc}_{meter_folder_name}.xlsx"
        df_out = pd.DataFrame(results)
        df_out.to_excel(excel_file, index=False, startrow=4, engine='openpyxl')

        wb = openpyxl.load_workbook(excel_file)
        ws = wb.active
        ws["A1"] = "DCU_Location"
        ws["B1"] = DCU_loc
        ws["A2"] = "Meter Serial"
        ws["B2"] = meter_ser

        for col in ws.columns:
            max_length = max(len(str(cell.value)) if cell.value else 0 for cell in col)
            ws.column_dimensions[col[0].column_letter].width = max_length + 2

        wb.save(excel_file)
        print(f"Event Excel saved: {excel_file}")

def calculate_affected_blocks(start, end, block_interval):
    blocks = []
    if end <= start:
        return blocks
    current = start + timedelta(minutes=(block_interval - start.minute % block_interval) % block_interval,
                                seconds=-start.second, microseconds=-start.microsecond)
    while current < end:
        blocks.append(current.strftime('%d/%m/%Y %H:%M'))
        current += timedelta(minutes=block_interval)
    return blocks

def pair_events(df, ID):
    st, end = (105, 106) if ID else (101, 102)
    pairs = []
    i = 0
    while i < len(df):
        if df.iloc[i]['EVENT_CODE'] == st:
            occurrence = df.iloc[i]
            j = i + 1
            while j < len(df) and df.iloc[j]['EVENT_CODE'] != end:
                j += 1
            if j < len(df):
                restoration = df.iloc[j]
                pairs.append((occurrence, restoration))
                i = j + 1
            else:
                i += 1
        else:
            i += 1
    return pairs

def parse_events(file_path, ID):
    df = pd.read_csv(file_path, sep='\t', usecols=[0, 1],
                     names=['EVENT_CODE', 'EVENT_TIME'], header=0)
    df['EVENT_TIME'] = pd.to_datetime(df['EVENT_TIME'], format='%d/%m/%Y %H:%M:%S')
    if ID:
        df = df[df['EVENT_CODE'].isin([105, 106])]
    else:
        df = df[df['EVENT_CODE'].isin([101, 102])]
    df = df.sort_values('EVENT_TIME').reset_index(drop=True)
    return df