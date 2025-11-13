
import sqlite3
import threading
from pathlib import Path
from datetime import datetime
from queue import Queue, Empty
import time
import logging 
log = logging.getLogger(__name__)

# -----------------------
# Database Schema
# -----------------------
SCHEMA = """
PRAGMA journal_mode=WAL;

CREATE TABLE IF NOT EXISTS ls_last_entry (
    dcu_loc TEXT,
    dcu TEXT,
    meter TEXT,
    meter_serial_num TEXT,
    ls_file TEXT,
    last_ls_block TEXT,
    last_ls_processed_time TEXT,
    PRIMARY KEY(dcu_loc, dcu, meter,meter_serial_num, ls_file)
);

CREATE TABLE IF NOT EXISTS dcu_processed_details (
    dcu_loc TEXT,
    dcu TEXT,
    meter TEXT,
    meter_serial_num TEXT,
    last_ls_file TEXT,
    last_ls_block TEXT,
    last_ls_block_processed_time TEXT,
    last_midnight_block TEXT,
    last_midnight_block_processed_time TEXT,
    PRIMARY KEY (dcu_loc, dcu,meter)
);

CREATE TABLE IF NOT EXISTS dcu_processed_details_report (
    dcu_loc TEXT,
    dcu TEXT,
    meter TEXT,
    meter_serial_num TEXT,
    last_ls_file TEXT,
    last_ls_block TEXT,
    last_ls_block_processed_time TEXT,
    last_midnight_block TEXT,
    last_midnight_block_processed_time TEXT,
    PRIMARY KEY (dcu_loc, dcu,meter,meter_serial_num,last_ls_file)
);

CREATE TABLE IF NOT EXISTS ls_error_data (
    dcu_loc TEXT,
    dcu TEXT,
    meter TEXT,
    meter_serial_num TEXT,
    ls_file TEXT,
    timestamp TEXT,
    status TEXT,
    processed_time TEXT,
    PRIMARY KEY (dcu_loc, dcu, meter,meter_serial_num, ls_file, timestamp)
);

CREATE TABLE IF NOT EXISTS ls_duplicate_data (
    dcu_loc TEXT,
    dcu TEXT,
    meter TEXT,
    meter_serial_num TEXT,
    ls_file TEXT,
    timestamp TEXT,
    status TEXT,
    processed_time TEXT,
    PRIMARY KEY (dcu_loc, dcu, meter,meter_serial_num, ls_file, timestamp)
);

CREATE TABLE IF NOT EXISTS ls_missing_data (
    dcu_loc TEXT,
    dcu TEXT,
    meter TEXT,
    meter_serial_num TEXT,
    ls_file TEXT,
    timestamp TEXT,
    status TEXT,
    processed_time TEXT,
    PRIMARY KEY (dcu_loc, dcu, meter,meter_serial_num, ls_file, timestamp)
);

CREATE TABLE IF NOT EXISTS midnight_error_data (
    dcu_loc TEXT,
    dcu TEXT,
    meter TEXT,
    meter_serial_num TEXT,
    timestamp TEXT,
    status TEXT,
    reason TEXT,  -- removed the CHECK constraint
    processed_time TEXT,
    PRIMARY KEY (dcu_loc, dcu, meter,meter_serial_num, timestamp)
);

CREATE TABLE IF NOT EXISTS midnight_duplicate_data (
    dcu_loc TEXT,
    dcu TEXT,
    meter TEXT,
    meter_serial_num TEXT,
    timestamp TEXT,
    status TEXT,
    reason TEXT,  -- removed the CHECK constraint
    processed_time TEXT,
    PRIMARY KEY (dcu_loc, dcu, meter,meter_serial_num, timestamp)
);

CREATE TABLE IF NOT EXISTS midnight_missing_data (
    dcu_loc TEXT,
    dcu TEXT,
    meter TEXT,
    meter_serial_num TEXT,
    timestamp TEXT,
    status TEXT,
    reason TEXT,  -- removed the CHECK constraint
    processed_time TEXT,
    PRIMARY KEY (dcu_loc, dcu, meter,meter_serial_num, timestamp)
);

CREATE TABLE IF NOT EXISTS files_processed_details (
    id INTEGER PRIMARY KEY,
    num_files_processed TEXT,
    num_success_files TEXT,
    num_failed_files TEXT
);

CREATE TABLE IF NOT EXISTS total_files_bef_processing (
    id INTEGER PRIMARY KEY,
    total_files INTEGER DEFAULT 0,
    num_files_processed INTEGER DEFAULT 0
);
"""

# -----------------------
# DB Initialization
# -----------------------
def init_db(db_path: Path):
    """Initialize SQLite database and create tables once."""
    conn = sqlite3.connect(str(db_path.resolve()), isolation_level=None)
    try:
        conn.executescript(SCHEMA)
    finally:
        conn.close()

# -----------------------
# Queue-Based DB Writer
# -----------------------
class DBWriterThread(threading.Thread):
    """
    Single thread that pulls DB write requests from a queue and executes them.
    Each queue item is a tuple: (table_name, SQL, parameters)
    """
    def __init__(self, db_path: Path, queue: Queue, flush_interval: float = 1.0):
        super().__init__(daemon=True)
        self.db_path = db_path
        self.queue = queue
        self.flush_interval = flush_interval
        self.running = True

    def run(self):
    # open connection with timeout and WAL safety
        conn = sqlite3.connect(
            str(self.db_path.resolve()), 
            timeout=10.0,                  # wait up to 10 seconds if DB is locked
            isolation_level=None
        )
        c = conn.cursor()

        # Ensure WAL mode again (safe if already enabled)
        c.execute("PRAGMA journal_mode=WAL;")

        while self.running:
            try:
                # Gather batched writes for efficiency
                batch = []
                while True:
                    item = self.queue.get(timeout=self.flush_interval)
                    batch.append(item)
                    if self.queue.empty():
                        break
            except Empty:
                batch = []

            for table, sql, params in batch:
                for attempt in range(3):  # retry up to 3 times if DB is locked
                    try:
                        c.execute(sql, params)
                        break
                    except sqlite3.OperationalError as e:
                        if "locked" in str(e).lower():
                            time.sleep(0.1 * (attempt + 1))  # small backoff
                        else:
                            print(f"[DBWriter] Error writing to {table}: {e}")
                            break
                    except Exception as e:
                        print(f"[DBWriter] Error writing to {table}: {e}")
                        break

            if batch:
                try:
                    conn.commit()
                except sqlite3.OperationalError as e:
                    if "locked" in str(e).lower():
                        time.sleep(0.5)
                        try:
                            conn.commit()
                        except Exception as e2:
                            print(f"[DBWriter] Commit retry failed: {e2}")
                    else:
                        print(f"[DBWriter] Commit failed: {e}")

        conn.close()


    def stop(self):
        self.running = False

# -----------------------
# DB Queue Instance
# -----------------------
db_queue = Queue()

# -----------------------
# API Functions for Workers
# -----------------------


def increment_total_files(increment_by):
    """
    Atomically increments 'total_files_bef_processing' in the total files tracking table.
    Works exactly like increment_processed_files() — thread-safe via db_queue.
    """
    table_name = "total_files_bef_processing"  # same table used for total file tracking
    column_name = "total_files"

    sql = f"""
        INSERT INTO {table_name} (id, {column_name})
        VALUES (1, ?)
        ON CONFLICT(id) DO UPDATE SET
            {column_name} = {table_name}.{column_name} + excluded.{column_name}
    """

    db_queue.put((table_name, sql, (increment_by,)))

def increment_processed_files(table_name, column_name, increment_by):
    """
    Atomically increments a numeric column in the specified table.
    If the row doesn't exist, it will be inserted with the initial value.
    """
    sql = f"""
        INSERT INTO {table_name} (id, {column_name})
        VALUES (1, ?)
        ON CONFLICT(id) DO UPDATE SET
            {column_name} = {table_name}.{column_name} + excluded.{column_name}
    """
    db_queue.put((table_name, sql, (increment_by,)))

def flush_db_queue(db_queue, timeout=10.0):
    """
    Waits for the DB queue to fully drain (finish processing).
    Prints remaining items before flush.
    """
    start = time.time()
    remaining = db_queue.qsize()
    if remaining > 0:
        log.info(f"[DB FLUSH] {remaining} pending DB operations... waiting to drain.")

    # Wait until queue is empty or timeout expires
    while not db_queue.empty() and (time.time() - start) < timeout:
        time.sleep(0.5)

    if db_queue.empty():
        log.info("[DB FLUSH] All DB operations completed successfully.")
    else:
        log.warning(f"[DB FLUSH] Timeout reached — {db_queue.qsize()} items still pending.")

def update_single_column(table, column, value, where_id=1):
    sql = f"""
        UPDATE {table}
        SET {column} = ?
        WHERE id = ?
    """
    db_queue.put((table, sql, (value, where_id)))

def total_files_processed_details(total_files,num_files_processed):
    """Queue Files Processed Details Updation"""
    sql = """
        INSERT INTO total_files_bef_processing(id, total_files, num_files_processed)
        VALUES (1, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            total_files = excluded.total_files,
            num_files_processed = excluded.num_files_processed
    """
    db_queue.put(("total_files_bef_processing", sql, (total_files,num_files_processed)))


def files_processed_details(num_files, num_success_files, num_failed_files):
    """Queue Files Processed Details Updation"""
    sql = """
        INSERT INTO files_processed_details(id, num_files_processed, num_success_files, num_failed_files)
        VALUES (1, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            num_files_processed = excluded.num_files_processed,
            num_success_files = excluded.num_success_files,
            num_failed_files = excluded.num_failed_files
    """
    db_queue.put(("files_processed_details", sql, (num_files, num_success_files, num_failed_files)))

def files_processed_details_(num_files, num_success_files, num_failed_files):
    """Queue Files Processed Details Updation"""
    sql = """
        INSERT INTO files_processed_details(id, num_files_processed, num_success_files, num_failed_files)
        VALUES (1, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            num_files_processed = excluded.num_files_processed,
            num_success_files = excluded.num_success_files,
            num_failed_files = excluded.num_failed_files
    """
    db_queue.put(("files_processed_details", sql, (num_files, num_success_files, num_failed_files)))


def queue_ls_last_entry(dcu_loc, dcu , meter ,meter_ser, ls_file, last_ls_time, last_ls_processed_time):
    """Queue LS last-entry insert/update"""
    sql = """
        INSERT INTO ls_last_entry(dcu_loc, dcu, meter,meter_serial_num, ls_file, last_ls_block, last_ls_processed_time)
        VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(dcu_loc, dcu,  meter,meter_serial_num, ls_file) DO UPDATE SET
            last_ls_block=excluded.last_ls_block,
            last_ls_processed_time=excluded.last_ls_processed_time
    """
    db_queue.put(("ls_last_entry", sql, (dcu_loc, dcu ,meter, meter_ser, ls_file, last_ls_time, last_ls_processed_time)))

def queue_update_meter_status(dcu_loc, dcu, meter, meter_ser,last_ls_file,
                              last_ls_block=None, last_ls_block_processed_time=None,
                              last_midnight_time=None, last_midnight_processed_time=None):
    """
    Compatible version: keeps old parameter names but maps to correct DB columns.
    """
    sql = """
        INSERT INTO dcu_processed_details (
            dcu_loc, dcu, meter,meter_serial_num,last_ls_file,
            last_ls_block, last_ls_block_processed_time,
            last_midnight_block, last_midnight_block_processed_time
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(dcu_loc,dcu,meter) DO UPDATE SET
            meter_serial_num = excluded.meter_serial_num,
            last_ls_file = excluded.last_ls_file,
            last_ls_block = excluded.last_ls_block,
            last_ls_block_processed_time = excluded.last_ls_block_processed_time,
            last_midnight_block = excluded.last_midnight_block,
            last_midnight_block_processed_time = excluded.last_midnight_block_processed_time
    """
    db_queue.put((
        "dcu_processed_details",
        sql,
        (
            dcu_loc, dcu, meter,meter_ser,last_ls_file,
            last_ls_block, last_ls_block_processed_time,
            last_midnight_time, last_midnight_processed_time
        )
    ))



def queue_update_meter_status_report(dcu_loc, dcu, meter, meter_ser,last_ls_file,
                              last_ls_block=None, last_ls_block_processed_time=None,
                              last_midnight_time=None, last_midnight_processed_time=None):
    """
    Maintain one entry per meter per day (based on last_ls_file).
    - Inserts a new record for new day's file.
    - Updates same day's entry for new LS or midnight blocks.
    - Ensures NULL last_ls_file handled properly.
    """

    #  Normalize NULL or empty last_ls_file so that conflict works
    if not last_ls_file:
        last_ls_file = "NA"

    sql = """
        INSERT INTO dcu_processed_details_report (
            dcu_loc, dcu, meter, meter_serial_num, last_ls_file,
            last_ls_block, last_ls_block_processed_time,
            last_midnight_block, last_midnight_block_processed_time
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(dcu_loc, dcu, meter, meter_serial_num, last_ls_file)
        DO UPDATE SET
            -- Update only the latest values of both LS and midnight info
            last_ls_block = excluded.last_ls_block,
            last_ls_block_processed_time = excluded.last_ls_block_processed_time,
            last_midnight_block = excluded.last_midnight_block,
            last_midnight_block_processed_time = excluded.last_midnight_block_processed_time;
    """

    db_queue.put((
        "dcu_processed_details_report",
        sql,
        (
            dcu_loc, dcu, meter, meter_ser, last_ls_file,
            last_ls_block, last_ls_block_processed_time,
            last_midnight_time, last_midnight_processed_time
        )
    ))


def queue_ls_validation(dcu_loc, dcu, meter, meter_ser, ls_file, timestamp, status):
    """Queue LS validation insert/update"""
    sql = """
        INSERT INTO ls_error_data (
            dcu_loc, dcu, meter, meter_serial_num, ls_file, timestamp, status, processed_time
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(dcu_loc, dcu, meter,meter_serial_num, ls_file, timestamp) DO UPDATE SET
            status=excluded.status,
            processed_time=excluded.processed_time
    """
    db_queue.put(("ls_error_data", sql, (dcu_loc, dcu, meter,meter_ser, ls_file, timestamp, status, datetime.now())))


def queue_ls_validation_duplicate(dcu_loc, dcu, meter, meter_ser, ls_file, timestamp, status):
    """Queue LS validation insert/update"""
    sql = """
        INSERT INTO ls_duplicate_data (
            dcu_loc, dcu, meter, meter_serial_num, ls_file, timestamp, status, processed_time
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(dcu_loc, dcu, meter,meter_serial_num, ls_file, timestamp) DO UPDATE SET
            status=excluded.status,
            processed_time=excluded.processed_time
    """
    db_queue.put(("ls_duplicate_data", sql, (dcu_loc, dcu, meter,meter_ser, ls_file, timestamp, status, datetime.now())))


def queue_ls_validation_missing(dcu_loc, dcu, meter, meter_ser, ls_file, timestamp, status):
    """Queue LS validation insert/update"""
    sql = """
        INSERT INTO ls_missing_data (
            dcu_loc, dcu, meter, meter_serial_num, ls_file, timestamp, status, processed_time
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(dcu_loc, dcu, meter,meter_serial_num, ls_file, timestamp) DO UPDATE SET
            status=excluded.status,
            processed_time=excluded.processed_time
    """
    db_queue.put(("ls_missing_data", sql, (dcu_loc, dcu, meter,meter_ser, ls_file, timestamp, status, datetime.now())))


def queue_midnight_invalid(dcu_loc: str, dcu: str, meter: str, meter_ser: str, timestamp: str,status: str, reason: str):
    """Queue a single invalid midnight timestamp (no file name)."""
    sql = """
        INSERT INTO midnight_error_data (
            dcu_loc, dcu, meter, meter_serial_num, timestamp,status, reason, processed_time
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(dcu_loc, dcu, meter, meter_serial_num, timestamp) DO UPDATE SET
            reason = excluded.reason,
            processed_time = excluded.processed_time
    """
    db_queue.put(("midnight_error_data", sql, (dcu_loc, dcu, meter,meter_ser, timestamp, status, reason, datetime.now())))

def queue_midnight_invalid_duplicate(dcu_loc: str, dcu: str, meter: str, meter_ser: str, timestamp: str,status: str, reason: str):
    """Queue a single invalid midnight timestamp (no file name)."""
    sql = """
        INSERT INTO midnight_duplicate_data (
            dcu_loc, dcu, meter, meter_serial_num, timestamp,status, reason, processed_time
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(dcu_loc, dcu, meter, meter_serial_num, timestamp) DO UPDATE SET
            reason = excluded.reason,
            processed_time = excluded.processed_time
    """
    db_queue.put(("midnight_duplicate_data", sql, (dcu_loc, dcu, meter,meter_ser, timestamp, status, reason, datetime.now())))

def queue_midnight_invalid_missing(dcu_loc: str, dcu: str, meter: str, meter_ser: str, timestamp: str,status: str, reason: str):
    """Queue a single invalid midnight timestamp (no file name)."""
    sql = """
        INSERT INTO midnight_missing_data (
            dcu_loc, dcu, meter, meter_serial_num, timestamp,status, reason, processed_time
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(dcu_loc, dcu, meter, meter_serial_num, timestamp) DO UPDATE SET
            reason = excluded.reason,
            processed_time = excluded.processed_time
    """
    db_queue.put(("midnight_missing_data", sql, (dcu_loc, dcu, meter,meter_ser, timestamp, status, reason, datetime.now())))

# -----------------------
# Example: Starting DB Writer
# -----------------------
def start_db_writer(db_path: Path):
    writer = DBWriterThread(db_path, db_queue)
    writer.start()
    return writer
