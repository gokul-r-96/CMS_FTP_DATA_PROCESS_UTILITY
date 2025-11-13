import csv, sqlite3
from pathlib import Path
def _conn(db:Path):
    c=sqlite3.connect(str(db)); c.row_factory=sqlite3.Row; return c
def generate_daily_report(db_path:Path, report_dir:Path, day:str)->Path:
    report_dir.mkdir(parents=True,exist_ok=True); out=report_dir/f'daily_report_{day}.csv'
    with _conn(db_path) as c, out.open('w',newline='',encoding='utf-8') as f:
        w=csv.writer(f)
        files=c.execute('SELECT COUNT(1) cnt FROM files_processed WHERE started_ts LIKE ?', (f'{day}%',)).fetchone()['cnt']
        dcus=c.execute('SELECT COUNT(DISTINCT dcu_id) cnt FROM files_processed WHERE started_ts LIKE ?', (f'{day}%',)).fetchone()['cnt']
        meters=c.execute('SELECT COUNT(DISTINCT meter_sn) cnt FROM files_processed WHERE started_ts LIKE ?', (f'{day}%',)).fetchone()['cnt']
        errs=c.execute('SELECT COUNT(1) cnt FROM validation_errors WHERE created_ts LIKE ?', (f'{day}%',)).fetchone()['cnt']
        w.writerow([f'Daily Report for {day}']); w.writerow([]); w.writerow(['Summary']);
        w.writerow(['Files processed',files]); w.writerow(['DCUs processed',dcus]); w.writerow(['Meters processed',meters]); w.writerow(['Validation errors',errs]); w.writerow([])
        w.writerow(['DCUs Processed']); w.writerow(['dcu_id','files','distinct_meters'])
        for r in c.execute('SELECT dcu_id, COUNT(1) files, COUNT(DISTINCT meter_sn) distinct_meters FROM files_processed WHERE started_ts LIKE ? GROUP BY dcu_id ORDER BY dcu_id',(f'{day}%',)):
            w.writerow([r['dcu_id'], r['files'], r['distinct_meters']])
        w.writerow([])
        w.writerow(['Meters Processed (Per DCU)']); w.writerow(['dcu_id','meter_sn','file_types_count'])
        for r in c.execute('SELECT dcu_id, meter_sn, COUNT(DISTINCT file_type) file_types_count FROM files_processed WHERE started_ts LIKE ? GROUP BY dcu_id, meter_sn ORDER BY dcu_id, meter_sn',(f'{day}%',)):
            w.writerow([r['dcu_id'], r['meter_sn'], r['file_types_count']])
        w.writerow([])
        w.writerow(['Missing Data'])
        miss=c.execute('SELECT day,dcu_id,meter_sn,file_type,reason,first_detected_ts,last_confirmed_ts FROM missing_data WHERE day=? ORDER BY dcu_id,meter_sn,file_type',(day,)).fetchall()
        if miss:
            w.writerow(['day','dcu_id','meter_sn','file_type','reason','first_detected_ts','last_confirmed_ts'])
            for r in miss:
                w.writerow([r['day'],r['dcu_id'],r['meter_sn'],r['file_type'],r['reason'],r['first_detected_ts'],r['last_confirmed_ts']])
        else:
            w.writerow(['No missing data recorded for this day.'])
        w.writerow([])
        w.writerow(['Validation Errors'])
        errs_rows=c.execute('SELECT run_id,dcu_id,meter_sn,file_type,ts_in_file,code,detail,quarantined_path,created_ts FROM validation_errors WHERE created_ts LIKE ? ORDER BY created_ts DESC',(f'{day}%',)).fetchall()
        if errs_rows:
            w.writerow(['run_id','dcu_id','meter_sn','file_type','ts_in_file','code','detail','quarantined_path','created_ts'])
            for r in errs_rows:
                w.writerow([r['run_id'],r['dcu_id'],r['meter_sn'],r['file_type'],r['ts_in_file'],r['code'],r['detail'],r['quarantined_path'],r['created_ts']])
        else:
            w.writerow(['No validation errors recorded for this day.'])
    return out
