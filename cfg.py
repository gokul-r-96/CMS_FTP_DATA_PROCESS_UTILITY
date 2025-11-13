import configparser
import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path

def load_config(path: Path):
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")
    cp = configparser.ConfigParser()
    cp.read(path)

    # Ensure sections exist
    for sec in ["directories","scheduler","processing","decrypt","logging","webui","udp_monitor","tcs"]:
        if sec not in cp:
            cp.add_section(sec)

    def parse_list(s):
        return [x.strip() for x in s.split(",") if x.strip()] if s else []

    # Normalize lists
    cp["processing"]["expected_file_types"] = ",".join(parse_list(cp["processing"].get("expected_file_types","")))
    cp["processing"]["filename_type_hints"] = ",".join(parse_list(cp["processing"].get("filename_type_hints","")))

    # Ensure dirs exist
    for key in ["source_dir","dest_dir","work_dir","backup_dir","report_dir","quarantine_dir"]:
        d = Path(cp["directories"].get(key, ".")).resolve()
        d.mkdir(parents=True, exist_ok=True)
        cp["directories"][key] = str(d)

    log_dir = Path(cp["logging"].get("log_dir","./logs")).resolve()
    log_dir.mkdir(parents=True, exist_ok=True)
    cp["logging"]["log_dir"] = str(log_dir)
    return cp

def setup_logging(cfg):
    level = cfg["logging"].get("level","INFO").upper()
    numeric = getattr(logging, level, logging.INFO)
    log_dir = Path(cfg["logging"]["log_dir"])
    log_file = log_dir / "file_process.log"
    max_mb = int(cfg["logging"].get("rotate_max_mb", "5"))
    backups = int(cfg["logging"].get("backups", "5"))

    logger = logging.getLogger()
    logger.setLevel(numeric)

    for h in list(logger.handlers):
        logger.removeHandler(h)

    fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")

    fh = RotatingFileHandler(log_file, maxBytes=max_mb*1024*1024, backupCount=backups, encoding="utf-8")
    fh.setFormatter(fmt)
    logger.addHandler(fh)

    sh = logging.StreamHandler()
    sh.setFormatter(fmt)
    logger.addHandler(sh)
