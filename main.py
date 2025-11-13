import argparse
import logging
import signal
import sys
from pathlib import Path


from cfg import load_config, setup_logging
from processing import Service
from webui.server import create_app

def main():
    parser = argparse.ArgumentParser(description="Revamped DCU Processing Utility")
    parser.add_argument("--service", action="store_true", help="Run as continuous service (scheduler loop)")
    parser.add_argument("--once", action="store_true", help="Process one scheduler pass, then exit")
    parser.add_argument("--web", action="store_true", help="Run the Web UI (Flask dev server)")
    args = parser.parse_args()

    cfg = load_config(Path("config.ini"))
    setup_logging(cfg)

    if args.web:
        app = create_app(cfg)
        host = cfg["webui"]["host"]
        port = int(cfg["webui"]["port"])
        app.run(host=host, port=port, debug=False)
        return 0

    service = Service(cfg)

    def handle_sig(signum, frame):
        logging.getLogger(__name__).info("Received signal %s, shutting down...", signum)
        service.stop()
    signal.signal(signal.SIGTERM, handle_sig)
    signal.signal(signal.SIGINT, handle_sig)

    if args.once:
        service.run_once()
        return 0

    if args.service:
        service.run()
        return 0

    parser.print_help()
    return 1

if __name__ == "__main__":
    sys.exit(main())
