import argparse, logging
from src.core.worker import run_worker_loop

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", type=int, default=1)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    for i in range(args.workers):
        worker_id = f"worker-{i+1}"
        run_worker_loop(worker_id)