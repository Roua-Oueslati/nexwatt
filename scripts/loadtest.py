"""Génère de la charge CPU sur Prediction pour déclencher l'autoscaling (HPA).

    python scripts/loadtest.py [--mode k8s] [--seconds 120] [--workers 20] [--burn-ms 300]

En parallèle, dans un autre terminal :  kubectl -n nexwatt get hpa,pods -w
"""
import argparse
import os
import threading
import time
import urllib.error
import urllib.request

OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=["local", "k8s"], default="k8s")
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--workers", type=int, default=20)
    parser.add_argument("--burn-ms", type=int, default=300)
    args = parser.parse_args()

    host = os.getenv("NEXWATT_HOST", "localhost")
    port = 8003 if args.mode == "local" else 30003
    url = f"http://{host}:{port}/debug/burn?ms={args.burn_ms}"
    deadline = time.time() + args.seconds
    stats = {"ok": 0, "errors": 0}
    served_by: dict[str, int] = {}
    lock = threading.Lock()

    def worker() -> None:
        while time.time() < deadline:
            try:
                with OPENER.open(url, timeout=30) as response:
                    pod = response.headers.get("X-Served-By", "?")
                with lock:
                    stats["ok"] += 1
                    served_by[pod] = served_by.get(pod, 0) + 1
            except (urllib.error.URLError, OSError):
                with lock:
                    stats["errors"] += 1
                time.sleep(0.5)

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(args.workers)]
    for thread in threads:
        thread.start()
    print(f"Charge sur {url} : {args.workers} clients pendant {args.seconds} s")
    while time.time() < deadline:
        time.sleep(10)
        with lock:
            print(f"  réussies={stats['ok']} erreurs={stats['errors']} réplicas actifs={len(served_by)} {sorted(served_by)}")
    for thread in threads:
        thread.join(timeout=35)
    print("Terminé. Les réplicas redescendent environ 60 s après l'arrêt de la charge.")


if __name__ == "__main__":
    main()
