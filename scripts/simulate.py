"""Pilote de démonstration de NexWatt.

    python scripts/simulate.py seed              # scénario de 12h : 3 bâtiments, 5 mesures
    python scripts/simulate.py measure maison-a production 12   # une nouvelle mesure
    python scripts/simulate.py show              # proposition, prévision, alertes, fiabilité
    python scripts/simulate.py optimize [kWh]    # calcul SYNCHRONE (capacité de ligne facultative)
    python scripts/simulate.py check             # vérification automatique de bout en bout

Accès : --mode local (dapr run -f dapr.yaml, ports 8001-8006)
        --mode k8s   (services NodePort 30001-30006 ; hôte via NEXWATT_HOST, « localhost » par défaut)
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

SERVICES = ["producer", "consumer", "prediction", "optimization", "alert", "supervisor"]
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

# identifiant, nom, puissance installée (kW), production, consommation (kWh), priorité
BUILDINGS = [
    ("maison-a", "Maison A", 12, 10, 4, 3),
    ("ecole-b", "École B", 3, 2, 7, 1),
    ("batiment-c", "Bâtiment C", 0, 0, 3, 2),
]


def base(service: str, mode: str) -> str:
    host = os.getenv("NEXWATT_HOST", "localhost")
    first = 8001 if mode == "local" else 30001
    return f"http://{host}:{first + SERVICES.index(service)}"


def call(method: str, url: str, body=None, timeout: float = 20):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with OPENER.open(request, timeout=timeout) as response:
            raw = response.read()
            return response.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            return error.code, json.loads(raw)
        except ValueError:
            return error.code, raw.decode(errors="replace")


def seed(mode: str) -> None:
    producer, consumer = base("producer", mode), base("consumer", mode)
    for building_id, name, power, production, consumption, priority in BUILDINGS:
        call("PUT", f"{producer}/buildings/{building_id}", {"name": name, "installed_kw": power})
        call("PUT", f"{consumer}/buildings/{building_id}", {"name": name, "priority": priority})
    for building_id, _name, _power, production, consumption, _priority in BUILDINGS:
        call("POST", f"{producer}/buildings/{building_id}/measurements", {"production_kwh": production})
        call("POST", f"{consumer}/buildings/{building_id}/measurements", {"consumption_kwh": consumption})
    print("Scénario de 12h envoyé (3 bâtiments). Les événements circulent par Dapr + Redis.")


def measure(mode: str, building_id: str, kind: str, value: float) -> None:
    service = "producer" if kind == "production" else "consumer"
    status, body = call("POST", f"{base(service, mode)}/buildings/{building_id}/measurements",
                        {f"{kind}_kwh": value})
    print(status, json.dumps(body, ensure_ascii=False))


def show_json(title: str, status_body) -> None:
    status, body = status_body
    print(f"\n== {title} [HTTP {status}]")
    print(json.dumps(body, indent=2, ensure_ascii=False))


def show(mode: str) -> None:
    show_json("Proposition par événements (asynchrone)", call("GET", f"{base('optimization', mode)}/proposal"))
    show_json("Alertes", call("GET", f"{base('alert', mode)}/alerts?limit=5"))
    show_json("Fiabilité (MTTF / MTBF / MTTR)", call("GET", f"{base('supervisor', mode)}/reliability"))


def optimize(mode: str, capacity: float | None) -> None:
    started = time.time()
    status = call("POST", f"{base('optimization', mode)}/optimize", {"line_capacity_kwh": capacity}, timeout=60)
    show_json(f"Optimisation synchrone ({time.time() - started:.2f} s)", status)


def check(mode: str) -> int:
    """Vérification de bout en bout : renvoie 0 si tout est conforme."""
    failures = []

    def expect(label: str, ok: bool, detail=""):
        print(("  OK    " if ok else "  ÉCHEC ") + label + ("" if ok else f" -> {detail}"))
        if not ok:
            failures.append(label)

    for service in SERVICES:
        status, _ = call("GET", f"{base(service, mode)}/ready")
        expect(f"{service} est prêt", status == 200, status)

    seed(mode)

    proposal = None
    for _ in range(40):  # attend l'arrivée des événements (jusqu'à 10 s)
        status, body = call("GET", f"{base('optimization', mode)}/proposal")
        if status == 200 and body.get("unmet_demand_kwh") == {"batiment-c": 2} and len(body.get("transfers", [])) == 2:
            proposal = body
            break
        time.sleep(0.25)
    expect("ASYNCHRONE : la proposition apparaît après les événements", proposal is not None,
           call("GET", f"{base('optimization', mode)}/proposal"))

    status, body = call("POST", f"{base('optimization', mode)}/optimize", {})
    transfers = [(t["from"], t["to"], t["kwh"]) for t in body.get("transfers", [])] if status == 200 else None
    expect("SYNCHRONE : /optimize donne 5 kWh à l'école et 1 kWh au bâtiment C",
           transfers == [("maison-a", "ecole-b", 5), ("maison-a", "batiment-c", 1)], (status, body))

    status, body = call("POST", f"{base('optimization', mode)}/optimize", {"line_capacity_kwh": 4})
    expect("Limite de ligne à 4 kWh respectée",
           status == 200 and sum(t["kwh"] for t in body["transfers"]) == 4, (status, body))

    status, body = call("GET", f"{base('prediction', mode)}/forecast/maison-a")
    expect("Prévision disponible (construite depuis les événements)",
           status == 200 and body["expected_balance_kwh"] is not None, (status, body))

    alerts = []
    for _ in range(20):
        _status, alerts = call("GET", f"{base('alert', mode)}/alerts")
        if any("non satisfaite" in a["message"] for a in alerts):
            break
        time.sleep(0.25)
    expect("Alert a reçu l'événement « allocation-proposed »",
           any("non satisfaite" in a["message"] for a in alerts), alerts)

    status, report = call("GET", f"{base('supervisor', mode)}/reliability")
    expect("Supervisor suit les 5 services métier", status == 200 and len(report) >= 5, (status, report))

    print("\nRésultat :", "tout est conforme" if not failures else f"{len(failures)} échec(s)")
    return 1 if failures else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=["local", "k8s"], default="local")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("seed")
    sub.add_parser("show")
    sub.add_parser("check")
    one = sub.add_parser("optimize")
    one.add_argument("capacity", nargs="?", type=float)
    m = sub.add_parser("measure")
    m.add_argument("building")
    m.add_argument("kind", choices=["production", "consumption"])
    m.add_argument("value", type=float)
    args = parser.parse_args()

    try:
        if args.command == "seed":
            seed(args.mode)
        elif args.command == "show":
            show(args.mode)
        elif args.command == "optimize":
            optimize(args.mode, args.capacity)
        elif args.command == "measure":
            measure(args.mode, args.building, args.kind, args.value)
        else:
            return check(args.mode)
    except (urllib.error.URLError, OSError) as error:
        print(f"Impossible de joindre NexWatt : {error}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
