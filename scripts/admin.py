"""Administration de NexWatt sur Kubernetes (enveloppe lisible autour de kubectl et docker).

Chaque commande affiche la commande kubectl/docker exécutée : c'est volontaire, pour montrer
ce que Kubernetes fait réellement. Ajoutez --dry-run pour afficher sans exécuter.

  setup                      installe tout (namespace, secret Redis, Redis, composants Dapr, services, HPA)
  teardown                   supprime tout le namespace nexwatt
  status                     déploiements, pods, autoscaler
  build <service|all> [v]    construit l'image Docker nexwatt/<service>:<v>   (v = 1.0 par défaut)
  start <service> [n]        démarre un service (n réplicas, 1 par défaut)
  stop <service>             arrête un service (0 réplica)
  scale <service> <n>        fixe le nombre de réplicas
  restart <service>          redémarrage progressif
  deploy <service> <v>       déploie la version v (mise à jour progressive, sans coupure)
  rollback <service>         revient à la version précédente
  history <service>          historique des déploiements
  kill <service>             supprime UN pod au hasard (Kubernetes le recrée : mesure du MTTR)
  capacity                   capacité du cluster et nombre de réplicas encore possibles
"""
import argparse
import json
import re
import secrets
import shlex
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
NAMESPACE = "nexwatt"
SERVICES = ["producer", "consumer", "prediction", "optimization", "alert", "supervisor"]
DRY_RUN = False


def sh(*command: str, capture: bool = False, check: bool = True, stdin: str | None = None) -> str:
    """Affiche puis exécute une commande."""
    print("$ " + " ".join(shlex.quote(part) for part in command), flush=True)
    if DRY_RUN:
        return ""
    result = subprocess.run(command, capture_output=capture, text=True, input=stdin, check=False)
    if check and result.returncode != 0:
        if capture and result.stderr:
            print(result.stderr.strip(), file=sys.stderr)
        raise SystemExit(f"Échec (code {result.returncode}) : {command[0]} {command[1] if len(command) > 1 else ''}")
    return result.stdout if capture else ""


def kubectl(*args: str, **kwargs) -> str:
    return sh("kubectl", "-n", NAMESPACE, *args, **kwargs)


def kubectl_json(*args: str) -> dict:
    output = sh("kubectl", *args, "-o", "json", capture=True)
    return json.loads(output) if output else {"items": []}


def check_service(name: str) -> str:
    if name not in SERVICES:
        raise SystemExit(f"Service inconnu « {name} ». Choix : {', '.join(SERVICES)}")
    return name


# ---------------------------------------------------------------- unités Kubernetes
def parse_cpu(value: str) -> float:
    """« 250m » -> 0.25 cœur"""
    value = str(value)
    return float(value[:-1]) / 1000 if value.endswith("m") else float(value)


def parse_memory(value: str) -> float:
    """« 64Mi » -> octets"""
    units = {"Ki": 2**10, "Mi": 2**20, "Gi": 2**30, "Ti": 2**40,
             "k": 10**3, "M": 10**6, "G": 10**9, "T": 10**12}
    match = re.fullmatch(r"([0-9.]+)([A-Za-z]*)", str(value))
    if not match:
        raise ValueError(f"quantité mémoire illisible : {value}")
    number, unit = match.groups()
    return float(number) * (units[unit] if unit else 1)


def pod_requests(spec: dict) -> tuple[float, float]:
    cpu = memory = 0.0
    for container in spec.get("containers", []):
        requests = container.get("resources", {}).get("requests", {})
        cpu += parse_cpu(requests.get("cpu", 0))
        memory += parse_memory(requests.get("memory", 0))
    return cpu, memory


# ---------------------------------------------------------------- commandes
def cmd_setup(args) -> None:
    sh("kubectl", "apply", "-f", str(ROOT / "k8s" / "00-namespace.yaml"))
    exists = sh("kubectl", "-n", NAMESPACE, "get", "secret", "redis-credentials", capture=True, check=False)
    if exists.strip() and not DRY_RUN:
        print("Le secret redis-credentials existe déjà : conservé.")
    else:
        # mot de passe aléatoire : il n'est jamais écrit dans un fichier du projet
        kubectl("create", "secret", "generic", "redis-credentials",
                f"--from-literal=password={secrets.token_urlsafe(18)}")
    sh("kubectl", "apply", "-f", str(ROOT / "k8s" / "10-redis.yaml"))
    kubectl("rollout", "status", "deployment/redis", "--timeout=120s")
    sh("kubectl", "apply", "-f", str(ROOT / "k8s" / "dapr"))
    sh("kubectl", "apply", "-f", str(ROOT / "k8s" / "services"))
    sh("kubectl", "apply", "-f", str(ROOT / "k8s" / "40-hpa.yaml"))
    if args.expose:
        sh("kubectl", "apply", "-f", str(ROOT / "k8s" / "optional" / "50-nodeports.yaml"))
    for name in SERVICES:
        kubectl("rollout", "status", f"deployment/{name}", "--timeout=180s")
    print("\nNexWatt est déployé. Étape suivante : python scripts/simulate.py --mode k8s check")


def cmd_teardown(args) -> None:
    sh("kubectl", "delete", "namespace", NAMESPACE)


def cmd_status(args) -> None:
    kubectl("get", "deployments,pods,hpa", "-o", "wide")


def cmd_build(args) -> None:
    names = SERVICES if args.service == "all" else [check_service(args.service)]
    for name in names:
        sh("docker", "build", "--build-arg", f"SERVICE={name}", "--build-arg", f"APP_VERSION={args.version}",
           "-t", f"nexwatt/{name}:{args.version}", str(ROOT))
    print("\nminikube : « minikube image load nexwatt/<service>:<version> » ; kind : « kind load docker-image ... »")


def cmd_start(args) -> None:
    kubectl("scale", f"deployment/{check_service(args.service)}", f"--replicas={args.replicas}")
    kubectl("rollout", "status", f"deployment/{args.service}", "--timeout=120s")


def cmd_stop(args) -> None:
    kubectl("scale", f"deployment/{check_service(args.service)}", "--replicas=0")


def cmd_scale(args) -> None:
    kubectl("scale", f"deployment/{check_service(args.service)}", f"--replicas={args.replicas}")
    kubectl("rollout", "status", f"deployment/{args.service}", "--timeout=120s")
    if args.service == "prediction":
        print("Attention : l'autoscaler (HPA) de prediction reprend la main selon la charge CPU.")


def cmd_restart(args) -> None:
    kubectl("rollout", "restart", f"deployment/{check_service(args.service)}")
    kubectl("rollout", "status", f"deployment/{args.service}", "--timeout=180s")


def cmd_deploy(args) -> None:
    name = check_service(args.service)
    kubectl("set", "image", f"deployment/{name}", f"{name}=nexwatt/{name}:{args.version}")
    kubectl("rollout", "status", f"deployment/{name}", "--timeout=180s")


def cmd_rollback(args) -> None:
    kubectl("rollout", "undo", f"deployment/{check_service(args.service)}")
    kubectl("rollout", "status", f"deployment/{args.service}", "--timeout=180s")


def cmd_history(args) -> None:
    kubectl("rollout", "history", f"deployment/{check_service(args.service)}")


def cmd_kill(args) -> None:
    name = check_service(args.service)
    pods = kubectl_json("-n", NAMESPACE, "get", "pods", "-l", f"app={name}")["items"]
    running = [p["metadata"]["name"] for p in pods if not p["metadata"].get("deletionTimestamp")]
    if not running and not DRY_RUN:
        raise SystemExit(f"Aucun pod « {name} » en cours.")
    victim = running[0] if running else f"<pod-{name}>"
    kubectl("delete", "pod", victim, "--wait=false")
    print("Suivez la reprise : python scripts/simulate.py --mode k8s show   (section Fiabilité)")


def cmd_capacity(args) -> None:
    nodes = kubectl_json("get", "nodes")["items"]
    pods = kubectl_json("get", "pods", "--all-namespaces")["items"]
    deployments = kubectl_json("-n", NAMESPACE, "get", "deployments")["items"]

    total_cpu = sum(parse_cpu(n["status"]["allocatable"]["cpu"]) for n in nodes)
    total_mem = sum(parse_memory(n["status"]["allocatable"]["memory"]) for n in nodes)
    used_cpu = used_mem = 0.0
    for pod in pods:
        if pod.get("status", {}).get("phase") in ("Succeeded", "Failed"):
            continue
        cpu, memory = pod_requests(pod["spec"])
        used_cpu, used_mem = used_cpu + cpu, used_mem + memory
    free_cpu, free_mem = total_cpu - used_cpu, total_mem - used_mem

    print(f"\nCluster : {len(nodes)} nœud(s)")
    print(f"  CPU       : {used_cpu:.2f} réservés / {total_cpu:.2f} cœurs  -> {free_cpu:.2f} libres")
    print(f"  Mémoire   : {used_mem / 2**20:.0f} Mi réservés / {total_mem / 2**20:.0f} Mi -> {free_mem / 2**20:.0f} Mi libres")
    print("\nCoût d'UN réplica = conteneur + sidecar Dapr, et nombre de réplicas encore possibles :")
    print(f"  {'service':<14}{'CPU':>8}{'mémoire':>10}{'actuels':>9}{'ajoutables':>12}")
    for deployment in sorted(deployments, key=lambda d: d["metadata"]["name"]):
        template = deployment["spec"]["template"]
        cpu, memory = pod_requests(template["spec"])
        annotations = template["metadata"].get("annotations", {})
        cpu += parse_cpu(annotations.get("dapr.io/sidecar-cpu-request", 0))
        memory += parse_memory(annotations.get("dapr.io/sidecar-memory-request", 0))
        possible = int(min(free_cpu / cpu if cpu else 1e9, free_mem / memory if memory else 1e9))
        current = deployment["spec"].get("replicas", 1)
        print(f"  {deployment['metadata']['name']:<14}{cpu * 1000:>6.0f}m{memory / 2**20:>8.0f}Mi{current:>9}{max(possible, 0):>12}")

    quotas = kubectl_json("-n", NAMESPACE, "get", "resourcequota")["items"]
    for quota in quotas:
        hard, used = quota["status"].get("hard", {}), quota["status"].get("used", {})
        print(f"\nQuota « {quota['metadata']['name']} » du namespace :")
        for key in hard:
            print(f"  {key:<18}{used.get(key, '0'):>8} / {hard[key]}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--dry-run", action="store_true", help="affiche les commandes sans les exécuter")
    sub = parser.add_subparsers(dest="command", required=True)

    setup = sub.add_parser("setup")
    setup.add_argument("--expose", action="store_true", help="expose les services en NodePort (démo)")
    setup.set_defaults(run=cmd_setup)
    sub.add_parser("teardown").set_defaults(run=cmd_teardown)
    sub.add_parser("status").set_defaults(run=cmd_status)
    sub.add_parser("capacity").set_defaults(run=cmd_capacity)

    build = sub.add_parser("build")
    build.add_argument("service")
    build.add_argument("version", nargs="?", default="1.0")
    build.set_defaults(run=cmd_build)

    start = sub.add_parser("start")
    start.add_argument("service")
    start.add_argument("replicas", nargs="?", type=int, default=1)
    start.set_defaults(run=cmd_start)

    scale = sub.add_parser("scale")
    scale.add_argument("service")
    scale.add_argument("replicas", type=int)
    scale.set_defaults(run=cmd_scale)

    deploy = sub.add_parser("deploy")
    deploy.add_argument("service")
    deploy.add_argument("version")
    deploy.set_defaults(run=cmd_deploy)

    for name, function in (("stop", cmd_stop), ("restart", cmd_restart), ("rollback", cmd_rollback),
                           ("history", cmd_history), ("kill", cmd_kill)):
        command = sub.add_parser(name)
        command.add_argument("service")
        command.set_defaults(run=function)
    return parser


def main(argv: list[str] | None = None) -> int:
    global DRY_RUN
    args = build_parser().parse_args(argv)
    DRY_RUN = args.dry_run
    args.run(args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
