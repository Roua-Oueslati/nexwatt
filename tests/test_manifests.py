"""Vérifie la cohérence entre le code, les manifests Kubernetes et la configuration Dapr."""
import re
from pathlib import Path

import pytest
import yaml

from admin import SERVICES, parse_cpu, parse_memory

ROOT = Path(__file__).resolve().parent.parent
K8S = ROOT / "k8s"


def load(path: Path) -> list[dict]:
    return [doc for doc in yaml.safe_load_all(path.read_text(encoding="utf-8")) if doc]


def all_docs(folder: Path = K8S) -> list[dict]:
    return [doc for path in sorted(folder.rglob("*.yaml")) for doc in load(path)]


def find(kind: str, name: str, docs=None) -> dict:
    return next(d for d in (docs or all_docs()) if d["kind"] == kind and d["metadata"]["name"] == name)


@pytest.fixture(scope="module")
def deployments() -> dict:
    return {name: load(K8S / "services" / f"{name}.yaml")[0] for name in SERVICES}


def test_every_service_has_a_deployment_a_service_and_a_code_package():
    for name in SERVICES:
        docs = load(K8S / "services" / f"{name}.yaml")
        assert [d["kind"] for d in docs] == ["Deployment", "Service"]
        assert docs[1]["spec"]["selector"] == docs[0]["spec"]["selector"]["matchLabels"]
        assert (ROOT / "services" / name / "main.py").exists()


def test_each_deployment_is_wired_to_dapr_and_hardened(deployments):
    config_names = {d["metadata"]["name"] for d in all_docs() if d["kind"] == "Configuration"}
    for name, deployment in deployments.items():
        pod = deployment["spec"]["template"]
        annotations, container = pod["metadata"]["annotations"], pod["spec"]["containers"][0]
        assert annotations["dapr.io/enabled"] == "true" and annotations["dapr.io/app-id"] == name
        assert annotations["dapr.io/app-port"] == "8000"
        assert annotations["dapr.io/config"] in config_names
        assert annotations["dapr.io/app-health-check-path"] == "/health"
        assert container["image"].startswith(f"nexwatt/{name}:")
        assert container["readinessProbe"]["httpGet"]["path"] == "/ready"
        assert container["livenessProbe"]["httpGet"]["path"] == "/health"
        assert container["securityContext"]["runAsNonRoot"] is True
        assert container["securityContext"]["allowPrivilegeEscalation"] is False
        for resource in ("requests", "limits"):
            assert {"cpu", "memory"} <= set(container["resources"][resource])
        for key in ("cpu-request", "cpu-limit", "memory-request", "memory-limit"):
            assert f"dapr.io/sidecar-{key}" in annotations   # le sidecar est dimensionné lui aussi


def test_rolling_updates_have_zero_downtime_except_the_single_prober(deployments):
    for name, deployment in deployments.items():
        strategy = deployment["spec"]["strategy"]
        if name == "supervisor":
            assert strategy["type"] == "Recreate"
        else:
            assert strategy["rollingUpdate"] == {"maxSurge": 1, "maxUnavailable": 0}
        assert deployment["spec"]["revisionHistoryLimit"] >= 2   # rollback possible


def test_autoscaler_targets_a_deployment_without_a_fixed_replica_count(deployments):
    hpa = find("HorizontalPodAutoscaler", "prediction")
    target = hpa["spec"]["scaleTargetRef"]["name"]
    assert target in deployments and "replicas" not in deployments[target]["spec"]
    assert hpa["spec"]["minReplicas"] >= 1 and hpa["spec"]["maxReplicas"] > hpa["spec"]["minReplicas"]


def total_requests(replicas: dict) -> tuple[float, float]:
    cpu = memory = 0.0
    for name, count in replicas.items():
        deployment = find("Deployment", name)
        pod = deployment["spec"]["template"]
        container = pod["spec"]["containers"][0]["resources"]["requests"]
        sidecar = pod["metadata"].get("annotations", {})
        cpu += count * (parse_cpu(container["cpu"]) + parse_cpu(sidecar.get("dapr.io/sidecar-cpu-request", 0)))
        memory += count * (parse_memory(container["memory"]) + parse_memory(sidecar.get("dapr.io/sidecar-memory-request", 0)))
    return cpu, memory


def test_quota_covers_the_platform_even_at_maximum_autoscaling(deployments):
    quota = find("ResourceQuota", "nexwatt-quota")["spec"]["hard"]
    hpa_max = find("HorizontalPodAutoscaler", "prediction")["spec"]["maxReplicas"]
    replicas = {n: d["spec"].get("replicas", hpa_max) for n, d in deployments.items()}
    replicas["redis"] = 1
    cpu, memory = total_requests(replicas)
    assert cpu <= parse_cpu(quota["requests.cpu"]) and memory <= parse_memory(quota["requests.memory"])
    pods = sum(replicas.values())
    assert pods <= int(quota["pods"])
    # et il reste de la marge pour monter en charge à la main
    assert cpu < 0.6 * parse_cpu(quota["requests.cpu"])


def test_dapr_components_match_what_the_code_and_the_scripts_expect():
    docs = all_docs()
    components = {d["metadata"]["name"]: d for d in docs if d["kind"] == "Component"}
    assert {"pubsub", "statestore", "schedule"} <= set(components)
    assert components["pubsub"]["spec"]["type"] == "pubsub.redis"
    assert components["statestore"]["spec"]["type"] == "state.redis"
    assert components["schedule"]["spec"]["type"] == "bindings.cron" and components["schedule"]["scopes"] == ["optimization"]
    for name in ("pubsub", "statestore"):
        password = next(m for m in components[name]["spec"]["metadata"] if m["name"] == "redisPassword")
        assert password["secretKeyRef"]["name"] == "redis-credentials"       # jamais de mot de passe en clair
        assert components[name]["auth"]["secretStore"] == "kubernetes"
    admin_source = (ROOT / "scripts" / "admin.py").read_text(encoding="utf-8")
    assert '"redis-credentials"' in admin_source
    optimization = (ROOT / "services" / "optimization" / "main.py").read_text(encoding="utf-8")
    assert '"/schedule"' in optimization                                      # route appelée par le binding cron


def test_resiliency_policies_reference_real_services_and_components():
    resiliency = find("Resiliency", "nexwatt-resiliency")["spec"]
    for app_id, target in resiliency["targets"]["apps"].items():
        assert app_id in SERVICES
        assert target["timeout"] in resiliency["policies"]["timeouts"]
        assert target["retry"] in resiliency["policies"]["retries"]
        assert target["circuitBreaker"] in resiliency["policies"]["circuitBreakers"]
    assert set(resiliency["targets"]["components"]) == {"statestore", "pubsub"}


def test_every_published_topic_has_a_subscriber_and_the_other_way_round():
    published, subscribed = set(), set()
    for name in SERVICES:
        source = (ROOT / "services" / name / "main.py").read_text(encoding="utf-8")
        published |= set(re.findall(r'publish\("([a-z-]+)"', source))
        subscribed |= set(re.findall(r'@subscribe\(app, "([a-z-]+)"\)', source))
    assert published == subscribed == {"production-measured", "consumption-measured",
                                       "allocation-proposed", "service-state-changed"}


def test_local_launch_file_matches_the_services():
    config = yaml.safe_load((ROOT / "dapr.yaml").read_text(encoding="utf-8"))
    apps = config["apps"]
    assert [a["appID"] for a in apps] == SERVICES
    for key in ("appPort", "daprHTTPPort", "daprGRPCPort", "metricsPort"):
        values = [a[key] for a in apps]
        assert len(set(values)) == len(values), f"{key} en double"
    assert not {a["daprGRPCPort"] for a in apps} & {50005, 50006}    # ports par défaut de placement/scheduler
    local = {d["metadata"]["name"]: d["kind"] for p in sorted((ROOT / "components").glob("*.yaml")) for d in load(p)}
    cluster = {d["metadata"]["name"]: d["kind"] for p in sorted((K8S / "dapr").glob("*.yaml")) for d in load(p)
               if d["kind"] != "Configuration"}
    assert local == cluster


def test_supervisor_watches_every_business_service(deployments):
    env = {e["name"]: e["value"] for e in deployments["supervisor"]["spec"]["template"]["spec"]["containers"][0]["env"]}
    watched = {item.split("=")[0] for item in env["TARGETS"].split(",")}
    assert watched == set(SERVICES) - {"supervisor"}


def test_dockerfile_builds_one_parametrised_non_root_image():
    text = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "ARG SERVICE" in text and "ARG APP_VERSION" in text
    assert re.search(r"^USER \d+$", text, re.M)           # UID numérique : exigé par runAsNonRoot
    assert 'CMD ["python", "-m", "nexwatt_common.serve"]' in text
