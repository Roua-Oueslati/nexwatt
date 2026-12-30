import json

import pytest

import admin


@pytest.fixture
def recorded(monkeypatch):
    commands = []

    def fake_sh(*command, capture=False, check=True, stdin=None):
        commands.append(command)
        return fake_sh.output.get(command[:3], "") if capture else ""

    fake_sh.output = {}
    monkeypatch.setattr(admin, "sh", fake_sh)
    monkeypatch.setattr(admin, "DRY_RUN", False)
    return commands, fake_sh


def test_stop_start_scale_deploy_rollback_build(recorded):
    commands, _ = recorded
    for argv in (["stop", "alert"], ["start", "alert", "2"], ["scale", "producer", "3"],
                 ["deploy", "producer", "2.0"], ["rollback", "producer"], ["build", "producer", "2.0"]):
        admin.main(argv)
    flat = [" ".join(c) for c in commands]
    assert "kubectl -n nexwatt scale deployment/alert --replicas=0" in flat
    assert "kubectl -n nexwatt scale deployment/alert --replicas=2" in flat
    assert "kubectl -n nexwatt scale deployment/producer --replicas=3" in flat
    assert "kubectl -n nexwatt set image deployment/producer producer=nexwatt/producer:2.0" in flat
    assert "kubectl -n nexwatt rollout undo deployment/producer" in flat
    assert any(c.startswith("docker build --build-arg SERVICE=producer --build-arg APP_VERSION=2.0 -t nexwatt/producer:2.0") for c in flat)
    assert sum("rollout status" in c for c in flat) >= 4


def test_unknown_service_is_refused(recorded):
    with pytest.raises(SystemExit):
        admin.main(["stop", "inconnu"])


def test_kill_deletes_one_running_pod(recorded):
    commands, fake_sh = recorded
    pods = {"items": [{"metadata": {"name": "producer-aaa", "deletionTimestamp": "x"}},
                      {"metadata": {"name": "producer-bbb"}}]}
    fake_sh.output[("kubectl", "-n", "nexwatt")] = json.dumps(pods)
    admin.main(["kill", "producer"])
    assert commands[-1][-3:] == ("pod", "producer-bbb", "--wait=false")


def test_quantity_parsing():
    assert admin.parse_cpu("250m") == 0.25 and admin.parse_cpu("2") == 2.0
    assert admin.parse_memory("64Mi") == 64 * 2**20 and admin.parse_memory("1Gi") == 2**30
    assert admin.parse_memory("128974848") == 128974848


def test_capacity_counts_the_dapr_sidecar_in_the_cost_of_a_replica(recorded, capsys):
    _, fake_sh = recorded
    node = {"items": [{"status": {"allocatable": {"cpu": "2", "memory": "4Gi"}}}]}
    pods = {"items": [{"status": {"phase": "Running"},
                       "spec": {"containers": [{"resources": {"requests": {"cpu": "1", "memory": "2Gi"}}}]}}]}
    deployments = {"items": [{
        "metadata": {"name": "producer"},
        "spec": {"replicas": 2, "template": {
            "metadata": {"annotations": {"dapr.io/sidecar-cpu-request": "25m", "dapr.io/sidecar-memory-request": "64Mi"}},
            "spec": {"containers": [{"resources": {"requests": {"cpu": "25m", "memory": "64Mi"}}}]}}}}]}
    quota = {"items": [{"metadata": {"name": "q"}, "status": {"hard": {"pods": "40"}, "used": {"pods": "9"}}}]}

    def fake_output(*command, capture=False, check=True, stdin=None):
        text = " ".join(command)
        if "nodes" in text:
            return json.dumps(node)
        if "--all-namespaces" in text:
            return json.dumps(pods)
        if "deployments" in text:
            return json.dumps(deployments)
        return json.dumps(quota)

    admin.sh = fake_output
    admin.main(["capacity"])
    out = capsys.readouterr().out
    assert "1.00 libres" in out                          # 2 cœurs - 1 réservé
    assert "50m" in out and "128Mi" in out               # conteneur + sidecar
    line = [l for l in out.splitlines() if l.strip().startswith("producer")][0]
    assert line.split()[-1] == "16"                      # min(1000m/50m = 20 ; 2048Mi/128Mi = 16) : la mémoire limite
