# NexWatt — réseau intelligent de partage d'énergie

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-microservices-009688?logo=fastapi&logoColor=white)
![Dapr](https://img.shields.io/badge/Dapr-1.15-0D2192?logo=dapr&logoColor=white)
![Kubernetes](https://img.shields.io/badge/Kubernetes-HPA%20%7C%20probes-326CE5?logo=kubernetes&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-Streams-DC382D?logo=redis&logoColor=white)
![Tests](https://img.shields.io/badge/tests-112%20passing-brightgreen)

**Application cloud native de 6 microservices (Python / FastAPI)** qui simule des bâtiments producteurs et consommateurs d'énergie solaire et propose une répartition des surplus. Elle est conçue pour être **déployée et administrée avec Docker, Kubernetes et Dapr** (+ Redis). L'énergie est virtuelle : aucun matériel réel n'est nécessaire.

---

## Sommaire

- [Architecture](#architecture)
- [Les microservices](#les-microservices)
- [Correspondance avec les critères du cours](#correspondance-avec-les-critères-du-cours)
- [Lancer en local (sans Kubernetes)](#lancer-en-local-sans-kubernetes)
- [Déployer sur Kubernetes](#déployer-sur-kubernetes)
- [Démonstration](#démonstration)
- [Tests et ce qui a été vérifié](#tests-et-ce-qui-a-été-vérifié)
- [Limites connues](#limites-connues)
- [Structure du dépôt](#structure-du-dépôt)

---

## Architecture

```
Événements (asynchrone — Dapr Pub/Sub sur Redis Streams)
  producer      ── production-measured ──▶ optimization, prediction
  consumer      ── consumption-measured ─▶ optimization, prediction
  optimization  ── allocation-proposed ──▶ alert
  supervisor    ── service-state-changed ▶ alert

Appels (synchrone — HTTP)
  optimization  ──▶ producer, consumer     via Dapr : POST /optimize + tâche planifiée /schedule
  supervisor    ──▶ les 5 autres services  directement : GET /ready
  utilisateur   ──▶ chaque service         REST
```

Chaque service ne connaît que son sidecar Dapr (`localhost:3500`). Tous les services sont **sans état local** : l'état est dans Redis (via Dapr), ce qui permet d'avoir plusieurs réplicas d'un même service.

## Les microservices

| Service | Rôle | Communication |
|---|---|---|
| **producer** | bâtiments producteurs, mesures de production | REST ; publie `production-measured` |
| **consumer** | bâtiments consommateurs, priorités, mesures | REST ; publie `consumption-measured` |
| **prediction** | prévision par moyenne mobile | s'abonne aux 2 mesures ; REST `GET /forecast/{id}` |
| **optimization** | calcule la répartition (par priorité, limite de ligne) | s'abonne aux mesures **et** appelle producer/consumer en HTTP ; publie `allocation-proposed` ; tâche planifiée |
| **alert** | notifications | s'abonne à `allocation-proposed` et `service-state-changed` |
| **supervisor** | disponibilité, **MTTF / MTBF / MTTR** | sonde `/ready` de chaque service ; publie `service-state-changed` ; `/metrics` |

## Correspondance avec les critères du cours

| Critère | Ce que fait NexWatt | Où |
|---|---|---|
| App cloud native en microservices | 6 services, 1 image Docker paramétrée, état externalisé, sondes de santé | `services/`, `Dockerfile`, `k8s/services/` |
| **Zoom sur la communication entre microservices** | *Synchrone* : `optimization` → `producer`/`consumer` (invocation Dapr, retries, timeout, disjoncteur). *Asynchrone* : 4 événements Pub/Sub avec reprise et déduplication | `services/optimization/main.py`, `k8s/dapr/30-resiliency.yaml` |
| Administration — **maintenance** | mise à jour progressive sans coupure, retour arrière, historique, redémarrage | `admin.py deploy / rollback / history / restart` |
| Administration — **exploitation** | démarrer, arrêter, redimensionner, état, métriques, `X-Served-By` dans chaque réponse | `admin.py start / stop / scale / status / kill` |
| Administration — **planification** | tâche planifiée Dapr (binding cron, toutes les 60 s) qui réconcilie les données ; planification de capacité | `k8s/dapr/10-components.yaml` (`schedule`), `admin.py capacity` |
| Administration — **sécurité** | mTLS entre sidecars (Dapr Sentry), mot de passe Redis dans un Secret Kubernetes (jamais en clair), conteneurs non-root / système de fichiers en lecture seule / capacités retirées, quota, ACL Dapr optionnelle | `k8s/dapr/`, `k8s/services/`, `k8s/optional/dapr-acl.yaml` |
| Administration — **supervision** | service `supervisor` (disponibilité + fiabilité), `/metrics` Prometheus sur chaque service, sondes liveness/readiness, alertes | `services/supervisor/`, `services/alert/` |
| **MTTF, MTBF, MTTR** | mesurés en continu sur les pannes réelles ; `GET /reliability` et métriques Prometheus | `services/supervisor/reliability.py` |
| Démarrer / arrêter des microservices | `admin.py stop <service>` / `start <service>` | `scripts/admin.py` |
| Déployer de nouvelles versions | `admin.py build <service> 2.0` puis `deploy <service> 2.0` (rolling update `maxUnavailable: 0`) | `k8s/services/*.yaml` |
| Réplicas Kubernetes **selon la capacité des machines** | `requests`/`limits` pour les conteneurs **et** les sidecars Dapr, `ResourceQuota`, `LimitRange`, HPA 1→5 sur Prediction, `admin.py capacity` calcule combien de réplicas tiennent encore | `k8s/00-namespace.yaml`, `k8s/40-hpa.yaml` |
| **Fonctionnement et problèmes des liens synchrones / asynchrones** | scénario 4 de la démonstration : panne d'une dépendance, disjoncteur, événements rattrapés, données périmées | section [Démonstration](#démonstration) |

## Lancer en local (sans Kubernetes)

Prérequis : Python 3.11+, [Dapr CLI](https://docs.dapr.io/getting-started/install-dapr-cli/) et Docker Desktop (`dapr init` démarre Redis).

```powershell
pip install -r requirements.txt
dapr init
dapr run -f dapr.yaml                         # lance les 6 services + 6 sidecars
python scripts/simulate.py check              # dans un autre terminal : vérification de bout en bout
python scripts/simulate.py show               # proposition, alertes, fiabilité
```

Documentation interactive de chaque service : `http://localhost:8001/docs` (producer) … `8006` (supervisor).

## Déployer sur Kubernetes

Prérequis : Docker Desktop avec Kubernetes activé (ou minikube), `kubectl`, Dapr CLI.

```powershell
dapr init -k --runtime-version 1.15.5 --wait      # installe Dapr dans le cluster (version testée)
python scripts/admin.py build all                  # images nexwatt/<service>:1.0
python scripts/admin.py setup --expose             # namespace, secret Redis, Redis, Dapr, services, HPA, NodePorts
python scripts/admin.py status
python scripts/simulate.py --mode k8s check
```

- **minikube** : `minikube image load nexwatt/<service>:1.0` pour chaque image, `minikube addons enable metrics-server`, puis `set NEXWATT_HOST=<résultat de minikube ip>`.
- **Docker Desktop** : l'autoscaler a besoin de metrics-server :
  `kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml`
  puis `kubectl -n kube-system patch deployment metrics-server --type=json -p "[{\"op\":\"add\",\"path\":\"/spec/template/spec/containers/0/args/-\",\"value\":\"--kubelet-insecure-tls\"}]"`.
- Les services sont exposés sur `localhost:30001` (producer) … `30006` (supervisor) uniquement pour la démo.
- Chaque commande de `admin.py` affiche le `kubectl` qu'elle lance. `--dry-run` affiche sans exécuter.

## Démonstration

**1. Fonctionnement normal.** `python scripts/simulate.py --mode k8s seed` puis `show`.
La Maison A (10 kWh produits, 4 consommés) fournit 5 kWh à l'école B et 1 kWh au Bâtiment C ; il manque 2 kWh au bâtiment C et une alerte « Demande non satisfaite » apparaît. `simulate.py optimize 4` : même calcul avec une ligne limitée à 4 kWh.

**2. Montée en charge (HPA).** `python scripts/loadtest.py` et, à côté, `kubectl -n nexwatt get hpa,pods -w` : Prediction passe de 1 à plusieurs réplicas (la sortie du script liste les pods qui répondent). La charge s'arrête → retour à 1 réplica après ~ 60 s. Kubernetes réagit à une **métrique** (CPU), pas à la publication d'un événement.

**3. Pannes et MTTR.** `python scripts/admin.py kill consumer` (1 réplica : indisponibilité visible, Kubernetes recrée le pod), puis `kill producer` (2 réplicas : le service reste disponible). `simulate.py show` → section *Fiabilité* : `mttr_s`, `mttf_s`, `mtbf_s`, `availability_pct`. Répétez plusieurs pannes pour obtenir des moyennes significatives. Les mêmes valeurs sont exposées en Prometheus : `nexwatt_service_mttr_seconds{service="consumer"}`.

**4. Liens synchrone vs asynchrone.**

| Action | Observation (mesurée en local) |
|---|---|
| `admin.py stop consumer` puis `simulate.py optimize` | **503** en ~ 1 s : `service « consumer » indisponible`. Les appels suivants échouent **instantanément** (« circuit breaker is open ») pendant 10 s, même si le consumer est revenu : c'est la protection du disjoncteur. |
| `simulate.py measure maison-a production 12` pendant la panne | **201** : le producer n'a pas besoin du consumer. |
| `GET /proposal` (optimization) pendant la panne | répond avec la dernière proposition issue des événements : disponible mais **potentiellement en retard**. |
| `admin.py stop optimization`, 2 mesures, `admin.py start optimization` | les mesures sont acceptées pendant l'arrêt ; au redémarrage l'événement est livré (Redis Streams) et la proposition se met à jour : **découplage dans le temps**. |
| Rejeu d'un même événement | sans effet : mises à jour idempotentes (dernière valeur gagnante, déduplication par identifiant). |

Problèmes à expliquer : le synchrone propage les pannes et la latence (couplage temporel) ; l'asynchrone masque les pannes mais donne une **cohérence à terme** (états intermédiaires visibles, par exemple une alerte sur une proposition transitoire), une livraison « au moins une fois » (doublons à gérer) et un ordre non garanti (d'où l'horodatage des mesures).

**5. Nouvelle version.** `admin.py build producer 2.0`, `admin.py deploy producer 2.0`, puis `curl -i http://localhost:30001/health` en boucle : l'en-tête `X-App-Version` passe de 1.0 à 2.0 sans interruption. `admin.py history producer`, puis `admin.py rollback producer` pour revenir en arrière.

**6. Capacité.** `admin.py capacity` : CPU/mémoire libres du cluster, coût d'un réplica **(conteneur + sidecar Dapr)**, nombre de réplicas encore possibles par service, utilisation du quota. `admin.py scale producer 30` : les pods en trop sont refusés par le quota du namespace ou restent `Pending` faute de place sur le nœud (`kubectl -n nexwatt get events`).

## Tests et ce qui a été vérifié

```powershell
pip install -r requirements-dev.txt
python -m pytest            # 112 tests
```

- **Tests unitaires** : calcul de répartition, concurrence optimiste (ETag), événements dupliqués / anciens / invalides, calcul MTTF/MTBF/MTTR sur une chronologie connue, scripts d'administration (faux `kubectl`), cohérence manifests ↔ code (topics, ressources, quota, sondes, ports).
- **Vérifié sur un vrai Dapr 1.15.5 + Redis** (6 services, 6 sidecars, `dapr run -f dapr.yaml`) : parcours complet, écritures concurrentes, arrêt d'un service (503, disjoncteur), rattrapage des événements, tâche cron, MTTR/MTTF/MTBF. Ce test a révélé deux défauts de concurrence, corrigés et couverts par des tests.
- **Manifests Kubernetes** : validés contre les schémas officiels (kubeconform) et les CRD Dapr.

**Non vérifié** (pas de cluster ni d'accès à Docker Hub dans l'environnement de développement) : la construction des images, le déploiement sur un vrai cluster, l'HPA, la mise à jour progressive et l'ACL Dapr optionnelle. Faites `python scripts/admin.py setup` en premier et envoyez-moi les erreurs éventuelles.

## Limites connues

- Écrire l'état puis publier l'événement n'est pas atomique : si Redis tombe entre les deux, la mesure est enregistrée mais l'événement est perdu (le client reçoit une erreur et réessaie ; la réconciliation de 60 s rattrape les cas restants). Remède : patron *outbox*.
- Redis est un exemplaire unique (point de défaillance) ; la haute disponibilité de Redis n'est pas traitée.
- Le superviseur sonde le **Service** Kubernetes : la panne d'un seul pod parmi plusieurs n'est pas visible (c'est le but des réplicas). La précision de MTTR est de ± 2 s (intervalle de sondage). Le superviseur lui-même n'est pas supervisé.
- Le binding cron s'exécute dans **chaque** réplica d'optimization : la réconciliation est répétée (sans conséquence, elle est idempotente).
- L'API n'a pas d'authentification ; `GET /debug/burn` (outil de charge) est à retirer en production.
- mTLS : activé par défaut par Dapr sur Kubernetes ; à vérifier avec `dapr status -k` (service `dapr-sentry`).

## Structure du dépôt

```
common/nexwatt_common/   client Dapr, fabrique d'application (santé, métriques, abonnements)
services/<service>/      un microservice (main.py) ; optimization/allocation.py ; supervisor/reliability.py
components/  dapr.yaml   exécution locale (Dapr CLI)
k8s/                     namespace+quota, Redis, composants/configuration/résilience Dapr, services, HPA, optional/
scripts/                 admin.py, simulate.py, loadtest.py, run_service.py
tests/                   112 tests
Dockerfile               une image paramétrée par --build-arg SERVICE=...
```

---

Projet cloud native réalisé par **Roua Oueslati** dans le cadre du module *Services et administration des réseaux*.
