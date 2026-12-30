"""Calcul de MTTF, MTBF, MTTR et disponibilité à partir des pannes observées.

  - une PANNE est un passage « en service » -> « hors service » ;
  - MTTF (Mean Time To Failure)    : durée moyenne de fonctionnement avant une panne ;
  - MTTR (Mean Time To Repair)     : durée moyenne d'une indisponibilité (jusqu'à la réparation) ;
  - MTBF (Mean Time Between Failures) = MTTF + MTTR ;
  - disponibilité = temps en service / temps observé.

La précision est limitée par l'intervalle entre deux sondages.
"""


def mean(values: list[float]) -> float | None:
    return round(sum(values) / len(values), 3) if values else None


class ReliabilityTracker:
    def __init__(self):
        self.records: dict[str, dict] = {}

    def observe(self, name: str, is_up: bool, now: float) -> str | None:
        """Enregistre un sondage. Renvoie « failure » ou « recovery » si l'état change."""
        state = "up" if is_up else "down"
        record = self.records.setdefault(
            name, {"state": None, "since": now, "first_seen": now, "uptimes": [], "downtimes": []}
        )
        if record["state"] is None:
            record["state"], record["since"] = state, now
            return None
        if record["state"] == state:
            return None
        duration = now - record["since"]
        if record["state"] == "up":
            record["uptimes"].append(duration)
            event = "failure"
        else:
            record["downtimes"].append(duration)
            event = "recovery"
        record["state"], record["since"] = state, now
        return event

    def last_downtime(self, name: str) -> float | None:
        downtimes = self.records.get(name, {}).get("downtimes") or []
        return round(downtimes[-1], 3) if downtimes else None

    def report(self, name: str, now: float) -> dict:
        record = self.records[name]
        current = now - record["since"]
        up = sum(record["uptimes"]) + (current if record["state"] == "up" else 0)
        down = sum(record["downtimes"]) + (current if record["state"] == "down" else 0)
        mttf, mttr = mean(record["uptimes"]), mean(record["downtimes"])
        observed = up + down
        return {
            "service": name,
            "state": record["state"],
            "state_for_s": round(current, 1),
            "failures": len(record["uptimes"]),
            "repairs": len(record["downtimes"]),
            "mttf_s": mttf,
            "mttr_s": mttr,
            "mtbf_s": round(mttf + mttr, 3) if mttf is not None and mttr is not None else None,
            "availability_pct": round(100 * up / observed, 3) if observed > 0 else None,
            "observed_s": round(observed, 1),
        }

    def reset(self) -> None:
        self.records.clear()

    # -- sauvegarde (l'historique survit à un redémarrage du superviseur) ---------
    def to_dict(self) -> dict:
        return {
            name: {"uptimes": r["uptimes"], "downtimes": r["downtimes"]}
            for name, r in self.records.items()
        }

    def load(self, saved: dict, now: float) -> None:
        for name, history in saved.items():
            past = sum(history["uptimes"]) + sum(history["downtimes"])
            self.records[name] = {
                "state": None,
                "since": now,
                "first_seen": now - past,
                "uptimes": list(history["uptimes"]),
                "downtimes": list(history["downtimes"]),
            }
