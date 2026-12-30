"""Répartition des surplus : algorithme glouton par priorité.

Les calculs sont faits en Wh (entiers) pour éviter les erreurs d'arrondi.
"""


def to_wh(kwh: float) -> int:
    return round(kwh * 1000)


def to_kwh(values: dict[str, int]) -> dict[str, float]:
    return {key: wh / 1000 for key, wh in values.items()}


def allocate(buildings: list[dict], line_capacity_kwh: float | None = None) -> dict:
    """Chaque bâtiment : id, production_kwh, consumption_kwh, priority.

    line_capacity_kwh : énergie maximale pouvant transiter sur la ligne
    pendant l'intervalle simulé (None = illimitée).
    """
    balances = {
        b["id"]: to_wh(b["production_kwh"]) - to_wh(b["consumption_kwh"])
        for b in buildings
    }
    priority = {b["id"]: b["priority"] for b in buildings}
    surplus = {i: wh for i, wh in balances.items() if wh > 0}
    needs = {i: -wh for i, wh in balances.items() if wh < 0}
    capacity = None if line_capacity_kwh is None else to_wh(line_capacity_kwh)

    transfers = []
    # Les bâtiments les plus prioritaires sont servis en premier
    for target in sorted(needs, key=lambda i: (priority[i], i)):
        # On puise d'abord chez le producteur qui a le plus gros surplus
        for source in sorted(surplus, key=lambda i: (-surplus[i], i)):
            amount = min(needs[target], surplus[source])
            if capacity is not None:
                amount = min(amount, capacity)
                capacity -= amount
            if amount == 0:
                continue
            transfers.append({"from": source, "to": target, "kwh": amount / 1000})
            surplus[source] -= amount
            needs[target] -= amount

    return {
        "balances_kwh": to_kwh(balances),
        "transfers": transfers,
        "unmet_demand_kwh": to_kwh({i: wh for i, wh in needs.items() if wh > 0}),
        "unused_surplus_kwh": to_kwh({i: wh for i, wh in surplus.items() if wh > 0}),
    }
