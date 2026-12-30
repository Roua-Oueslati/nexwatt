from services.optimization.allocation import allocate


def building(building_id, production, consumption, priority):
    return {"id": building_id, "production_kwh": production,
            "consumption_kwh": consumption, "priority": priority}


NOON = [
    building("maison-a", 10, 4, 3),
    building("ecole-b", 2, 7, 1),
    building("batiment-c", 0, 3, 2),
]


def test_noon_example():
    result = allocate(NOON)
    assert result["transfers"] == [
        {"from": "maison-a", "to": "ecole-b", "kwh": 5.0},
        {"from": "maison-a", "to": "batiment-c", "kwh": 1.0},
    ]
    assert result["unmet_demand_kwh"] == {"batiment-c": 2.0}
    assert result["unused_surplus_kwh"] == {}


def test_line_capacity_is_respected():
    result = allocate(NOON, line_capacity_kwh=4)
    assert result["transfers"] == [{"from": "maison-a", "to": "ecole-b", "kwh": 4.0}]
    assert result["unused_surplus_kwh"] == {"maison-a": 2.0}


def test_no_surplus_means_no_transfer():
    result = allocate([building("x", 0, 2, 1)])
    assert result["transfers"] == []
    assert result["unmet_demand_kwh"] == {"x": 2.0}


def test_decimals_stay_exact():
    result = allocate([building("p", 0.3, 0, 5), building("c", 0, 0.1, 1)])
    assert result["unused_surplus_kwh"] == {"p": 0.2}
