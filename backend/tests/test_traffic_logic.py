from app.main import band, green_time, make_lanes

def test_density_bands_and_adaptive_green():
    assert [band(n) for n in (0,5,6,15,16,25,26)] == ["LOW","LOW","MODERATE","MODERATE","HIGH","HIGH","CRITICAL"]
    assert [green_time(n) for n in (5,6,16,26)] == [15,25,40,60]

def test_lane_data_is_safe_and_complete():
    lanes=make_lanes([-2,7,29,80])
    assert [l["count"] for l in lanes] == [0,7,29,40]
    assert [l["direction"] for l in lanes] == ["North","East","South","West"]
    assert all(set(l["vehicles"]) == {"Car","Motorcycle","Bus","Truck"} for l in lanes)
