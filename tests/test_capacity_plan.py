"""Unit tests for capacity selection (dedicated first, on-demand fallback)."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import capacity_plan as cp  # noqa: E402

OD = {"id": "od", "type": "ondemand", "name": "Ondemand Capacity", "status": "active",
      "ondemand_details": {"flavor": "mx2.16x128", "resource_limit": {"cores": "8", "memory": "32"}}}
DED = {"id": "ded", "type": "dedicated", "name": "team-dedicated", "status": "active",
       "dedicated_details": {"flavor": "bx2.16x64", "min_nodes": 1, "max_nodes": 2}}  # 32 cores / 128 GB


def app(state, cap_id, drv=1, n=2, exe=4, mem="8g"):
    return {"state": state, "capacity": {"id": cap_id},
            "application_details": {"conf": {"spark.driver.cores": str(drv), "spark.executor.instances": str(n),
                                             "spark.executor.cores": str(exe), "spark.executor.memory": mem,
                                             "spark.driver.memory": "4g"}}}


def test_parse_and_request():
    assert cp.parse_mem_gb("4096m", 0) == 4 and cp.parse_mem_gb("8G", 0) == 8 and cp.parse_mem_gb("2", 0) == 2
    assert cp.job_request({"spark.driver.cores": "1", "spark.executor.instances": "2", "spark.executor.cores": "4",
                           "spark.driver.memory": "4g", "spark.executor.memory": "8g"}) == (9, 20.0)
    assert cp.capacity_size(DED) == (32, 128.0)
    assert cp.capacity_size({**DED, "dedicated_details": {"flavor": "ibm.mx2.32x256", "max_nodes": 1}}) == (32, 256.0)


def test_auto_uses_dedicated_when_it_fits():
    cap, why = cp.choose([OD, DED], [app("running", "ded")], (9, 20.0))  # 9/20 in use -> 23/108 free
    assert cap["id"] == "ded" and "dedicated" in why


def test_auto_falls_back_to_ondemand_when_full():
    busy = [app("running", "ded", n=3, exe=8), app("accepted", "ded")]  # 25 + 9 = 34 cores > 32
    cap, why = cp.choose([OD, DED], busy, (9, 20.0))
    assert cap["id"] == "od" and "on-demand" in why and "team-dedicated has 0 cores" in why


def test_finished_jobs_do_not_count():
    cap, _ = cp.choose([OD, DED], [app("finished", "ded", n=10, exe=8)], (9, 20.0))
    assert cap["id"] == "ded"


def test_job_bigger_than_dedicated_goes_ondemand_and_dedicated_only_refuses():
    cap, _ = cp.choose([OD, DED], [], (40, 20.0))
    assert cap["id"] == "od"
    cap, why = cp.choose([OD, DED], [], (40, 20.0), mode="dedicated")
    assert cap is None and "no dedicated capacity can fit" in why


def test_no_dedicated_capacity():
    cap, why = cp.choose([OD], [], (3, 12.0))
    assert cap["id"] == "od" and "no dedicated capacity" in why


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn()
    print("all passed")
