"""Group resources with a limit on the number of parallel jobs (--group-max-parallel)."""

from types import SimpleNamespace

from snakemake.resources import GroupResources, Resources


def _job(**res):
    return SimpleNamespace(resources=res, pipe_group=None)


def _layered(levels, max_parallel=None, **constraints):
    return GroupResources.basic_layered(
        toposorted_jobs=levels,
        constraints=Resources.from_mapping(constraints),
        run_local=False,
        additive_resources=["runtime"],
        sortby=["runtime"],
        max_parallel=max_parallel,
    )


# 20 independent jobs (one toposort level), e.g. one rule packed with
# --group-components
PACK = [[_job(_cores=1, mem_mb=2000, runtime=3) for _ in range(20)]]


def test_default_assumes_all_jobs_in_parallel():
    res = _layered(PACK)
    assert res["_cores"] == 20
    assert res["mem_mb"] == 40000
    assert res["runtime"] == 3


def test_max_parallel_1_runs_jobs_one_after_another():
    res = _layered(PACK, max_parallel=1)
    assert res["_cores"] == 1
    assert res["mem_mb"] == 2000
    assert res["runtime"] == 60
    assert "_group_parallel_slot" not in res


def test_max_parallel_n_sizes_for_n_jobs_at_a_time():
    res = _layered(PACK, max_parallel=4)
    assert res["_cores"] == 4
    assert res["mem_mb"] == 8000
    assert res["runtime"] == 15  # 5 layers of 3 min


def test_max_parallel_combines_with_global_constraints():
    # 4 slots, but only 2 cores available: 2 jobs per layer
    res = _layered(PACK, max_parallel=4, _cores=2)
    assert res["_cores"] == 2
    assert res["runtime"] == 30


def test_chain_levels_are_summed():
    # 3 chains of sort (10 min) -> index (2 min), run one job at a time
    levels = [
        [_job(_cores=2, mem_mb=6000, runtime=10) for _ in range(3)],
        [_job(_cores=1, mem_mb=1000, runtime=2) for _ in range(3)],
    ]
    res = _layered(levels, max_parallel=1)
    assert res["_cores"] == 2
    assert res["mem_mb"] == 6000
    assert res["runtime"] == 36
