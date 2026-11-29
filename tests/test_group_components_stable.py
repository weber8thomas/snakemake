"""--group-components must not grow packs on repeated DAG postprocessing."""

from types import SimpleNamespace

import snakemake.api  # noqa: F401  (loads dag and workflow in the right order)
from snakemake.dag import DAG
from snakemake.jobs import GroupJobFactory


class _Job:
    def __init__(self, name, dag):
        self.name = name
        self.dag = dag

    def __repr__(self):
        return self.name


def _fake_dag(n_cells, n_components):
    workflow = SimpleNamespace(
        execution_settings=SimpleNamespace(attempt=1),
        parent_groupids={},
        group_settings=SimpleNamespace(group_components={"per_cell": n_components}),
        global_resources={},
    )
    dag = SimpleNamespace(
        workflow=workflow,
        group_job_factory=GroupJobFactory(),
        toposorted=lambda jobs, inherit_pipe_dependencies=True: [list(jobs)],
        _group={},
    )
    cells = [_Job(f"cell{i}", dag) for i in range(n_cells)]
    return dag, cells


def _update_groups(dag, cells):
    # what DAG.update_groups() does for independent one-job components
    dag._group = {
        c: dag.group_job_factory.new("per_cell", [c], dag.workflow.global_resources)
        for c in cells
    }
    DAG._update_group_components(dag)
    return sorted(len(g.jobs) for g in set(dag._group.values()))


def test_pack_sizes_stay_the_same_across_postprocess_calls():
    dag, cells = _fake_dag(n_cells=40, n_components=5)
    first = _update_groups(dag, cells)
    assert first == [5] * 8
    # every finished job triggers DAG.postprocess() -> update_groups()
    for _ in range(3):
        assert _update_groups(dag, cells) == first
