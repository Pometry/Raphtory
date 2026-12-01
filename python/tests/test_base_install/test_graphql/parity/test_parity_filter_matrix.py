"""Every filter shape from `filter_matrix`, at every site, gives the same answer
locally and through the server, or is refused on both with the same message."""

from itertools import product

import pytest

from _parity import GRAPH_TYPES, _run, canonical, graph_pair
from filter_matrix import SHAPES, SITES, build


@pytest.fixture(scope="module", params=GRAPH_TYPES)
def matrix_pair(request):
    with graph_pair(build, request.param) as pair:
        yield pair


# `edges.filter(f).explode()` lists updates `f` hides, which the server then
# cannot find under `f`.
EXPLODE_IGNORES_THE_FILTER = {
    "update",
    "window",
    "~update",
    "~window",
    "score & heavy",
    "score | heavy",
    "score & update",
    "heavy & update",
    "heavy | update",
    "score & window",
    "window & work",
    "~(score | window)",
    "~score & ~window",
    "~(heavy | window)",
    "~(score & (person | heavy))",
    "score & ~(person | window)",
    "~(score | (person & heavy))",
    "(score & heavy) | (person & update)",
}


def _case(shape, site):
    marks = []
    if site == "edges.filter" and shape in EXPLODE_IGNORES_THE_FILTER:
        marks.append(pytest.mark.xfail(strict=True, reason="#2952"))
    return pytest.param(shape, site, marks=marks, id=f"{shape} @ {site}")


@pytest.mark.parametrize(
    "shape, site", [_case(shape, site) for shape, site in product(SHAPES, SITES)]
)
def test_shape_parity(matrix_pair, shape, site):
    def apply(graph):
        return SITES[site](graph, SHAPES[shape]())

    local, local_error = _run(apply, matrix_pair.local)
    remote, remote_error = _run(apply, matrix_pair.remote)
    if local_error is None and remote_error is None:
        assert canonical(local) == canonical(remote)
    else:
        assert (
            local_error is not None and remote_error is not None
        ), f"local raised {local_error!r}, remote raised {remote_error!r}"
        assert str(local_error).splitlines()[0] in str(remote_error)
