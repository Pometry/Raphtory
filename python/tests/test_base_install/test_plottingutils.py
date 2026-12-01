import pytest
from raphtory import plottingutils


@pytest.mark.parametrize(
    "observations, cdf, ccdf",
    [
        ([1, 2, 3, 4], [1, 2, 3, 4], [4, 3, 2, 1]),
        ([1, 1, 2], [2, 2, 3], [3, 3, 1]),
        ([5], [1], [1]),
    ],
)
def test_cdf_and_ccdf_count_the_observations(observations, cdf, ccdf):
    n = len(observations)
    assert plottingutils.cdf(observations, normalised=False)[1].tolist() == cdf
    assert plottingutils.ccdf(observations, normalised=False)[1].tolist() == ccdf
    assert plottingutils.cdf(observations)[1].tolist() == [c / n for c in cdf]
    assert plottingutils.ccdf(observations)[1].tolist() == [c / n for c in ccdf]


@pytest.mark.parametrize(
    "observations, y",
    [
        ([1, 1, 1, 1], [0.0, 0.25, 0.5, 0.75, 1.0]),
        ([0, 0, 0, 4], [0.0, 0.0, 0.0, 0.0, 1.0]),
        ([5], [0.0, 1.0]),
    ],
)
def test_lorenz_runs_from_the_origin_to_one(observations, y):
    x, lorenz_y = plottingutils.lorenz(observations)
    n = len(observations)
    assert x.tolist() == [i / n for i in range(n + 1)]
    assert lorenz_y.tolist() == y


@pytest.mark.parametrize(
    "num, text",
    [
        (0, "0.0"),
        (999, "999.0"),
        (24134, "24.1K"),
        (-1500, "-1.5K"),
        (3_200_000, "3.2M"),
    ],
)
def test_human_format(num, text):
    assert plottingutils.human_format(num) == text


@pytest.mark.parametrize(
    "number, text",
    [
        (1, "1st"),
        (2, "2nd"),
        (3, "3rd"),
        (4, "4th"),
        (11, "11th"),
        (13, "13th"),
        (21, "21st"),
        (112, "112th"),
    ],
)
def test_ordinal_number(number, text):
    assert plottingutils.ordinal_number(number) == text


# Motif i has count i * 1000, laid out as in Paranjape et al.
MOTIF_GRID = [
    [8, 9, 32, 36, 17, 16],
    [10, 11, 34, 38, 19, 18],
    [13, 12, 21, 20, 33, 37],
    [15, 14, 23, 22, 35, 39],
    [26 + 29, 27 + 28, 5, 4, 3, 2],
    [24 + 31, 25 + 30, 7, 6, 1, 0],
]


def test_global_motif_heatplot_matches_expected_layout():
    matplotlib = pytest.importorskip("matplotlib")
    pytest.importorskip("seaborn")
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.offsetbox import AnnotationBbox

    motifs = [i * 1000 for i in range(40)]
    expected = [[c * 1000 for c in row] for row in MOTIF_GRID]
    assert plottingutils.to_motif_matrix(motifs).tolist() == expected
    assert plottingutils.to_motif_matrix(motifs).sum() == sum(motifs)

    ax = plottingutils.global_motif_heatplot(motifs)
    try:
        assert ax.collections[0].get_array().reshape(6, 6).tolist() == expected
        labels = [t.get_text() for t in ax.texts]
        assert labels == [
            plottingutils.human_format(v) for row in expected for v in row
        ]
        assert labels[:3] == ["8.0K", "9.0K", "32.0K"] and labels[-1] == "0.0"
        assert labels[24] == "55.0K"
        icons = [a for a in ax.artists if isinstance(a, AnnotationBbox)]
        assert len(icons) == 12
    finally:
        plt.close(ax.figure)
