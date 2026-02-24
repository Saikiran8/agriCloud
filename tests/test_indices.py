import numpy as np

from agricloud.processing import compute_evi, compute_lswi


def test_evi_formula_matches_expected_value():
    nir = np.array([0.6], dtype=np.float32)
    red = np.array([0.2], dtype=np.float32)
    blue = np.array([0.1], dtype=np.float32)

    result = compute_evi(nir, red, blue)
    expected = 2.5 * ((0.6 - 0.2) / (0.6 + (6 * 0.2) - (7.5 * 0.1) + 1))
    assert np.isclose(result[0], expected, rtol=1e-6)


def test_lswi_formula_matches_expected_value():
    nir = np.array([0.5], dtype=np.float32)
    swir = np.array([0.3], dtype=np.float32)

    result = compute_lswi(nir, swir)
    expected = (0.5 - 0.3) / (0.5 + 0.3)
    assert np.isclose(result[0], expected, rtol=1e-6)
