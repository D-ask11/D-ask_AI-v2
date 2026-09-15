"""Hand-computed S0 fixtures; no real embeddings or benchmark execution."""
import unittest
import numpy as np
from scripts.s0_search import search


def chunks(owners):
    return [dict(chunk_id=f"c{i}", document_id=d) for i, d in enumerate(owners)]


class S0Tests(unittest.TestCase):
    def fixture(self):
        owners = ["a", "a", "b", "c", "d", "e", "f"]
        vectors = np.array([[0, 1], [10, 0], [3, 4], [-1, 0], [0, -2], [4, 3], [-3, 4]])
        return chunks(owners), vectors, sorted(set(owners))

    def test_cosine_exhaustive_max_dedup_and_k(self):
        records, vectors, domain = self.fixture()
        result = search([[7, 0]], vectors, records, document_ids=domain)
        row = result.queries[0]
        np.testing.assert_allclose([s for _, s in row.chunk_scores], [0, 1, .6, -1, 0, .8, -.6])
        self.assertEqual([d for d, _ in row.documents], ["a", "e", "b", "d", "f", "c"])
        self.assertEqual(len(row.chunk_scores), 7)
        self.assertEqual(len(row.documents), 6)
        for k, expected in [(1, ["a"]), (3, ["a", "e", "b"]),
                            (5, ["a", "e", "b", "d", "f"]),
                            (20, ["a", "e", "b", "d", "f", "c"])]:
            with self.subTest(k=k):
                self.assertEqual([d for d, _ in row.documents[:k]], expected)

    def test_exact_tie_unicode_order(self):
        domain = ["가", "é", "a", "Z", "e\u0301"]
        result = search([[1, 0]], [[1, 0]] * 5, chunks(domain), document_ids=domain)
        self.assertEqual(result.queries[0].documents, tuple((d, 1.) for d in sorted(domain)))

    def test_repeat_and_shuffle_scores_identical(self):
        records, vectors, domain = self.fixture()
        queries = [[1, 2], [-3, 1]]
        expected = search(queries, vectors, records, document_ids=domain)
        rng = np.random.default_rng(5)
        for _ in range(10):
            self.assertEqual(search(queries, vectors, records, document_ids=domain), expected)
            order = rng.permutation(len(records))
            self.assertEqual(search(queries, vectors[order], [records[i] for i in order],
                                    document_ids=domain[::-1]), expected)

    def test_zero_chunks_and_empty_index(self):
        r = search([[1, 0]], [[-1, 0]], chunks(["old"]), document_ids=["old", "empty"])
        self.assertEqual(r.queries[0].documents, (("old", -1.),))
        self.assertEqual(r.zero_chunk_document_ids, ("empty",))
        r = search([[1, 0]], np.empty((0, 2)), [], document_ids=["empty"])
        self.assertEqual(r.queries[0].documents, ())
        self.assertEqual(r.zero_chunk_document_ids, ("empty",))

    def test_no_metadata_filtering(self):
        records = chunks(["old", "new"])
        records[0].update(topic_slug="x", target_academic_year=2000, published_at="2000-01-01")
        records[1].update(topic_slug="y", supersedes="old", latest=True)
        r = search([[1, 0]], [[1, 0], [-1, 0]], records, document_ids=["old", "new"])
        self.assertEqual(r.queries[0].documents, (("old", 1.), ("new", -1.)))

    def test_shape_rejection(self):
        for q, v in [([1, 0], [[1, 0]]), ([[1, 0]], [1, 0]),
                     ([[1, 0]], [[1, 0, 0]]), ([[1, 0]], [[1, 0], [1, 0]]),
                     ([[]], [[]])]:
            with self.subTest(q=q, v=v), self.assertRaises(ValueError):
                search(q, v, chunks(["a"]), document_ids=["a"])

    def test_nan_inf_zero_and_invalid_dtype_rejection(self):
        for bad in [[[np.nan, 1]], [[np.inf, 1]], [[-np.inf, 1]], [[0, 0]],
                    [[True, False]], [[1j, 0]], [["1", "0"]]]:
            for query in [True, False]:
                with self.subTest(bad=bad, query=query), self.assertRaises(ValueError):
                    search(bad if query else [[1, 0]], [[1, 0]] if query else bad,
                           chunks(["a"]), document_ids=["a"])

    def test_invalid_chunk_identity(self):
        for records in [[{}], [dict(chunk_id="", document_id="a")],
                        [dict(chunk_id=1, document_id="a")],
                        [dict(chunk_id="x", document_id="missing")],
                        [dict(chunk_id="x", document_id=[])],
                        [dict(chunk_id="x", document_id="a")] * 2]:
            with self.subTest(records=records), self.assertRaises(ValueError):
                search([[1, 0]], [[1, 0]] * len(records), records, document_ids=["a"])

    def test_candidate_independent_dimensions(self):
        for dim in [2, 1024, 1792]:
            vector = np.zeros((1, dim)); vector[0, 0] = 2
            r = search(vector, vector, chunks(["a"]), document_ids=["a"])
            self.assertEqual(r.queries[0].documents, (("a", 1.),))

    def test_extreme_finite_vectors_and_no_mutation(self):
        for magnitude in [1e308, 1e-308]:
            vector = np.array([[magnitude, magnitude]])
            before = vector.copy()
            r = search(vector, vector, chunks(["a"]), document_ids=["a"])
            self.assertAlmostEqual(r.queries[0].documents[0][1], 1.)
            np.testing.assert_array_equal(vector, before)


if __name__ == "__main__":
    unittest.main()
