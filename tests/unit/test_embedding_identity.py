"""Model identity is the pinned revision, not the library package version."""

from importlib.metadata import version

from analytical_data_platform.engines.pandas_gold_embeddings import ArticleEmbedder
from analytical_data_platform.rules.arr import arr_rejection_reason
from analytical_data_platform.rules.embeddings import MODEL_NAME, MODEL_REVISION


def test_embedder_uses_the_pinned_model_revision() -> None:
    embedder = ArticleEmbedder()
    assert embedder.model_name == MODEL_NAME
    assert embedder.model_version == MODEL_REVISION
    assert embedder.model_version != version("sentence-transformers")


def test_arr_rejection_reason_splits_missing_from_invalid() -> None:
    assert arr_rejection_reason("MISSING") == "MISSING_ARR"
    assert arr_rejection_reason("INVALID_FORMAT") == "INVALID_ARR"
    assert arr_rejection_reason("VALID") == "INVALID_ARR"
