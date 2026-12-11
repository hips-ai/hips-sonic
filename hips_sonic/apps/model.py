"""Model: refused on HIPS until cached models are offered.

kept so a project written for the upstream api fails with the reason at
the line that names a model, not with an import error.
"""

from typing import Any

from .errors import MODEL_REFUSED, NotOffered


class Model:
    """refused: the image and its network volume carry the worker's model."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        raise NotOffered("Model", MODEL_REFUSED)


def model_reference(model: Any) -> Any:
    raise NotOffered("model=", MODEL_REFUSED)
