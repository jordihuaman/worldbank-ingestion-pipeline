class PipelineError(Exception):
    """Error base del pipeline."""


class ApiRequestError(PipelineError):
    """Error al consultar la API después de agotar reintentos."""


class ValidationError(PipelineError):
    """Error cuando los datos no cumplen las reglas de calidad."""