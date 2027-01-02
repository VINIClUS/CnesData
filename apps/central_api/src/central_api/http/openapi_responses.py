"""Erros já devolvidos pelas rotas, declarados para o OpenAPI."""

from typing import Any

from pydantic import BaseModel

type Responses = dict[int | str, dict[str, Any]]


class ErrorDetail(BaseModel):
    detail: str


class OAuthErrorBody(BaseModel):
    error: str
    error_description: str = ""


class RateLimitedBody(ErrorDetail):
    retry_after: int


def _errors(model: Any, *codes: int) -> Responses:
    return {code: {"model": model} for code in codes}


def detail_errors(*codes: int) -> Responses:
    """Returns: respostas `{"detail": string}` para os status informados."""
    return _errors(ErrorDetail, *codes)


def oauth_errors(*codes: int) -> Responses:
    """Returns: respostas RFC 6749 `{"error": string}` para os status informados."""
    return _errors(OAuthErrorBody, *codes)


def mixed_errors(*codes: int) -> Responses:
    """Returns: respostas que podem vir como `detail` ou como erro OAuth."""
    return _errors(ErrorDetail | OAuthErrorBody, *codes)


RATE_LIMITED = _errors(RateLimitedBody, 429)
AGENT_ERRORS = {**mixed_errors(401), **oauth_errors(503)}
EDGE_ERRORS = {**detail_errors(403, 409), **mixed_errors(401, 503)}
PROVISION_ERRORS = {**mixed_errors(400), **oauth_errors(401, 503)}
LEAD_ERRORS = {**detail_errors(400, 503), **RATE_LIMITED}
ACTIVATION_ERRORS: Responses = {
    400: {"model": ErrorDetail, "description": "`user_code_expired` ou `user_code_invalid`"},
    **detail_errors(401, 403),
    **RATE_LIMITED,
}
ACCESS_REQUEST_ERRORS = detail_errors(400, 401, 503)
ACCESS_REVIEW_ERRORS = detail_errors(400, 401, 403, 503)
SERVING_ERRORS = detail_errors(400, 401, 403, 404, 503)
ADMIN_RAW_ERRORS = detail_errors(400, 401, 409, 503)
BILLING_ERRORS = detail_errors(400, 401, 403, 404, 409, 502, 503)
WEBHOOK_ERRORS = detail_errors(400, 401, 404, 413, 503)

STRING_OR_VALIDATION_422: Responses = {
    422: {
        "description": "Validation Error",
        "content": {
            "application/json": {
                "schema": {
                    "anyOf": [
                        {"$ref": "#/components/schemas/HTTPValidationError"},
                        ErrorDetail.model_json_schema(),
                    ]
                }
            }
        },
    }
}
