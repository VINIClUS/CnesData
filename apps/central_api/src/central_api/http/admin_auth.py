"""Token administrativo das rotas internas."""

from hmac import compare_digest

from fastapi import Header, HTTPException

from cnes_infra import config


def require_admin_token(x_admin_token: str | None = Header(None)) -> None:
    if not config.ADMIN_TOKEN:
        raise HTTPException(status_code=503, detail="admin_disabled")
    if not compare_digest(
        (x_admin_token or "").encode(),
        config.ADMIN_TOKEN.encode(),
    ):
        raise HTTPException(status_code=401, detail="admin_token_required")
