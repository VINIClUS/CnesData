"""Testes de integração leve para central_api via TestClient (PROFILE=aws)."""

from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from slowapi.errors import RateLimitExceeded

from central_api.http.ratelimit import rate_limit_handler
from cnes_domain.kernel.types import TenantId


def _make_app():
    with patch("central_api.app.init_telemetry"):
        from central_api.app import create_app

        return create_app()


@pytest.fixture
def app():
    return _make_app()


class TestHealthEndpoint:
    def test_health_responde_ok_sem_banco_e_mantem_contrato_do_smoke(
        self,
        app,
        assert_query_limit,
    ):
        resp = TestClient(app).get("/api/v1/system/health")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "ok"
        assert body["db_connected"] is True
        assert "timestamp" in body
        assert_query_limit(resp, 15)


class TestBootPorPerfil:
    @pytest.mark.parametrize("profile", [None, "", "dev", "legacy", "local"])
    def test_boot_sem_perfil_aws_falha_com_profile_required(
        self,
        monkeypatch,
        profile,
    ):
        if profile is None:
            monkeypatch.delenv("PROFILE", raising=False)
        else:
            monkeypatch.setenv("PROFILE", profile)
        with pytest.raises(ValueError, match="code=profile_required"), TestClient(_make_app()):
            pass


_ADMIN_KEY = "token-configurado"
_ENQUEUE_PATH = "/api/v1/admin/raw-jobs/enqueue"
_ENQUEUE_BODY = {"tenant_id": "354130", "agent_id": "agent-1", "competencia": "2026-02"}


class TestAdminTokenGuard:
    @pytest.fixture
    def app(self):
        from central_api.routes.raw_jobs import get_control_plane

        application = _make_app()
        application.dependency_overrides[get_control_plane] = MagicMock
        return application

    @pytest.mark.parametrize(
        "headers",
        [
            {},
            {"X-Admin-Token": "test-admin"},
            {"X-Admin-Token": ""},
        ],
    )
    def test_admin_rejeita_token_ausente_ou_invalido(self, app, monkeypatch, headers):
        from cnes_infra import config

        monkeypatch.setattr(config, "ADMIN_TOKEN", _ADMIN_KEY)
        resp = TestClient(app).post(_ENQUEUE_PATH, json=_ENQUEUE_BODY, headers=headers)
        assert resp.status_code == 401
        assert resp.json()["detail"] == "admin_token_required"

    def test_admin_desativado_sem_token_configurado(self, app, monkeypatch):
        from cnes_infra import config

        monkeypatch.setattr(config, "ADMIN_TOKEN", "")
        resp = TestClient(app).post(
            _ENQUEUE_PATH,
            json=_ENQUEUE_BODY,
            headers={"X-Admin-Token": ""},
        )
        assert resp.status_code == 503
        assert resp.json()["detail"] == "admin_disabled"


class TestTenantHeader:
    def test_header_x_tenant_id_sozinho_nao_define_tenant(self, app):
        from cnes_domain.kernel.tenant import tenant_id_ctx

        @app.get("/__tenant_probe")
        def probe() -> dict:
            return {"tenant": tenant_id_ctx.get(None)}

        token = tenant_id_ctx.set(TenantId("000000"))
        try:
            resp = TestClient(app).get(
                "/__tenant_probe",
                headers={"X-Tenant-Id": "354130"},
            )
        finally:
            tenant_id_ctx.reset(token)
        assert resp.status_code == 200
        assert resp.json() == {"tenant": "000000"}


class TestRotasDeAtivacao:
    def test_ativacao_existe_so_em_api_v1(self, app):
        paths = app.openapi()["paths"]

        assert [path for path in paths if "activate" in path] == ["/api/v1/activate/confirm"]
        assert set(paths["/api/v1/activate/confirm"]) == {"post"}

    def test_app_registra_handler_de_rate_limit_com_retry_after(self, app):
        assert app.exception_handlers[RateLimitExceeded] is rate_limit_handler

    def test_device_flow_continua_na_raiz(self, app):
        paths = app.openapi()["paths"]

        assert {path for path in paths if "oauth" in path} == {
            "/oauth/device_authorization",
            "/oauth/token",
        }
        assert set(paths["/oauth/device_authorization"]) == {"post"}
        assert set(paths["/oauth/token"]) == {"post"}

    def test_rota_de_ativacao_na_origem_nao_existe(self, app):
        response = TestClient(app).post(
            "/activate/confirm",
            json={"user_code": "WDJB-MJHT", "tenant_id": "354130"},
        )

        assert response.status_code == 404
