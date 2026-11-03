"""Variantes das credenciais do operador: só a peça pedida muda, nada vaza em repr."""

import pytest

from tests.integration.aws_capability import _production as production
from tests.integration.aws_capability._b1_testing import operator_environment
from tests.integration.aws_capability._production_testing import environment
from tests.integration.aws_capability._safety import SafetyFailure
from tests.integration.aws_capability._testing import Lab
from tests.integration.aws_capability.services import AwsCommands

SECRET_KEY, TOKEN_KEY = production.CREDENTIAL_KEYS[1:]


def operator() -> dict[str, str]:
    return {**environment(), **operator_environment()}


def built(lab: Lab, name: str) -> AwsCommands:
    port = production.variant_factory(lab.spec, operator())(name)
    assert isinstance(port, AwsCommands)
    assert (port.region, port.timeout) == ("us-east-2", production.COMMAND_TIMEOUT)
    return port


@pytest.mark.parametrize(
    ("name", "key"), [("wrong_secret", SECRET_KEY), ("forged_token", TOKEN_KEY)]
)
def test_variante_troca_so_a_credencial_pedida_por_outra_do_mesmo_tamanho(
    lab: Lab, name: str, key: str
) -> None:
    values = operator()
    changed = dict(built(lab, name).environment)
    assert changed[key] != values[key]
    assert len(changed[key]) == len(values[key])
    assert {k: v for k, v in changed.items() if k != key} == {
        k: v for k, v in values.items() if k != key
    }


def test_variante_sem_token_remove_so_o_token(lab: Lab) -> None:
    values = operator()
    changed = dict(built(lab, "no_token").environment)
    assert TOKEN_KEY not in changed
    assert changed == {k: v for k, v in values.items() if k != TOKEN_KEY}


def test_variante_forjada_muda_a_cada_construcao(lab: Lab) -> None:
    factory = production.variant_factory(lab.spec, operator())
    first, second = factory("forged_token"), factory("forged_token")
    assert isinstance(first, AwsCommands)
    assert isinstance(second, AwsCommands)
    assert first.environment[TOKEN_KEY] != second.environment[TOKEN_KEY]


@pytest.mark.parametrize("name", ["", "operator", "WRONG_SECRET", "no-token"])
def test_variante_desconhecida_e_recusada(lab: Lab, name: str) -> None:
    with pytest.raises(SafetyFailure) as error:
        production.variant_factory(lab.spec, operator())(name)
    assert error.value.reason == "variant_invalid"


@pytest.mark.parametrize("name", ["wrong_secret", "no_token", "forged_token"])
def test_variante_nao_expoe_credenciais_em_repr(lab: Lab, name: str) -> None:
    port = built(lab, name)
    text = repr(port)
    keys = ("AWS_ACCESS_KEY_ID", SECRET_KEY, TOKEN_KEY)
    assert not any(port.environment[key] in text for key in keys if key in port.environment)
    assert "do-not-log" not in text
