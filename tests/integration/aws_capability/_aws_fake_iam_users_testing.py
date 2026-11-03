"""Usuários IAM e chaves de acesso da fronteira com estado, com propagação por serviço."""

from collections.abc import Mapping
from dataclasses import dataclass, field

from tests.integration.aws_capability._aws_fake_types_testing import (
    denied,
    good,
    linger,
    still_visible,
)
from tests.integration.aws_capability._b1_testing import ACCOUNT, BOUNDARY_ARN
from tests.integration.aws_capability._service_contracts import Reply

PATH = "/cnesdata-cap/"
VARIANT_CODES = {
    "wrong_secret": {
        "sts": "SignatureDoesNotMatch",
        "dynamodb": "InvalidSignatureException",
        "s3": "SignatureDoesNotMatch",
    },
    "no_token": {
        "sts": "InvalidClientTokenId",
        "dynamodb": "UnrecognizedClientException",
        "s3": "InvalidAccessKeyId",
    },
    "forged_token": {
        "sts": "InvalidClientTokenId",
        "dynamodb": "UnrecognizedClientException",
        "s3": "InvalidToken",
    },
}
UNKNOWN_KEY_CODES = VARIANT_CODES["no_token"]
DENIED_CODES = {"dynamodb": "AccessDeniedException", "s3": "AccessDenied"}


@dataclass
class FakeKey:
    secret: str
    created: int
    deactivated: int | None = None


@dataclass
class FakeUser:
    tags: dict[str, str]
    keys: dict[str, FakeKey] = field(default_factory=dict)


def _family(service: str) -> str:
    return "s3" if service == "s3api" else service


class IamUserHandlers:
    users: dict[str, FakeUser]
    counter: int
    key_lag: dict[str, int]
    keys_made: int
    role_absent_polls: int
    lingering: dict[str, int]

    def credential_rejection(self, service: str, who: str) -> str | None:
        if who.startswith("variant:"):
            return VARIANT_CODES[who.removeprefix("variant:")][_family(service)]
        if not who.startswith("key:"):
            return None
        key = self._access_key(who.removeprefix("key:"))
        lag = self.key_lag.get(_family(service), 0)
        recognized = (
            key is not None
            and self.counter >= key.created + lag
            and (key.deactivated is None or self.counter < key.deactivated + lag)
        )
        if not recognized:
            return UNKNOWN_KEY_CODES[_family(service)]
        return DENIED_CODES.get(_family(service))

    def key_who(self, credentials: Mapping[str, str]) -> str:
        key_id = credentials["AWS_ACCESS_KEY_ID"]
        key = self._access_key(key_id)
        assert key is not None
        assert key.secret == credentials["AWS_SECRET_ACCESS_KEY"]
        return f"key:{key_id}"

    def _access_key(self, key_id: str) -> FakeKey | None:
        for user in self.users.values():
            if key_id in user.keys:
                return user.keys[key_id]
        return None

    def _user_row(self, name: str) -> dict:
        return {
            "UserName": name,
            "Path": PATH,
            "Arn": f"arn:aws:iam::{ACCOUNT}:user{PATH}{name}",
            "PermissionsBoundary": {
                "PermissionsBoundaryType": "Policy",
                "PermissionsBoundaryArn": BOUNDARY_ARN,
            },
        }

    def _iam_create_user(self, payload: dict, who: str) -> Reply:
        assert payload["Path"] == PATH
        assert payload["PermissionsBoundary"] == BOUNDARY_ARN
        assert payload["Tags"]
        name = payload["UserName"]
        if name in self.users:
            return denied("EntityAlreadyExists")
        self.users[name] = FakeUser({item["Key"]: item["Value"] for item in payload["Tags"]})
        return good({"User": self._user_row(name)})

    def _iam_get_user(self, payload: dict, who: str) -> Reply:
        name = payload["UserName"]
        if name in self.users:
            return good({"User": self._user_row(name)})
        if still_visible(self.lingering, f"user/{name}"):
            return good({"User": {"UserName": name}})
        return denied("NoSuchEntity")

    def _iam_list_user_tags(self, payload: dict, who: str) -> Reply:
        user = self.users.get(payload["UserName"])
        if user is None:
            return denied("NoSuchEntity")
        tags = [{"Key": key, "Value": value} for key, value in user.tags.items()]
        return good({"Tags": tags, "IsTruncated": False})

    def _iam_list_users(self, payload: dict, who: str) -> Reply:
        rows = [{"UserName": name, "Path": PATH} for name in self.users]
        return good({"Users": rows, "IsTruncated": False})

    def _iam_create_access_key(self, payload: dict, who: str) -> Reply:
        name = payload["UserName"]
        user = self.users.get(name)
        if user is None:
            return denied("NoSuchEntity")
        if len(user.keys) >= 2:
            return denied("LimitExceeded")
        self.keys_made += 1
        key_id = f"AKIAFAKEUSERKEY{self.keys_made:05d}"
        secret = f"FAKE_USER_SECRET_{self.keys_made}_CANARY"
        user.keys[key_id] = FakeKey(secret, self.counter)
        key = {"UserName": name, "AccessKeyId": key_id, "Status": "Active"}
        return good({"AccessKey": {**key, "SecretAccessKey": secret}})

    def _iam_update_access_key(self, payload: dict, who: str) -> Reply:
        user = self.users.get(payload["UserName"])
        key = None if user is None else user.keys.get(payload["AccessKeyId"])
        if key is None:
            return denied("NoSuchEntity")
        assert payload["Status"] in {"Active", "Inactive"}
        key.deactivated = self.counter if payload["Status"] == "Inactive" else None
        return good()

    def _iam_list_access_keys(self, payload: dict, who: str) -> Reply:
        user = self.users.get(payload["UserName"])
        if user is None:
            return denied("NoSuchEntity")
        rows = [
            {"AccessKeyId": key_id, "Status": "Active" if key.deactivated is None else "Inactive"}
            for key_id, key in user.keys.items()
        ]
        return good({"AccessKeyMetadata": rows, "IsTruncated": False})

    def _iam_delete_access_key(self, payload: dict, who: str) -> Reply:
        user = self.users.get(payload["UserName"])
        if user is None or payload["AccessKeyId"] not in user.keys:
            return denied("NoSuchEntity")
        del user.keys[payload["AccessKeyId"]]
        return good()

    def _iam_delete_user(self, payload: dict, who: str) -> Reply:
        name = payload["UserName"]
        user = self.users.get(name)
        if user is None:
            return denied("NoSuchEntity")
        if user.keys:
            return denied("DeleteConflict")
        del self.users[name]
        linger(self.lingering, f"user/{name}", self.role_absent_polls)
        return good()
