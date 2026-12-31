"""Statements das policies de runtime espelhadas de task-roles.tf; só os ARNs mudam."""

from collections.abc import Mapping, Sequence
from typing import Any

AUDIT_DDB = "cap-audit-ddb"
API_DDB = "cap-api-ddb"
UNIT_DDB = "cap-unit-ddb"
AUDIT_S3 = "cap-audit-s3"
API_S3 = "cap-api-s3"
UNIT_S3 = "cap-unit-s3"
RECOVERY_S3 = "cap-recovery-s3"
DATA_PREFIXES = ("raw/*", "tmp/*", "normalized/*", "reconciliation/*", "serving/*")
PUBLISH_PREFIXES = ("tmp/*", "normalized/*", "reconciliation/*", "serving/*")
LEADING_KEYS = "dynamodb:LeadingKeys"
PRESENT = {"Null": {LEADING_KEYS: "false"}}


def table_arn(region: str, account: str, name: str) -> str:
    return f"arn:aws:dynamodb:{region}:{account}:table/{name}"


def index_arn(table: str, index: str) -> str:
    return f"{table}/index/{index}"


def audit_dynamodb(table: str) -> list[dict[str, Any]]:
    return [
        {
            "Effect": "Allow",
            "Action": "dynamodb:Query",
            "Resource": index_arn(table, "gsi6"),
            "Condition": {
                "ForAllValues:StringEquals": {LEADING_KEYS: ["OUTBOX#PENDING"]},
                **PRESENT,
            },
        },
        {
            "Effect": "Allow",
            "Action": ["dynamodb:GetItem", "dynamodb:UpdateItem"],
            "Resource": table,
            "Condition": {
                "ForAllValues:StringEquals": {LEADING_KEYS: ["TENANT#_GLOBAL", "OUTBOX#CURSOR"]},
                **PRESENT,
            },
        },
    ]


def api_dynamodb(table: str) -> list[dict[str, Any]]:
    return [
        {
            "Effect": "Allow",
            "Action": "dynamodb:Query",
            "Resource": index_arn(table, "gsi1"),
            "Condition": {"ForAllValues:StringLike": {LEADING_KEYS: ["USER#*"]}, **PRESENT},
        },
        {
            "Effect": "Allow",
            "Action": "dynamodb:GetItem",
            "Resource": table,
            "Condition": {"ForAllValues:StringLike": {LEADING_KEYS: ["TENANT#*"]}, **PRESENT},
        },
    ]


def unit_dynamodb(table: str) -> list[dict[str, Any]]:
    keys = [
        "TENANT#*",
        "TENANT#*#RUN#*",
        "TENANT#_GLOBAL",
        "ENV#prod#FENCE",
        "ENV#prod#SEMAPHORE",
    ]
    return [
        {
            "Effect": "Allow",
            "Action": [
                "dynamodb:GetItem",
                "dynamodb:Query",
                "dynamodb:ConditionCheckItem",
                "dynamodb:PutItem",
                "dynamodb:UpdateItem",
                "dynamodb:DeleteItem",
            ],
            "Resource": table,
            "Condition": {"ForAllValues:StringLike": {LEADING_KEYS: keys}, **PRESENT},
        },
        {
            "Effect": "Allow",
            "Action": "dynamodb:UpdateItem",
            "Resource": table,
            "Condition": {
                "ForAllValues:StringEquals": {LEADING_KEYS: ["ENV#prod#ATTEMPTS"]},
                **PRESENT,
            },
        },
    ]


def audit_s3(bucket: str) -> list[dict[str, Any]]:
    return [
        {"Effect": "Allow", "Action": "s3:GetBucketObjectLockConfiguration", "Resource": bucket},
        {
            "Effect": "Allow",
            "Action": [
                "s3:PutObject",
                "s3:PutObjectRetention",
                "s3:GetObject",
                "s3:GetObjectRetention",
            ],
            "Resource": f"{bucket}/audit/*",
        },
    ]


def api_s3(bucket: str) -> list[dict[str, Any]]:
    prefixes = ("raw/*", "reconciliation/*", "serving/*")
    return [
        {"Effect": "Allow", "Action": "s3:GetObject", "Resource": _objects(bucket, prefixes)},
        {"Effect": "Allow", "Action": "s3:PutObject", "Resource": f"{bucket}/raw/*"},
        _listing(bucket, prefixes),
    ]


def _objects(bucket: str, prefixes: tuple[str, ...]) -> list[str]:
    return [f"{bucket}/{prefix}" for prefix in prefixes]


def _listing(bucket: str, prefixes: tuple[str, ...]) -> dict[str, Any]:
    return {
        "Effect": "Allow",
        "Action": "s3:ListBucket",
        "Resource": bucket,
        "Condition": {"StringLike": {"s3:prefix": list(prefixes)}},
    }


def unit_s3(bucket: str) -> list[dict[str, Any]]:
    return [
        {"Effect": "Allow", "Action": "s3:GetObject", "Resource": _objects(bucket, DATA_PREFIXES)},
        {
            "Effect": "Allow",
            "Action": "s3:PutObject",
            "Resource": _objects(bucket, PUBLISH_PREFIXES),
        },
        _listing(bucket, DATA_PREFIXES),
    ]


def recovery_s3(bucket: str) -> list[dict[str, Any]]:
    return [
        {
            "Effect": "Allow",
            "Action": ["s3:GetObject", "s3:PutObject"],
            "Resource": _objects(bucket, PUBLISH_PREFIXES),
        },
        _listing(bucket, PUBLISH_PREFIXES),
    ]


def get_prefixes(statements: Sequence[Mapping[str, Any]], bucket: str) -> tuple[str, ...]:
    """Args: Statements do espelho e ARN do bucket.
    Returns: Prefixos de s3:GetObject no bucket, em ordem, sem o '*' final.
    """
    head = f"{bucket}/"
    prefixes: list[str] = []
    for statement in statements:
        actions = statement["Action"]
        if "s3:GetObject" not in ([actions] if isinstance(actions, str) else actions):
            continue
        resources = statement["Resource"]
        listed = [resources] if isinstance(resources, str) else resources
        prefixes.extend(
            item.removeprefix(head).removesuffix("*")
            for item in listed
            if item.startswith(head) and item.endswith("*")
        )
    return tuple(prefixes)
