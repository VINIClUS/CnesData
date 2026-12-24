"""Adapters públicos de armazenamento de objetos."""

from cnes_infra.object_store.s3 import S3ObjectStore, S3PutOptions, S3Retention

__all__ = (
    "S3ObjectStore",
    "S3PutOptions",
    "S3Retention",
)
