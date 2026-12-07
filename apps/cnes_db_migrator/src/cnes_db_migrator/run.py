"""Lápide do migrator: o schema legado foi aposentado no MIG-014 (#280)."""

import logging
import sys

logger = logging.getLogger(__name__)


def main() -> int:
    """Returns: 0 sempre; registra que o migrator foi aposentado."""
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logger.info("migrator_retired issue=280")
    return 0


if __name__ == "__main__":
    sys.exit(main())
