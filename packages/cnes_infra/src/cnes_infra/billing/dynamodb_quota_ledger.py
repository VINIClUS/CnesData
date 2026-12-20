"""Livro de cota DynamoDB: reserva, consumo, liberação, liquidação composta e reconciliação."""

from datetime import datetime
from typing import TYPE_CHECKING, Any

from cnes_domain.billing.commands import (
    AuthorizedRunCommand,
    CapacityReservationCommand,
    ConsumeCapacityCommand,
    ConsumeReservationCommand,
    ReleaseCapacityCommand,
    ReleaseReservationCommand,
    ReserveAnalyticsCommand,
    ReserveRunCommand,
)
from cnes_domain.billing.inbox import ReservationRecoveryRequest, ReservationRecoveryResult
from cnes_domain.billing.models import (
    AnalyticsAuthorization,
    CapacityReservation,
    QuotaReservation,
    RunAuthorization,
)
from cnes_domain.billing.ports import ClockPort
from cnes_infra.billing.dynamodb_quota import RunReservations
from cnes_infra.billing.dynamodb_quota_capacity import CapacityReservations
from cnes_infra.billing.dynamodb_quota_recovery import ReservationRecovery
from cnes_infra.billing.dynamodb_quota_settlement import ReservationSettlement
from cnes_infra.billing.dynamodb_quota_unmetered import UnmeteredRuns

if TYPE_CHECKING:
    from cnes_domain.control_plane.entities import Run
    from cnes_infra.billing.dynamodb_quota_unmetered import StoredRun
    from cnes_infra.control_plane.dynamodb_codec import Action


class QuotaLedger:
    """Dono dos itens de reserva e de uso: quem compõe transação pede as ações ao livro."""

    def __init__(self, client: Any, table_name: str, clock: ClockPort) -> None:
        settlement = ReservationSettlement(client, table_name)
        capacity = CapacityReservations(client, table_name, clock)
        self._runs = RunReservations(client, table_name, clock, settlement)
        self._capacity = capacity
        self._settlement = settlement
        self._recovery = ReservationRecovery(client, table_name, settlement, capacity)
        self._unmetered = UnmeteredRuns(client, table_name, clock)

    def reserve_and_create_run(self, command: ReserveRunCommand) -> RunAuthorization:
        """Reserva o run, cria o Run canônico e o companion em uma transação.

        Returns: Autorização de execução (a mesma em replays).
        Raises: QuotaExceeded, EntitlementDenied, IdempotencyConflict, *BillingError;
            Conflict(TRANSACTION_LIMIT) com mais de 92 dependências.
        """
        return self._runs.reserve_and_create_run(command)

    def create_unmetered_run(
        self, command: AuthorizedRunCommand, stored_run: "StoredRun"
    ) -> "Run":
        """Cria Run e companion sem reserva em uma transação.

        Args: command: pedido e autorização já decididas; stored_run: leitura do Run no replay.
        Returns: Run persistido (o mesmo em replays).
        Raises: IdempotencyConflict, PermanentBillingError, RetryableBillingError.
        """
        return self._unmetered.create(command, stored_run)

    def reserve_analytics(self, command: ReserveAnalyticsCommand) -> AnalyticsAuthorization:
        """Reserva o budget de scan analítico em uma transação.

        Returns: Autorização analítica (a mesma em replays).
        Raises: QuotaExceeded, EntitlementDenied, IdempotencyConflict, *BillingError.
        """
        return self._runs.reserve_analytics(command)

    def reserve_capacity(self, command: CapacityReservationCommand) -> CapacityReservation:
        """Reserva um slot de tenant ou agente de forma idempotente.

        Returns: Reserva de capacidade gravada.
        Raises: QuotaExceeded, EntitlementDenied, IdempotencyConflict.
        """
        return self._capacity.reserve_capacity(command)

    def consume(self, command: ConsumeReservationCommand) -> QuotaReservation:
        """Liquida o scan real; uma reserva já liberada ainda contabiliza o medido.

        Returns: Reserva armazenada após a liquidação.
        Raises: RetryableBillingError.
        """
        return self._settlement.consume(command)

    def release(self, command: ReleaseReservationCommand) -> QuotaReservation:
        """Libera a reserva devolvendo o scan reservado; o Run segue consumido.

        Returns: Reserva armazenada após a liberação.
        Raises: RetryableBillingError.
        """
        return self._settlement.release(command)

    def consume_capacity(self, command: ConsumeCapacityCommand) -> CapacityReservation:
        """Confirma o uso da reserva de capacidade sem alterar o contador.

        Returns: Reserva consumida.
        Raises: PermanentBillingError, RetryableBillingError.
        """
        return self._capacity.consume_capacity(command)

    def release_capacity(self, command: ReleaseCapacityCommand) -> CapacityReservation:
        """Libera a reserva de capacidade devolvendo o slot uma única vez.

        Returns: Reserva liberada.
        Raises: PermanentBillingError, RetryableBillingError.
        """
        return self._capacity.release_capacity(command)

    def consume_reserved_actions(
        self, billing_account_id: str, reservation_id: str, at: datetime
    ) -> tuple["Action", ...]:
        """Ações que consomem o scan reservado na transação do chamador.

        Returns: Ações de liquidação; vazio fora de RESERVED.
        Raises: RetryableBillingError: quota_reservation_not_found.
        """
        return self._settlement.consume_reserved_actions(billing_account_id, reservation_id, at)

    def release_reserved_actions(
        self, billing_account_id: str, reservation_id: str, at: datetime, reason_code: str
    ) -> tuple["Action", ...]:
        """Ações que liberam o scan reservado na transação do chamador.

        Returns: Ações de liberação; vazio fora de RESERVED. O Run segue consumido.
        Raises: RetryableBillingError: quota_reservation_not_found.
        """
        return self._settlement.release_reserved_actions(
            billing_account_id, reservation_id, at, reason_code
        )

    def reconcile_expired_reservations(
        self, request: ReservationRecoveryRequest
    ) -> ReservationRecoveryResult:
        """Reconcilia reservas vencidas sem nunca perder o consumo de um Run existente.

        Returns: Candidatos examinados, reservas liberadas e próximo cursor.
        Raises: PermanentBillingError, BillingDependencyError.
        """
        return self._recovery.reconcile_expired_reservations(request)
