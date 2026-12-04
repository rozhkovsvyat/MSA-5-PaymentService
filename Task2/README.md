# Задание 2. Таблица переходов

Состояния платежа — это статусы платежа в Payment Service. Неочевидные из них:

- `CUT_OFF_APPROVED` — платёж разрешён, но хотя бы одна проверка не ответила к сроку (cut-off);
- `TRANSFER_STATUS_UNKNOWN` — ответ о переводе потерян, статус уточняется;
- `RELEASING_FUNDS` — платёж отклонён, деньги размораживаются.

| Исходное состояние | Переходное состояние | Событие |
| :- | :- | :- |
| — | `CREATED` | `PaymentInitiated` — маркетплейс начал платёж |
| `CREATED` | `FUNDS_HELD` | `FundsHeld` — сумма заморожена |
| `CREATED` | `REJECTED` | `FundsHoldDeclined` — не хватает денег или банк отказал в заморозке |
| `CREATED` | `REJECTED` | `FundsHoldLost` — ответ банка потерян, заморозка снята тем же ключом |
| `FUNDS_HELD` | `CHECKING` | `ChecksStarted` — антифроду и внешним проверкам отправлены команды |
| `CHECKING` | `APPROVED` | `ChecksAllowed` — обе проверки разрешили платёж |
| `CHECKING` | `CUT_OFF_APPROVED` | `CheckCutOff` — одна или обе проверки не ответили за 3 секунды, явного запрета нет |
| `CHECKING` | `IN_MANUAL_REVIEW` | `ManualReviewRequired` — антифрод отправил платёж на ручную проверку |
| `CHECKING` | `RELEASING_FUNDS` | `FraudDenied` — антифрод запретил платёж |
| `CHECKING` | `RELEASING_FUNDS` | `ExternalCheckDenied` — внешняя проверка запретила платёж |
| `IN_MANUAL_REVIEW` | `APPROVED` | `ManualReviewAllowed` — оператор разрешил платёж, внешние проверки тоже разрешили |
| `IN_MANUAL_REVIEW` | `CUT_OFF_APPROVED` | `ManualReviewAllowed` — оператор разрешил платёж, а внешние проверки не ответили за 3 секунды |
| `IN_MANUAL_REVIEW` | `CUT_OFF_APPROVED` | `ManualReviewCutOff` — оператор не принял решение за 20 минут |
| `IN_MANUAL_REVIEW` | `CUT_OFF_APPROVED` | `LateManualReview` — «ручная проверка» пришла после срока, но до сверки перед переводом: платёж ждёт сверки в `IN_MANUAL_REVIEW` без задачи оператора и проводится по cut-off, безопасность разбирает его постфактум. После сверки такой ответ статус не меняет |
| `IN_MANUAL_REVIEW` | `RELEASING_FUNDS` | `ManualReviewDenied` — оператор запретил платёж |
| `IN_MANUAL_REVIEW` | `RELEASING_FUNDS` | `ExternalCheckDenied` — внешняя проверка запретила платёж, задача оператора снимается |
| `APPROVED` | `TRANSFERRING` | `TransferRequested` — отправлен запрос на списание и перевод |
| `CUT_OFF_APPROVED` | `TRANSFERRING` | `TransferRequested` — сверка ответов проверок не нашла запрета, отправлена команда перевода |
| `CUT_OFF_APPROVED` | `RELEASING_FUNDS` | `LateDenyFound` — сверка ответов проверок нашла запрет, пришедший после срока |
| `TRANSFERRING` | `COMPLETED` | `TransferSucceeded` — деньги списаны и переведены продавцу |
| `TRANSFERRING` | `RELEASING_FUNDS` | `TransferDeclined` — банк отклонил перевод, деньги остались замороженными |
| `TRANSFERRING` | `TRANSFER_STATUS_UNKNOWN` | `TransferResponseLost` — результат перевода не пришёл или банк не ответил шлюзу |
| `TRANSFER_STATUS_UNKNOWN` | `COMPLETED` | `TransferConfirmed` — банк подтвердил перевод |
| `TRANSFER_STATUS_UNKNOWN` | `RELEASING_FUNDS` | `TransferDeclined` — банк сообщил, что отклонил перевод |
| `TRANSFER_STATUS_UNKNOWN` | `RELEASING_FUNDS` | `TransferExpired` — банк не нашёл операцию, а срок её исполнения истёк |
| `RELEASING_FUNDS` | `REJECTED` | `FundsReleased` — деньги разморожены |

- **Отказ антифрода.** `CHECKING` → `RELEASING_FUNDS` → `REJECTED`. Внешняя проверка прерывается, уведомления уходят клиенту и в безопасность.
- **Cut-off.** `CHECKING` → `CUT_OFF_APPROVED` → сверка опоздавших ответов → `TRANSFERRING`, после перевода — уведомление безопасности; при позднем запрете — `RELEASING_FUNDS`. «Ручная проверка», пришедшая после срока, платёж не останавливает. Таймер не ведёт к отказу и сам не двигает деньги.
- **Подтверждение.** `CHECKING` → `APPROVED` → `TRANSFERRING` → `COMPLETED`.
- **Ручная проверка.** Платёж ждёт оператора в `IN_MANUAL_REVIEW` до 20 минут. Если в это время внешняя проверка запретит платёж, ожидание прерывается.
- В `TRANSFER_STATUS_UNKNOWN` разморозка и повторный перевод запрещены; уточнение статуса и повторы разморозки — в [задании 1](../Task1/README.md#потерянный-ответ-о-переводе).
- Конечные состояния `COMPLETED` и `REJECTED` не меняются: запоздавшее событие не переводит платёж обратно.

## Возврат постфактум

Отдельный процесс со своими состояниями. Удержание суммы с продавца идёт параллельно с уведомлением клиента и на состояние возврата клиенту не влияет, у него своя таблица.

| Исходное состояние | Переходное состояние | Событие |
| :- | :- | :- |
| — | `REFUND_REQUESTED` | `FraudDetectedAfterTransfer` — запрет антифрода, пришедший после перевода, или сигнал безопасности |
| `REFUND_REQUESTED` | `REFUNDING` | `RefundSent` — запрос на возврат отправлен в банк |
| `REFUNDING` | `REFUNDED` | `RefundSucceeded` — деньги возвращены клиенту |
| `REFUNDING` | `REFUND_STATUS_UNKNOWN` | `RefundResponseLost` — ответ о возврате не пришёл |
| `REFUND_STATUS_UNKNOWN` | `REFUNDED` | `RefundConfirmed` — банк подтвердил возврат |
| `REFUND_STATUS_UNKNOWN` | `REFUND_REQUESTED` | `RefundNotExecuted` — банк точно не выполнил возврат, запрос повторяется с тем же ключом; после трёх раз подряд открывается инцидент |
| `REFUNDING` | `REFUND_DETAILS_REQUESTED` | `RefundDeclined` — банк отклонил возврат, например карта закрыта; клиента просят указать новые реквизиты |
| `REFUND_DETAILS_REQUESTED` | `REFUND_REQUESTED` | `RefundDetailsProvided` — клиент указал новые реквизиты |

Удержание с продавца:

| Исходное состояние | Переходное состояние | Событие |
| :- | :- | :- |
| — | `RECOVERY_PENDING` | `RefundSucceeded` — деньги клиенту возвращены, сумму нужно удержать с продавца |
| `RECOVERY_PENDING` | `RECOVERED` | `CounterpartyDebited` — сумма списана с баланса продавца |
| `RECOVERY_PENDING` | `DEBT_RECORDED` | `CounterpartyBalanceShort` — на балансе не хватило денег, остаток записан в долг |
| `DEBT_RECORDED` | `RECOVERED` | `DebtSettled` — долг погашен из следующих выплат продавцу (вне прототипа) |
