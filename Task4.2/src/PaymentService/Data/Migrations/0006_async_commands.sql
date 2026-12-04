-- Команды сервису интеграции с банком, на которые ещё не пришёл результат.
-- По записи результат находит задачу процесса, которую он должен завершить, и сверяется с командой.
-- Запись без операции — отметка «ответ потерян» для повторной выдачи задачи, результата на неё не бывает.
create table pending_bank_command (
    correlation_id  text primary key,
    payment_id      text        not null,
    operation       text,
    idempotency_key text,
    job_type        text        not null,
    job_key        bigint      not null,
    retries        integer     not null,
    variables      jsonb       not null,
    headers        jsonb       not null,
    sent_at        timestamptz not null default now()
);
create index pending_bank_command_job_idx on pending_bank_command (job_key);

-- Решения проверок, полученные от FraudCheck Service. Запрет не перезаписывается.
create table check_decision (
    payment_id  text        not null references payment (id),
    check_name  text        not null,  -- FRAUD, EXTERNAL
    decision    text        not null,  -- ALLOW, DENY, MANUAL
    received_at timestamptz not null default now(),
    primary key (payment_id, check_name)
);
