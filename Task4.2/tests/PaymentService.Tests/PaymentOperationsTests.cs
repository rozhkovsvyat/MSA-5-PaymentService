using Bank;
using Messaging;
using PaymentService.Payments;
using Shouldly;
using Xunit;

namespace PaymentService.Tests;

/// <summary>Денежные операции на настоящей PostgreSQL и заглушке банка: журнал, переходы состояний, перевод, разморозка.</summary>
public sealed class PaymentOperationsTests(Postgres postgres) : IClassFixture<Postgres>
{
    private static readonly PaymentSettings Settings = new(TimeSpan.FromSeconds(30), TimeSpan.FromSeconds(30));

    [Fact]
    public async Task Repeated_hold_takes_the_result_from_the_journal_and_does_not_hold_twice()
    {
        var stand = await NewStandAsync();
        var id = await stand.NewPaymentAsync(Ct);

        (await stand.HoldAsync(id, Ct)).ShouldBe((HoldResult.Held, false));
        (await stand.HoldAsync(id, Ct)).ShouldBe((HoldResult.Held, true));

        stand.Sent["HOLD"].ShouldBe(1);
        (await stand.Payments.OperationsAsync(id, Ct)).Count(o => o.Step == "HOLD_FUNDS").ShouldBe(1);
        (await StatusAsync(stand, id)).ShouldBe(PaymentStatus.FundsHeld);
    }

    [Fact]
    public async Task Replay_restores_a_lagging_status()
    {
        var stand = await NewStandAsync();
        var id = await stand.NewPaymentAsync(Ct);
        await stand.Store.RecordAsync(PaymentOperations.Key(id, PaymentOperations.HoldStep), id, PaymentOperations.HoldStep, "Held", null, Ct);

        (await stand.HoldAsync(id, Ct)).ShouldBe((HoldResult.Held, true));
        (await StatusAsync(stand, id)).ShouldBe(PaymentStatus.FundsHeld);
    }

    [Fact]
    public async Task Terminal_status_is_never_overwritten()
    {
        var stand = await NewStandAsync();
        var id = await stand.NewPaymentAsync(Ct);
        await stand.Payments.RejectAsync(id, "FRAUD", Ct);

        await stand.Payments.MarkManualReviewAsync(id, Ct);
        await stand.Payments.MarkChecksStartedAsync(id, Ct);

        (await StatusAsync(stand, id)).ShouldBe(PaymentStatus.Rejected);
    }

    [Fact]
    public async Task Lost_hold_answer_cancels_the_hold_and_the_key_cannot_be_used_again()
    {
        var stand = await NewStandAsync(new Emulation(Hold: "LOST"));
        var id = await stand.NewPaymentAsync(Ct);

        (await stand.HoldAsync(id, Ct)).Result.ShouldBe(HoldResult.Cancelled);

        var key = PaymentOperations.Key(id, PaymentOperations.HoldStep);
        stand.Execute(id, new BankRequest("HOLD", key, 100m, "RUB")).Status.ShouldBe("REJECTED", "ключ отменённой заморозки банк больше не принимает");
        stand.Sent["CANCEL_HOLD"].ShouldBe(1);
    }

    [Fact]
    public async Task Hold_without_a_result_is_cancelled_when_the_step_runs_again()
    {
        var stand = await NewStandAsync();
        var id = await stand.NewPaymentAsync(Ct);
        (await stand.Payments.BeginHoldAsync(id, answerLost: false, Ct)).Request!.Operation.ShouldBe("HOLD");

        // результат команды не пришёл, задачу выдали заново
        (await stand.HoldAsync(id, Ct, answerLost: true)).Result.ShouldBe(HoldResult.Cancelled);
        (await StatusAsync(stand, id)).ShouldBe(PaymentStatus.Created);
    }

    [Fact]
    public async Task Started_transfer_is_not_sent_again_after_redelivery()
    {
        var stand = await NewStandAsync(new Emulation(Transfer: "LOST"));
        var id = await ApprovedAsync(stand);

        (await stand.TransferAsync(id, Ct)).ShouldBe((TransferOutcome.Unknown, false));
        (await stand.TransferAsync(id, Ct)).ShouldBe((TransferOutcome.Unknown, true));

        stand.Sent["TRANSFER"].ShouldBe(1);
        (await StatusAsync(stand, id)).ShouldBe(PaymentStatus.TransferStatusUnknown);
    }

    [Fact]
    public async Task Transfer_result_that_arrives_late_is_still_recorded()
    {
        var stand = await NewStandAsync();
        var id = await ApprovedAsync(stand);
        var request = (await stand.Payments.BeginTransferAsync(id, null, Ct)).Request!;
        // задачу выдали заново раньше, чем пришёл результат: шаг ушёл уточнять статус
        (await stand.TransferAsync(id, Ct)).ShouldBe((TransferOutcome.Unknown, true));

        (await stand.Payments.ApplyTransferResultAsync(id, stand.Execute(id, request).Status, Ct)).ShouldBe(TransferOutcome.Done);

        (await stand.TransferStatusAsync(id, Ct)).ShouldBe(TransferResult.Done);
        stand.Sent.ShouldNotContainKey("TRANSFER_STATUS", "итог уже в журнале, банк не спрашиваем");
        (await StatusAsync(stand, id)).ShouldBe(PaymentStatus.Completed);
    }

    [Fact]
    public async Task Expired_transfer_command_is_not_executed_and_the_money_is_released()
    {
        var stand = await NewStandAsync(settings: new PaymentSettings(TimeSpan.FromMilliseconds(50), TimeSpan.Zero));
        var id = await ApprovedAsync(stand);
        var request = (await stand.Payments.BeginTransferAsync(id, null, Ct)).Request!;
        await Task.Delay(TimeSpan.FromMilliseconds(150), Ct);

        // команда пролежала дольше срока исполнения: банк перевода не знает, шлюз её в банк не отправляет.
        // «Срок истёк» не окончателен: «не выполнен» записывает уточнение статуса перед разморозкой
        (await stand.Payments.ApplyTransferResultAsync(id, stand.Execute(id, request).Status, Ct)).ShouldBe(TransferOutcome.Unknown);
        (await stand.ReleaseAsync(id, Ct)).ShouldBeFalse();

        (await stand.Payments.OperationsAsync(id, Ct)).Select(o => $"{o.Step}:{o.Result}")
            .ShouldBe(["HOLD_FUNDS:Held", "TRANSFER_TO_COUNTERPARTY:NotExecuted", "RELEASE_FUNDS:Released"]);
    }

    [Fact]
    public async Task Repeat_of_an_executed_transfer_after_the_deadline_gets_the_bank_result()
    {
        var stand = await NewStandAsync(settings: new PaymentSettings(TimeSpan.FromMilliseconds(500), TimeSpan.Zero));
        var id = await ApprovedAsync(stand);
        var request = (await stand.Payments.BeginTransferAsync(id, null, Ct)).Request!;
        // банк перевёл деньги, а шлюз упал до публикации результата
        stand.Execute(id, request).Status.ShouldBe(BankStatus.Fulfilled);
        await Task.Delay(TimeSpan.FromMilliseconds(1200), Ct);

        // Kafka выдала ту же команду повторно уже после срока исполнения: шлюз спрашивает банк по ключу
        (await stand.Payments.ApplyTransferResultAsync(id, stand.Execute(id, request).Status, Ct)).ShouldBe(TransferOutcome.Done);

        (await StatusAsync(stand, id)).ShouldBe(PaymentStatus.Completed);
        (await stand.Payments.OperationsAsync(id, Ct)).Select(o => $"{o.Step}:{o.Result}")
            .ShouldBe(["HOLD_FUNDS:Held", "TRANSFER_TO_COUNTERPARTY:Done"]);
        await Should.ThrowAsync<TransferCompletedException>(() => stand.ReleaseAsync(id, Ct));
        stand.Sent.ShouldNotContainKey("RELEASE");
    }

    [Fact]
    public async Task Expired_answer_is_settled_by_the_status_check_and_not_written_as_not_executed()
    {
        var stand = await NewStandAsync(settings: new PaymentSettings(TimeSpan.FromMilliseconds(500), TimeSpan.Zero));
        var id = await ApprovedAsync(stand);
        var request = (await stand.Payments.BeginTransferAsync(id, null, Ct)).Request!;
        stand.Execute(id, request).Status.ShouldBe(BankStatus.Fulfilled);
        await Task.Delay(TimeSpan.FromMilliseconds(1200), Ct);

        // «срок истёк» без вопроса банку — суждение по своим часам, а не итог банка
        (await stand.Payments.ApplyTransferResultAsync(id, BankStatus.Expired, Ct)).ShouldBe(TransferOutcome.Unknown);
        (await stand.Payments.OperationsAsync(id, Ct)).ShouldNotContain(o => o.Step == "TRANSFER_TO_COUNTERPARTY");
        (await stand.TransferStatusAsync(id, Ct)).ShouldBe(TransferResult.Done);

        (await StatusAsync(stand, id)).ShouldBe(PaymentStatus.Completed);
        await Should.ThrowAsync<TransferCompletedException>(() => stand.ReleaseAsync(id, Ct));
        stand.Sent.ShouldNotContainKey("RELEASE");
    }

    [Fact]
    public async Task Bank_result_that_contradicts_the_journal_keeps_the_status_and_the_refused_release_is_reported()
    {
        var stand = await NewStandAsync();
        var id = await ApprovedAsync(stand);
        var request = (await stand.Payments.BeginTransferAsync(id, null, Ct)).Request!;
        stand.Execute(id, request).Status.ShouldBe(BankStatus.Fulfilled);
        // в журнале уже неверный итог «не выполнен»: так записывала прежняя версия по «срок истёк» от шлюза
        await stand.Store.RecordAsync(PaymentOperations.Key(id, PaymentOperations.TransferStep), id, PaymentOperations.TransferStep,
            nameof(TransferResult.NotExecuted), null, Ct);

        // подтверждение банка журнал не переписывает, и статус платежа с журналом не расходится
        (await stand.Payments.ApplyTransferResultAsync(id, BankStatus.Fulfilled, Ct)).ShouldBe(TransferOutcome.Declined);
        (await StatusAsync(stand, id)).ShouldBe(PaymentStatus.Transferring);

        // банк разморозку отклоняет: это расхождение журнала с банком, а не «банк не отвечает»
        var refused = await Should.ThrowAsync<ReleaseRefusedException>(() => stand.ReleaseAsync(id, Ct));
        refused.Message.ShouldContain(nameof(TransferResult.NotExecuted));
        stand.Sent["RELEASE"].ShouldBe(1);
    }

    [Fact]
    public async Task Release_is_refused_while_the_transfer_outcome_is_unknown_and_after_it_is_done()
    {
        var stand = await NewStandAsync(new Emulation(Transfer: "LOST"));
        var id = await ApprovedAsync(stand);
        await stand.TransferAsync(id, Ct);

        await Should.ThrowAsync<TransferMayHaveHappenedException>(() => stand.ReleaseAsync(id, Ct));
        // на второй запрос банк находит перевод: он выполнен
        await Should.ThrowAsync<TransferCompletedException>(() => stand.ReleaseAsync(id, Ct));

        stand.Sent.ShouldNotContainKey("RELEASE");
        (await StatusAsync(stand, id)).ShouldBe(PaymentStatus.Completed);
    }

    [Fact]
    public async Task Release_settles_the_transfer_with_the_bank_before_unfreezing()
    {
        var stand = await NewStandAsync(new Emulation(Transfer: "NOT_RECEIVED"), new PaymentSettings(TimeSpan.FromSeconds(1), TimeSpan.Zero));
        var id = await ApprovedAsync(stand);
        (await stand.TransferAsync(id, Ct)).Outcome.ShouldBe(TransferOutcome.Unknown);

        await Should.ThrowAsync<TransferMayHaveHappenedException>(() => stand.ReleaseAsync(id, Ct));
        stand.Sent.ShouldNotContainKey("RELEASE");
        await Task.Delay(TimeSpan.FromSeconds(1.2), Ct);

        (await stand.ReleaseAsync(id, Ct)).ShouldBeFalse("срок исполнения истёк, банк перевод не нашёл — не выполнен");
        stand.Sent["RELEASE"].ShouldBe(1);
        (await stand.Payments.OperationsAsync(id, Ct)).Select(o => $"{o.Step}:{o.Result}")
            .ShouldBe(["HOLD_FUNDS:Held", "TRANSFER_TO_COUNTERPARTY:NotExecuted", "RELEASE_FUNDS:Released"]);
    }

    [Fact]
    public async Task Release_after_a_declined_transfer_unfreezes_the_money()
    {
        var stand = await NewStandAsync(new Emulation(Transfer: "DECLINE"));
        var id = await ApprovedAsync(stand);
        (await stand.TransferAsync(id, Ct)).Outcome.ShouldBe(TransferOutcome.Declined);

        (await stand.ReleaseAsync(id, Ct)).ShouldBeFalse();
        (await stand.ReleaseAsync(id, Ct)).ShouldBeTrue();

        stand.Sent["RELEASE"].ShouldBe(1);
        (await StatusAsync(stand, id)).ShouldBe(PaymentStatus.ReleasingFunds);
    }

    [Fact]
    public async Task Release_is_retried_while_the_bank_does_not_answer()
    {
        var stand = await NewStandAsync(new Emulation(Transfer: "DECLINE", ReleaseFailures: 2));
        var id = await ApprovedAsync(stand);
        await stand.TransferAsync(id, Ct);

        await Should.ThrowAsync<BankUnavailableException>(() => stand.ReleaseAsync(id, Ct));
        await Should.ThrowAsync<BankUnavailableException>(() => stand.ReleaseAsync(id, Ct));
        (await stand.ReleaseAsync(id, Ct)).ShouldBeFalse();

        (await stand.Payments.OperationsAsync(id, Ct)).Count(o => o.Step == "RELEASE_FUNDS").ShouldBe(1);
    }

    [Fact]
    public async Task Not_found_transfer_counts_as_not_executed_only_after_deadline_and_clock_skew()
    {
        var db = await postgres.NewDatabaseAsync();
        var skewed = new TestStand(db, new Emulation(Transfer: "NOT_RECEIVED"), new PaymentSettings(TimeSpan.FromMilliseconds(100), TimeSpan.FromHours(1)));
        var noSkew = new TestStand(db, new Emulation(Transfer: "NOT_RECEIVED"), new PaymentSettings(TimeSpan.FromMilliseconds(100), TimeSpan.Zero));
        var id = await ApprovedAsync(skewed);
        (await skewed.TransferAsync(id, Ct)).Outcome.ShouldBe(TransferOutcome.Unknown);
        await Task.Delay(TimeSpan.FromMilliseconds(300), Ct);

        (await skewed.TransferStatusAsync(id, Ct)).ShouldBeNull("срок исполнения прошёл, запас на расхождение часов ещё нет");
        (await noSkew.TransferStatusAsync(id, Ct)).ShouldBe(TransferResult.NotExecuted);
        (await noSkew.ReleaseAsync(id, Ct)).ShouldBeFalse();
    }

    [Fact]
    public async Task Not_found_answer_to_a_question_asked_before_the_deadline_is_not_final_even_when_it_arrives_late()
    {
        var stand = await NewStandAsync(new Emulation(Transfer: "NOT_RECEIVED"), new PaymentSettings(TimeSpan.FromMilliseconds(100), TimeSpan.Zero));
        var id = await ApprovedAsync(stand);
        (await stand.TransferAsync(id, Ct)).Outcome.ShouldBe(TransferOutcome.Unknown);
        var askedBeforeDeadline = DateTimeOffset.UtcNow - TimeSpan.FromSeconds(1);
        await Task.Delay(TimeSpan.FromMilliseconds(300), Ct);

        (await stand.Payments.ApplyTransferStatusAsync(id, BankStatus.NotFound, askedBeforeDeadline, null, Ct))
            .ShouldBeNull("ответ пролежал в Kafka дольше срока, но банк спросили до срока: перевод ещё мог пройти");
        (await stand.Payments.OperationsAsync(id, Ct)).ShouldNotContain(o => o.Step == "TRANSFER_TO_COUNTERPARTY");
    }

    [Fact]
    public async Task Same_request_key_gives_the_same_payment_and_other_content_is_a_conflict()
    {
        var payments = (await NewStandAsync()).Payments;
        var key = Guid.NewGuid().ToString();

        var first = await payments.RegisterRequestAsync(key, 100m, "RUB", "client-1", "seller-1", "payment-a", Ct);
        var repeat = await payments.RegisterRequestAsync(key, 100m, "RUB", "client-1", "seller-1", "payment-b", Ct);
        var changed = await payments.RegisterRequestAsync(key, 999m, "RUB", "client-1", "seller-1", "payment-c", Ct);

        first.ShouldBe(new PaymentRequestRecord("payment-a", null, Created: true, Conflict: false));
        repeat.ShouldBe(new PaymentRequestRecord("payment-a", null, Created: false, Conflict: false));
        changed.Conflict.ShouldBeTrue();
    }

    [Fact]
    public async Task Concurrent_requests_with_one_key_get_one_payment()
    {
        var payments = (await NewStandAsync()).Payments;
        var key = Guid.NewGuid().ToString();

        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(i =>
            payments.RegisterRequestAsync(key, 100m, "RUB", "client-1", "seller-1", $"payment-{i}", Ct)));

        results.Select(r => r.PaymentId).Distinct().Count().ShouldBe(1);
        results.Count(r => r.Created).ShouldBe(1);
    }

    [Fact]
    public async Task Process_key_is_recorded_once_and_found_by_payment()
    {
        var payments = (await NewStandAsync()).Payments;
        var key = Guid.NewGuid().ToString();
        await payments.RegisterRequestAsync(key, 100m, "RUB", "client-1", "seller-1", "payment-x", Ct);

        (await payments.SetProcessKeyAsync("payment-x", 111, Ct)).ShouldBe(111);
        (await payments.SetProcessKeyAsync("payment-x", 222, Ct)).ShouldBe(111, "второй экземпляр — дубликат");

        (await payments.FindProcessKeyAsync("payment-x", Ct)).ShouldBe(111);
        (await payments.RegisterRequestAsync(key, 100m, "RUB", "client-1", "seller-1", "payment-y", Ct)).ProcessInstanceKey.ShouldBe(111);
    }

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private async Task<TestStand> NewStandAsync(Emulation? emulate = null, PaymentSettings? settings = null) =>
        new(await postgres.NewDatabaseAsync(), emulate ?? new Emulation(), settings ?? Settings);

    private static async Task<string> ApprovedAsync(TestStand stand)
    {
        var id = await stand.NewPaymentAsync(Ct);
        (await stand.HoldAsync(id, Ct)).Result.ShouldBe(HoldResult.Held);
        await stand.Payments.MarkChecksStartedAsync(id, Ct);
        return id;
    }

    private static async Task<string> StatusAsync(TestStand stand, string id) => (await stand.Payments.GetAsync(id, Ct))!.Status;
}
