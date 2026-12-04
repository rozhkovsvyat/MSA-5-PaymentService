using Bank;

// Bank: REST-заглушка внешнего банка. Операции идемпотентны по ключу; как банк ведёт себя на платеже, задаёт поле
// emulate запроса. «Ответ потерян» — операция выполнена, соединение оборвано; «не дошёл» — оборвано без выполнения.
// Операции хранятся в файле BANK_STATE, как у настоящего банка они переживают перезапуск.
var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();
builder.Logging.AddSimpleConsole(o => { o.SingleLine = true; o.TimestampFormat = "HH:mm:ss.fff "; o.IncludeScopes = false; });
builder.Logging.AddFilter("Microsoft", LogLevel.Warning);
builder.Services.AddSingleton(sp => new BankStandIn(sp.GetRequiredService<ILogger<BankStandIn>>(), builder.Configuration["BANK_STATE"]));

var app = builder.Build();

app.MapPost("/holds", (HoldRequest request, BankStandIn bank, HttpContext http) => Reply(http, bank.Hold(request)));

app.MapPost("/holds/{key}/cancel", (string key, BankStandIn bank) =>
{
    bank.CancelHold(key);
    return Results.NoContent();
});

// SLOW_ANSWER: перевод проведён и сохранён сразу, ответ уходит позже — в это время шлюз может упасть
app.MapPost("/transfers", async (TransferRequest request, BankStandIn bank, HttpContext http) =>
{
    var answer = bank.Transfer(request);
    if (request.Emulate?.Transfer == "SLOW_ANSWER") await Task.Delay(BankStandIn.SlowAnswerDelay);
    return Reply(http, answer);
});

app.MapGet("/transfers/{key}", (string key, BankStandIn bank) => Results.Ok(bank.TransferStatus(key)));

app.MapPost("/releases", (ReleaseRequest request, BankStandIn bank) => bank.Release(request) switch
{
    ReleaseOutcome.Released => Results.NoContent(),
    ReleaseOutcome.AlreadyTransferred => Results.Conflict(new { error = "сумма уже списана переводом продавцу" }),
    _ => Results.StatusCode(StatusCodes.Status503ServiceUnavailable),
});

app.MapPost("/refunds", (RefundRequest request, BankStandIn bank, HttpContext http) => Reply(http, bank.Refund(request)));

app.MapGet("/refunds/{key}", (string key, BankStandIn bank) => Results.Ok(bank.RefundStatus(key)));

app.MapPost("/debits", (DebitRequest request, BankStandIn bank) => Results.Ok(bank.Debit(request)));

app.MapGet("/health", () => Results.Ok());

app.Run();

// null — ответа нет: клиент увидит оборванное соединение
static IResult Reply<T>(HttpContext http, T? answer) where T : class
{
    if (answer is not null) return Results.Ok(answer);
    http.Abort();
    return Results.Empty;
}
