FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY nuget.config ./
COPY src/Bank/Bank.csproj src/Bank/
RUN dotnet restore src/Bank/Bank.csproj
COPY src/Bank/ src/Bank/
RUN dotnet publish src/Bank/Bank.csproj -c Release -o /app --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app ./
# каталог состояния банка: том на нём создаётся с этим владельцем
RUN mkdir /data && chown app /data
EXPOSE 8080
USER app
ENTRYPOINT ["dotnet", "Bank.dll"]
