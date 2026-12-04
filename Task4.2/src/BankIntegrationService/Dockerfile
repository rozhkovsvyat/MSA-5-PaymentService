FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY nuget.config ./
COPY src/Messaging/Messaging.csproj src/Messaging/
COPY src/BankIntegrationService/BankIntegrationService.csproj src/BankIntegrationService/
RUN dotnet restore src/BankIntegrationService/BankIntegrationService.csproj
COPY src/Messaging/ src/Messaging/
COPY src/BankIntegrationService/ src/BankIntegrationService/
RUN dotnet publish src/BankIntegrationService/BankIntegrationService.csproj -c Release -o /app --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:10.0
WORKDIR /app
COPY --from=build /app ./
EXPOSE 8080
USER app
ENTRYPOINT ["dotnet", "BankIntegrationService.dll"]
