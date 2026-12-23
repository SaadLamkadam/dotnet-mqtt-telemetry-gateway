FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY src/TelemetryGateway.Api/TelemetryGateway.Api.csproj src/TelemetryGateway.Api/
RUN dotnet restore src/TelemetryGateway.Api/TelemetryGateway.Api.csproj
COPY src/ src/
RUN dotnet publish src/TelemetryGateway.Api/TelemetryGateway.Api.csproj -c Release -o /app/publish --no-restore

FROM mcr.microsoft.com/dotnet/aspnet:11.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish .
EXPOSE 8080
ENV ASPNETCORE_URLS=http://+:8080
ENTRYPOINT ["dotnet", "TelemetryGateway.Api.dll"]
