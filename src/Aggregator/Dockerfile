# Build stage
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY src/Aggregator/Aggregator.csproj ./
RUN dotnet restore ./Aggregator.csproj

COPY src/Aggregator/ ./
RUN dotnet publish ./Aggregator.csproj --no-restore -c Release -o /app/publish

# Runtime stage
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish ./
ENTRYPOINT ["dotnet", "Aggregator.dll"]
