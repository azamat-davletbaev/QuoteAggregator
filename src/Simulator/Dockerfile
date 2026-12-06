# Build stage
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src

COPY src/Simulator/Simulator.csproj ./
RUN dotnet restore ./Simulator.csproj

COPY src/Simulator/ ./
RUN dotnet publish ./Simulator.csproj --no-restore -c Release -o /app/publish

# Runtime stage
FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish ./
ENTRYPOINT ["dotnet", "Simulator.dll"]
