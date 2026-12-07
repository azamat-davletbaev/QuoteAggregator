FROM mcr.microsoft.com/dotnet/aspnet:10.0 AS base
WORKDIR /app
EXPOSE 9001

ENV ASPNETCORE_URLS=http://+:9001

USER app
FROM --platform=$BUILDPLATFORM mcr.microsoft.com/dotnet/sdk:10.0 AS build
ARG configuration=Release
WORKDIR /src
COPY ["src/Simulator/Simulator.csproj", "src/Simulator/"]
RUN dotnet restore "src/Simulator/Simulator.csproj"
COPY . .
WORKDIR "/src/src/Simulator"
RUN dotnet build "Simulator.csproj" -c $configuration -o /app/build

FROM build AS publish
ARG configuration=Release
RUN dotnet publish "Simulator.csproj" -c $configuration -o /app/publish /p:UseAppHost=false

FROM base AS final
WORKDIR /app
COPY --from=publish /app/publish .
ENTRYPOINT ["dotnet", "Simulator.dll"]
