namespace Simulator;

readonly record struct TickInfo(string Ticker, decimal Price, decimal Volume, DateTimeOffset Timestamp);
