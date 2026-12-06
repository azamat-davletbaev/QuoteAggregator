namespace Simulator;

sealed record FeedOptions(FeedFormat Format, int Port, int Rate);
