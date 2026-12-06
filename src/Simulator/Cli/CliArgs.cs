namespace Simulator;

static class CliArgs
{
    public static bool TryParse(string[] args, out FeedOptions options)
    {
        FeedFormat? format = null;
        int? port = null;
        var rate = 300;

        for (var i = 0; i < args.Length; i++)
        {
            switch (args[i])
            {
                case "--format" when i + 1 < args.Length:
                    format = args[++i].ToLowerInvariant() switch
                    {
                        "alpha" => FeedFormat.Alpha,
                        "beta" => FeedFormat.Beta,
                        "gamma" => FeedFormat.Gamma,
                        _ => null
                    };
                    break;

                case "--port" when i + 1 < args.Length:
                    if (int.TryParse(args[++i], out var p))
                    {
                        port = p;
                    }
                    break;

                case "--rate" when i + 1 < args.Length:
                    if (int.TryParse(args[++i], out var r))
                    {
                        rate = r;
                    }
                    break;
            }
        }

        if (format is null || port is not { } listenPort || listenPort is < 1 or > 65535 || rate < 1)
        {
            Console.Error.WriteLine("Usage: Simulator --format alpha|beta|gamma --port 9001 [--rate 300]");
            options = null!;
            return false;
        }

        options = new FeedOptions(format.Value, listenPort, rate);
        return true;
    }
}
