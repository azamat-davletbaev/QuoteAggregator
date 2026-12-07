using System.Diagnostics;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Xunit.Sdk;

namespace Aggregator.E2E.Infrastructure;

/// <summary>
/// Стек docker compose не запущен или не отвечает. Сообщение сразу называет команду, которая
/// его поднимет: E2E не умеет «мягко деградировать», он падает с понятным текстом.
/// </summary>
/// <param name="reason">Что именно не удалось (команда, порт, отсутствующая строка лога).</param>
public sealed class StackUnavailableException(string reason)
    : XunitException(
        $"Стек недоступен: {reason}. Поднимите его из корня репозитория командой: docker compose up -d --build")
{
}

/// <summary>
/// Первой строки <c>metrics </c> в логе аггрегатора ещё нет: контейнер жив, но аггрегатор не дожил
/// до первого интервала MetricsReporter (5 с). Это тёплый старт, а не недоступный стек, поэтому
/// опрос продолжается (<see cref="Poll.UntilAsync{T}"/>), а исключение наружу не выходит.
/// </summary>
/// <param name="reason">Что именно ещё не появилось в логе.</param>
internal sealed class MetricsWarmupException(string reason) : Exception(reason);

/// <summary>Код возврата и вывод запущенного процесса docker.</summary>
/// <param name="ExitCode">Код возврата.</param>
/// <param name="Stdout">Стандартный вывод.</param>
/// <param name="Stderr">Стандартный поток ошибок.</param>
internal readonly record struct CliResult(int ExitCode, string Stdout, string Stderr)
{
    /// <summary>Короткий фрагмент вывода для текста ошибки (stderr, если он не пуст).</summary>
    public string Excerpt()
    {
        var text = (Stderr.Length > 0 ? Stderr : Stdout).Trim();
        return text.Length <= 400 ? text : string.Concat(text.AsSpan(0, 400), "…");
    }
}

/// <summary>
/// Тонкая обёртка над docker CLI: процессы запускаются из корня репозитория (там лежит
/// docker-compose.yml), вывод читается асинхронно, по таймауту процесс убивается, а любая
/// проблема превращается в <see cref="StackUnavailableException"/> с названием команды.
/// </summary>
internal static class DockerCli
{
    private static readonly Lazy<string> Root = new(FindRepoRoot);

    /// <summary>Каталог репозитория — рабочий каталог для docker compose (иначе он не найдёт файл).</summary>
    public static string RepoRoot => Root.Value;

    /// <summary>
    /// Запускает <c>docker</c> с переданными аргументами (без шелла, через ArgumentList — так
    /// кавычки в SQL и путях не ломаются ни на Windows, ни на Linux).
    /// </summary>
    /// <param name="arguments">Аргументы командной строки docker.</param>
    /// <param name="timeout">Предельное время выполнения одной команды.</param>
    /// <returns>Код возврата и оба потока вывода.</returns>
    public static async Task<CliResult> RunAsync(IReadOnlyList<string> arguments, TimeSpan timeout)
    {
        var psi = new ProcessStartInfo("docker")
        {
            WorkingDirectory = RepoRoot,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
            StandardOutputEncoding = Encoding.UTF8,
            StandardErrorEncoding = Encoding.UTF8,
        };

        foreach (var argument in arguments)
        {
            psi.ArgumentList.Add(argument);
        }

        var command = "docker " + string.Join(' ', arguments);

        Process process;
        try
        {
            process = Process.Start(psi) ?? throw new StackUnavailableException($"не удалось запустить '{command}'");
        }
        catch (Exception ex) when (ex is not StackUnavailableException)
        {
            throw new StackUnavailableException($"не удалось запустить '{command}' ({ex.Message})");
        }

        using (process)
        {
            var stdout = process.StandardOutput.ReadToEndAsync();
            var stderr = process.StandardError.ReadToEndAsync();
            using var timeoutCts = new CancellationTokenSource(timeout);
            try
            {
                await process.WaitForExitAsync(timeoutCts.Token);
            }
            catch (OperationCanceledException)
            {
                try
                {
                    process.Kill(entireProcessTree: true);
                }
                catch (Exception killError)
                {
                    throw new StackUnavailableException(
                        $"'{command}' не ответил за {timeout.TotalSeconds:F0} с и не был остановлен ({killError.Message})");
                }

                throw new StackUnavailableException($"'{command}' не ответил за {timeout.TotalSeconds:F0} с");
            }

            return new CliResult(process.ExitCode, await stdout, await stderr);
        }
    }

    /// <summary>
    /// Проверяет, что у сервиса вообще есть контейнер (<c>docker compose ps -q &lt;service&gt;</c> не пуст).
    /// Пустой вывод означает, что контейнер не создан (стек не поднят) — это настоящая
    /// недоступность, в отличие от живого контейнера, который ещё не написал первую строку лога.
    /// </summary>
    /// <param name="service">Имя сервиса из docker-compose.yml.</param>
    public static async Task<bool> HasServiceContainerAsync(string service)
    {
        var result = await RunAsync(["compose", "ps", "-q", service], TimeSpan.FromSeconds(30));
        return result.ExitCode == 0 && result.Stdout.Trim().Length > 0;
    }

    /// <summary>
    /// Ищет корень репозитория (каталог с docker-compose.yml) вверх от каталога сборки теста,
    /// а если не нашёл — вверх от текущего каталога.
    /// </summary>
    private static string FindRepoRoot()
    {
        foreach (var start in new[] { AppContext.BaseDirectory, Directory.GetCurrentDirectory() })
        {
            var directory = new DirectoryInfo(start);
            while (directory is not null)
            {
                if (File.Exists(Path.Combine(directory.FullName, "docker-compose.yml")))
                {
                    return directory.FullName;
                }

                directory = directory.Parent;
            }
        }

        throw new StackUnavailableException("не найден docker-compose.yml — запускайте тесты из каталога репозитория");
    }
}

/// <summary>
/// Ожидание условия вместо фиксированных пауз: опрос повторяется с коротким интервалом до успеха
/// или истечения персонального таймаута теста.
/// </summary>
internal static class Poll
{
    /// <summary>Интервал между опросами.</summary>
    public static readonly TimeSpan Interval = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Сколько всего отводится на тёплый старт: аггрегатор поднимается, подключается к фидам и лишь
    /// потом публикует первую строку метрик (MetricsReporter пишет раз в 5 с). Старт контейнера +
    /// первый интервал + запас — с гарантией не меньше 30 с.
    /// </summary>
    public static readonly TimeSpan WarmupTimeout = TimeSpan.FromSeconds(45);

    /// <summary>Текущий момент времени (единый источник и для дедлайнов).</summary>
    public static DateTimeOffset Now => TimeProvider.System.GetUtcNow();

    /// <summary>Вычисляет дедлайн «сейчас + таймаут».</summary>
    /// <param name="timeout">Сколько ждать.</param>
    public static DateTimeOffset Deadline(TimeSpan timeout) => Now + timeout;

    /// <summary>
    /// Опрашивает <paramref name="probe"/>, пока <paramref name="condition"/> не станет истинным,
    /// и возвращает последний снимок. По истечении таймаута бросает xUnit-исключение с описанием
    /// условия — это обычное падение теста, а не пропуск.
    /// </summary>
    /// <remarks>
    /// Отсутствие первой строки метрик — не ошибка, а тёплый старт: если проба сообщает
    /// <see cref="MetricsWarmupException"/>, опрос продолжается, причём на warm-up гарантированно
    /// отводится <see cref="WarmupTimeout"/> — даже когда персональный таймаут теста меньше.
    /// Настоящая недоступность стека (нет контейнера, docker не отвечает) приходит из пробы как
    /// <see cref="StackUnavailableException"/> и по-прежнему обрывает опрос сразу.
    /// </remarks>
    /// <typeparam name="T">Тип снимка состояния.</typeparam>
    /// <param name="probe">Как получить новый снимок.</param>
    /// <param name="condition">Условие, которого ждём.</param>
    /// <param name="timeout">Таймаут ожидания.</param>
    /// <param name="description">Что именно ждём — попадёт в текст ошибки.</param>
    /// <param name="describe">Необязательное описание последнего снимка для отладки.</param>
    public static async Task<T> UntilAsync<T>(
        Func<Task<T>> probe,
        Func<T, bool> condition,
        TimeSpan timeout,
        string description,
        Func<T, string>? describe = null)
    {
        var deadline = Deadline(timeout);
        DateTimeOffset? warmupDeadline = null;
        while (true)
        {
            T snapshot;
            try
            {
                snapshot = await probe();
                warmupDeadline = null;
            }
            catch (MetricsWarmupException warmup)
            {
                // Первой строки метрик ещё нет: аггрегатор греется. Метрики идут раз в 5 с, поэтому
                // сразу после `docker compose up` это норма, а не недоступный стек. Держим warm-up
                // не меньше WarmupTimeout, даже если у теста таймаут короче.
                warmupDeadline ??= Deadline(WarmupTimeout);
                if (Now >= deadline && Now >= warmupDeadline)
                {
                    throw new StackUnavailableException(
                        $"строка 'metrics ' не появилась в логе aggregator за " +
                        $"{WarmupTimeout.TotalSeconds:F0} с (условие: {description}); {warmup.Message}");
                }

                await Task.Delay(Interval);
                continue;
            }

            if (condition(snapshot))
            {
                return snapshot;
            }

            if (Now >= deadline)
            {
                var detail = describe is null ? string.Empty : $" Последнее состояние: {describe(snapshot)}.";
                throw new XunitException($"Не дождались за {timeout.TotalSeconds:F0} с: {description}.{detail}");
            }

            await Task.Delay(Interval);
        }
    }
}


/// <summary>Счётчики одного источника в одном снимке строки метрик.</summary>
/// <param name="Source">Имя источника.</param>
/// <param name="Received">Получено сообщений (rec).</param>
/// <param name="Duplicates">Отброшено дедупликатором (dups).</param>
/// <param name="Reconnects">Переподключений (reconn).</param>
/// <param name="Connected">Успешных подключений за всё время процесса (conn).</param>
public readonly record struct SourceCounters(
    string Source,
    long Received,
    long Duplicates,
    long Reconnects,
    long Connected);

/// <summary>
/// Разобранная строка метрик аггрегатора: счётчики по источникам плюс глобальные
/// written/dropped/queue. Все значения — накопительные за время жизни процесса, поэтому тесты
/// сравнивают только приращения, снятые собственными before/after снимками.
/// </summary>
/// <param name="Sources">Счётчики по источникам.</param>
/// <param name="Written">Записано тиков в БД.</param>
/// <param name="Dropped">Потеряно тиков.</param>
/// <param name="QueueDepth">Текущая глубина канала.</param>
/// <param name="QueueCapacity">Ёмкость канала.</param>
/// <param name="LineTime">Момент, когда аггрегатор написал эту строку (из <c>--timestamps</c>).</param>
/// <param name="Raw">Исходная строка целиком (для диагностики в тексте ошибки).</param>
public sealed record MetricsSnapshot(
    IReadOnlyDictionary<string, SourceCounters> Sources,
    long Written,
    long Dropped,
    int QueueDepth,
    int QueueCapacity,
    DateTimeOffset LineTime,
    string Raw)
{
    /// <summary>
    /// Возраст строки: сколько прошло с момента её записи. Счётчики в ней отстают от текущих
    /// ровно на эту величину (строка пишется раз в 5 с), поэтому при сравнении с независимо
    /// снятыми значениями (например, с `count(*)` из psql) тесты дожидаются свежей строки.
    /// </summary>
    public TimeSpan Age => TimeProvider.System.GetUtcNow() - LineTime;

    /// <summary>Счётчики источника; отсутствие источника в строке — дефект стека, а не теста.</summary>
    /// <param name="source">Имя источника (alpha/beta/gamma).</param>
    public SourceCounters this[string source] =>
        Sources.TryGetValue(source, out var counters)
            ? counters
            : throw new StackUnavailableException($"в строке метрик нет источника '{source}'");

    /// <summary>Суммарный rec по всем источникам.</summary>
    public long ReceivedSum => Sources.Values.Sum(counter => counter.Received);

    /// <summary>Суммарный dups по всем источникам.</summary>
    public long DuplicatesSum => Sources.Values.Sum(counter => counter.Duplicates);

    /// <summary>Короткое описание снимка для сообщений об ошибках.</summary>
    public string Describe() =>
        $"written={Written} dropped={Dropped} queue={QueueDepth}/{QueueCapacity} age={(int)Age.TotalMilliseconds}ms " +
        string.Join(' ', Sources.Values.Select(counter =>
            $"{counter.Source}(rec={counter.Received},dups={counter.Duplicates}," +
            $"reconn={counter.Reconnects},conn={counter.Connected})"));
}


/// <summary>
/// Читает <c>docker compose logs aggregator</c> и разбирает ПОСЛЕДНЮЮ строку <c>metrics ...</c>
/// в <see cref="MetricsSnapshot"/>. Регулярные выражения терпимы к префиксу compose, отступам и
/// произвольному порядку/количеству источников.
/// </summary>
public static class MetricsProbe
{
    private static readonly Regex SourcePattern = new(
        @"(?<source>[A-Za-z_][A-Za-z0-9_]*)\s+rec=(?<rec>\d+)\s+dups=(?<dups>\d+)\s+reconn=(?<reconn>\d+)\s+conn=(?<conn>\d+)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    private static readonly Regex GlobalPattern = new(
        @"written=(?<written>\d+)\s+dropped=(?<dropped>\d+)\s+queue=(?<queue>\d+)/(?<capacity>\d+)",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    // docker compose logs --timestamps печатает ISO-8601 перед текстом строки; до 9 знаков дроби.
    private static readonly Regex TimestampPattern = new(
        @"(?<ts>\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2}))",
        RegexOptions.Compiled | RegexOptions.CultureInvariant);

    /// <summary>
    /// Снимает последнюю строку метрик (один вызов docker).
    /// </summary>
    /// <exception cref="MetricsWarmupException">
    /// Контейнер aggregator жив, но ещё не написал ни одной строки <c>metrics </c> (тёплый старт).
    /// </exception>
    /// <exception cref="StackUnavailableException">Docker/compose недоступен или контейнера aggregator нет.</exception>
    public static async Task<MetricsSnapshot> LatestAsync()
    {
        // --tail: аггрегатор пишет строку раз в 5 с, поэтому 200 последних строк с гарантией
        // содержат свежую metrics-строку, а сам запрос остаётся быстрым на длинном логе.
        // --timestamps: даёт момент записи строки, по нему тесты отличают свежий снимок от
        // устаревшего (счётчики в строке всегда отстают от текущих на её возраст).
        var result = await DockerCli.RunAsync(
            ["compose", "logs", "--tail", "200", "--timestamps", "aggregator"],
            TimeSpan.FromSeconds(30));

        if (result.ExitCode != 0)
        {
            throw new StackUnavailableException(
                $"'docker compose logs aggregator' завершился с кодом {result.ExitCode}: {result.Excerpt()}");
        }

        var line = result.Stdout
            .Split('\n')
            .Select(static text => text.TrimEnd('\r'))
            .LastOrDefault(static text => text.Contains("metrics ", StringComparison.Ordinal));

        if (line is null)
        {
            // Пустой лог — это либо ещё не созданный контейнер (стек реально не поднят), либо
            // живой аггрегатор между стартом и первой строкой метрик (интервал 5 с). Проверяем
            // контейнер отдельно: только его отсутствие делает стек недоступным.
            if (!await DockerCli.HasServiceContainerAsync("aggregator"))
            {
                throw new StackUnavailableException(
                    "контейнер aggregator не найден среди запущенных — 'docker compose ps' пуст");
            }

            throw new MetricsWarmupException("в логе сервиса aggregator пока нет ни одной строки 'metrics '");
        }

        var start = line.IndexOf("metrics ", StringComparison.Ordinal);
        var timeMatch = TimestampPattern.Match(line[..start]);
        if (!timeMatch.Success)
        {
            throw new StackUnavailableException($"в строке лога нет отметки времени: {line.Trim()}");
        }

        var lineTime = DateTimeOffset.Parse(
            timeMatch.Groups["ts"].Value,
            CultureInfo.InvariantCulture,
            DateTimeStyles.RoundtripKind);

        return Parse(line[start..], lineTime);
    }

    /// <summary>
    /// Ждёт снимок не старше <paramref name="maxAge"/>: счётчики в опубликованной строке отстают
    /// ровно на её возраст, и без этой проверки сравнение с независимо снятыми значениями
    /// (count(*) из psql) плавало бы на несколько секунд трафика.
    /// </summary>
    /// <param name="maxAge">Максимальный допустимый возраст строки.</param>
    /// <param name="timeout">Сколько ждать подходящую строку (строки идут раз в 5 с).</param>
    public static async Task<MetricsSnapshot> FreshAsync(TimeSpan maxAge, TimeSpan timeout)
    {
        try
        {
            return await Poll.UntilAsync(
                LatestAsync,
                snapshot => snapshot.Age <= maxAge,
                timeout,
                $"metrics-строка не стала свежее {maxAge.TotalMilliseconds:F0} мс",
                static snapshot => snapshot.Describe());
        }
        catch (XunitException ex) when (ex is not StackUnavailableException)
        {
            // Лог читается, но не обновляется — аггрегатор стоит или не стартовал. Сообщение
            // должно, как и остальные ошибки окружения, называть команду запуска стека.
            throw new StackUnavailableException(
                $"строка metrics не обновлялась {timeout.TotalSeconds:F0} с ({ex.Message})");
        }
    }

    /// <summary>
    /// Ждёт появления строки метрик: сразу после <c>docker compose up</c> лог может быть ещё пуст,
    /// а метрики пишутся раз в 5 с. Это не пропуск теста — по таймауту он падает.
    /// </summary>
    /// <param name="timeout">
    /// Сколько ждать появления строки; меньше <see cref="Poll.WarmupTimeout"/> не бывает — warm-up
    /// получает гарантированный запас на старт контейнера.
    /// </param>
    public static Task<MetricsSnapshot> WaitForLatestAsync(TimeSpan timeout) =>
        Poll.UntilAsync(
            LatestAsync,
            static _ => true,
            timeout,
            "строка 'metrics ' так и не появилась в логе aggregator");

    /// <summary>Разбирает строку, начинающуюся с <c>metrics </c>.</summary>
    /// <param name="line">Строка метрик без префикса docker compose.</param>
    /// <param name="lineTime">Момент записи строки (из отметки времени compose).</param>
    private static MetricsSnapshot Parse(string line, DateTimeOffset lineTime)
    {
        var global = GlobalPattern.Match(line);
        if (!global.Success)
        {
            throw new StackUnavailableException($"не удалось разобрать глобальные счётчики в строке: {line}");
        }

        var sources = new Dictionary<string, SourceCounters>(StringComparer.Ordinal);
        foreach (Match match in SourcePattern.Matches(line))
        {
            var source = match.Groups["source"].Value;
            sources[source] = new SourceCounters(
                source,
                ParseLong(match.Groups["rec"]),
                ParseLong(match.Groups["dups"]),
                ParseLong(match.Groups["reconn"]),
                ParseLong(match.Groups["conn"]));
        }

        if (sources.Count == 0)
        {
            throw new StackUnavailableException($"в строке метрик нет ни одного источника: {line}");
        }

        return new MetricsSnapshot(
            sources,
            ParseLong(global.Groups["written"]),
            ParseLong(global.Groups["dropped"]),
            (int)ParseLong(global.Groups["queue"]),
            (int)ParseLong(global.Groups["capacity"]),
            lineTime,
            line.Trim());
    }

    /// <summary>Парсит число из группы регулярного выражения в long (инвариантная культура).</summary>
    /// <param name="group">Группа с цифрами.</param>
    private static long ParseLong(Group group) =>
        long.Parse(group.Value, NumberStyles.Integer, CultureInfo.InvariantCulture);
}

/// <summary>
/// Клиент chaos-эндпоинтов симуляторов (POST http://localhost:{port}/chaos/...) на обычном
/// <see cref="HttpClient"/>: кроссплатформенно, без curl и шелла. Недоступный порт — это
/// <see cref="StackUnavailableException"/> с командой запуска стека.
/// </summary>
public sealed class ChaosClient : IDisposable
{
    /// <summary>Порт симулятора Alpha (формат alpha).</summary>
    public const int AlphaPort = 9001;

    /// <summary>Порт симулятора Beta (формат beta).</summary>
    public const int BetaPort = 9002;

    /// <summary>Порт симулятора Gamma (формат gamma).</summary>
    public const int GammaPort = 9003;

    private readonly HttpClient _http = new() { Timeout = TimeSpan.FromSeconds(10) };

    /// <summary>Обрывает все WebSocket-соединения фида: аггрегатор должен переподключиться.</summary>
    /// <param name="port">Порт симулятора.</param>
    public Task DisconnectAsync(int port) => PostAsync(port, "chaos/disconnect");

    /// <summary>Включает/выключает случайное дублирование (10 % двойных отправок и replay новым клиентам).</summary>
    /// <param name="port">Порт симулятора.</param>
    /// <param name="on">Новое состояние флага.</param>
    public Task SetDuplicatesAsync(int port, bool on) =>
        PostAsync(port, $"chaos/duplicates?on={(on ? "true" : "false")}");

    /// <summary>«Подвешивает» фид: сокеты открыты, данные не отправляются (проверка idle timeout).</summary>
    /// <param name="port">Порт симулятора.</param>
    /// <param name="on">Новое состояние флага.</param>
    public Task SetHangAsync(int port, bool on) =>
        PostAsync(port, $"chaos/hang?on={(on ? "true" : "false")}");

    /// <summary>Выполняет POST и проверяет успешный статус.</summary>
    /// <param name="port">Порт симулятора.</param>
    /// <param name="path">Путь начиная с chaos/...</param>
    private async Task PostAsync(int port, string path)
    {
        var url = $"http://localhost:{port}/{path}";
        try
        {
            using var response = await _http.PostAsync(url, content: null);
            if (!response.IsSuccessStatusCode)
            {
                throw new StackUnavailableException($"POST {url} вернул код {(int)response.StatusCode}");
            }
        }
        catch (Exception ex) when (ex is HttpRequestException or TaskCanceledException)
        {
            throw new StackUnavailableException($"POST {url} не выполнился ({ex.Message})");
        }
    }

    /// <summary>Освобождает HttpClient.</summary>
    public void Dispose() => _http.Dispose();
}

/// <summary>
/// Скалярные запросы к PostgreSQL в контейнере:
/// <c>docker compose exec -T postgres psql -U postgres -d quoteaggregator -t -A -c "..."</c>.
/// </summary>
public static class PsqlQuery
{
    /// <summary>Выполняет запрос и возвращает единственное значение как строку (обрезанную).</summary>
    /// <param name="sql">SQL-запрос, возвращающий одну строку и одну колонку.</param>
    /// <exception cref="StackUnavailableException">Контейнер/psql недоступен или запрос упал.</exception>
    public static async Task<string> ScalarAsync(string sql)
    {
        var result = await DockerCli.RunAsync(
            ["compose", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "quoteaggregator", "-t", "-A", "-c", sql],
            TimeSpan.FromSeconds(60));

        if (result.ExitCode != 0)
        {
            throw new StackUnavailableException($"psql '{sql}' завершился с кодом {result.ExitCode}: {result.Excerpt()}");
        }

        return result.Stdout.Trim();
    }

    /// <summary>Выполняет запрос, результат которого — целое число.</summary>
    /// <param name="sql">SQL-запрос, возвращающий одно число.</param>
    public static async Task<long> ScalarLongAsync(string sql)
    {
        var text = await ScalarAsync(sql);
        return long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : throw new StackUnavailableException($"psql вернул не число на запрос '{sql}': '{text}'");
    }

    /// <summary>Текущее число строк в таблице ticks.</summary>
    public static Task<long> CountTicksAsync() => ScalarLongAsync("SELECT count(*) FROM ticks;");
}
