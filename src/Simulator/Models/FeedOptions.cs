namespace Simulator;

/// <summary>
/// Проверенная конфигурация процесса-симулятора, полученная из аргументов командной строки.
/// </summary>
/// <param name="Format">Формат JSON, который отдаёт этот процесс.</param>
/// <param name="Port">Порт Kestrel: и /ws, и chaos-эндпоинты слушают его.</param>
/// <param name="Rate">Целевая частота генерации тиков в секунду.</param>
sealed record FeedOptions(FeedFormat Format, int Port, int Rate);
