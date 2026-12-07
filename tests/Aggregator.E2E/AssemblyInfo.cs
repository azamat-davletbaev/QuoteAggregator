using Xunit;

// Сценарии E2E работают с одним общим стеком: chaos-флаги и глобальные счётчики
// (written/dropped/queue) общие на процесс аггрегатора. Параллельный запуск дал бы
// взаимные помехи, поэтому весь набор идёт строго последовательно.
[assembly: CollectionBehavior(DisableTestParallelization = true)]
