namespace RtdbDriverFixtures;

internal static class FixtureDatabase
{
    private static int _next;

    public static string FreshName() =>
        Environment.GetEnvironmentVariable("RTDB_ACCEPTANCE_ISOLATION") == "1"
            ? $"rtdb_case_{Interlocked.Increment(ref _next)}"
            : Guid.NewGuid().ToString();
}
