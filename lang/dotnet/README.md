# RTDB .NET driver fixtures

`NpgsqlTest.cs` covers the PostgreSQL wire protocol through Npgsql.
`EfCoreTest.cs` covers LINQ queries through a PostgreSQL EF Core context.
Use the .NET 10 SDK and run `dotnet test RtdbDriverFixtures.csproj`.
Set `PG_HOST`, `PG_PORT`, and `PG_USER` for the available RTDB fixture.
