using System.Threading.Tasks;
using Foundatio.Repositories.Migrations;

namespace Foundatio.Repositories.Tests.Migrations;

public class FirstTestMigration : MigrationBase
{
    public FirstTestMigration()
    {
        Version = 1;
    }

    public override Task RunAsync(MigrationContext context) => Task.CompletedTask;
}

public class SecondTestMigration : MigrationBase
{
    public SecondTestMigration()
    {
        Version = 2;
    }

    public override Task RunAsync(MigrationContext context) => Task.CompletedTask;
}

public class RepeatableTestMigration : MigrationBase
{
    public RepeatableTestMigration()
    {
        MigrationType = MigrationType.Repeatable;
    }

    public override Task RunAsync(MigrationContext context) => Task.CompletedTask;
}

public abstract class AbstractTestMigration : MigrationBase
{
}

public class GenericTestMigration<T> : MigrationBase
{
}

internal class InternalTestMigration : MigrationBase
{
    public InternalTestMigration()
    {
        Version = 3;
    }
}

internal class DuplicateVersionTestMigration : MigrationBase
{
    public DuplicateVersionTestMigration()
    {
        Version = 1;
    }
}
