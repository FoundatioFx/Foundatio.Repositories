using System;
using System.Linq;
using Foundatio.Repositories.Migrations;
using Xunit;

namespace Foundatio.Repositories.Tests.Migrations;

public class MigrationTypeScannerTests
{
    [Fact]
    public void Scan_WithMigrationsInAssembly_ReturnsOnlyPublicConcreteMigrations()
    {
        // Act
        var result = MigrationTypeScanner.Scan(typeof(MigrationTypeScannerTests).Assembly);

        // Assert
        Assert.Null(result.LoaderMessages);
        Assert.Equal(
            new[] { typeof(FirstTestMigration), typeof(RepeatableTestMigration), typeof(SecondTestMigration) },
            result.Types.OrderBy(t => t.Name));
    }

    [Fact]
    public void FilterMigrationTypes_WithNullEntriesFromPartialLoad_KeepsLoadableTypesInOrder()
    {
        // Arrange
        Type?[] types = [null, typeof(SecondTestMigration), null, typeof(FirstTestMigration)];

        // Act
        var result = MigrationTypeScanner.FilterMigrationTypes(types);

        // Assert
        Assert.Equal([typeof(SecondTestMigration), typeof(FirstTestMigration)], result);
    }

    [Fact]
    public void FilterMigrationTypes_WithNonMigrationAbstractGenericAndInternalTypes_ExcludesThem()
    {
        // Arrange
        Type?[] types =
        [
            typeof(string),
            typeof(IMigration),
            typeof(MigrationBase),
            typeof(AbstractTestMigration),
            typeof(GenericTestMigration<>),
            typeof(InternalTestMigration),
            typeof(GenericTestMigration<int>)
        ];

        // Act
        var result = MigrationTypeScanner.FilterMigrationTypes(types);

        // Assert
        Assert.Equal([typeof(GenericTestMigration<int>)], result);
    }

    [Fact]
    public void Scan_WithNullAssembly_Throws()
    {
        Assert.Throws<ArgumentNullException>(() => MigrationTypeScanner.Scan(null!));
    }

    [Fact]
    public void FilterMigrationTypes_WithNullTypes_Throws()
    {
        Assert.Throws<ArgumentNullException>(() => MigrationTypeScanner.FilterMigrationTypes(null!));
    }
}
