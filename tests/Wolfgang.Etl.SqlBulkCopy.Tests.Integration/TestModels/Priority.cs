namespace Wolfgang.Etl.SqlBulkCopy.Tests.Integration.TestModels;

/// <summary>A <see cref="byte"/>-backed enum, written to a <c>TINYINT</c> column.</summary>
public enum Priority : byte
{
    Low = 10,
    High = 200,
}
